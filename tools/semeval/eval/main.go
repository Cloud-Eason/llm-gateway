// Command eval measures where the semantic cache threshold should be (DESIGN.md §16.10).
//
// It embeds every pair of the public datasets (fetched by tools/semeval/fetch) and of the self-built
// set (tools/semeval/data/anchors.jsonl) through text-embeddings-inference, with the same input prefix
// as the gateway, and runs two evaluations:
//
//   - pairwise: cosine similarity per pair; a threshold is chosen on the tune split (highest hit rate
//     with a false-hit rate ≤ 1%) and reported on the test split with Wilson 95% intervals;
//   - retrieval: anchors plus filler questions go into the production RediSearch HNSW index
//     (internal/cache.Index) at several sizes; every query's top-1 neighbour decides a correct hit, a
//     wrong hit (another question's entry) or a false hit (a hard negative hitting anything).
//
// Embeddings are cached locally (git-ignored), so a rerun or a second model costs no recomputation.
//
//	go run ./tools/semeval/eval -model intfloat/multilingual-e5-small -prefix "query: "
//	go run ./tools/semeval/eval -model BAAI/bge-small-en-v1.5 -prefix "" -langs en
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

// Pair is one labeled pair. Label 1: B should hit A's cache entry; label 0: it must not.
type Pair struct {
	Source, Lang, Split, Category string
	A, B                          string
	Label                         int
}

type config struct {
	data, tei, model, prefix, redisAddr, out string
	langs                                    []string
	sizes                                    []int
}

func main() {
	var c config
	var langs, sizes string
	flag.StringVar(&c.data, "data", "tools/semeval/data", "dataset directory")
	flag.StringVar(&c.tei, "tei", "http://localhost:8090", "text-embeddings-inference base URL")
	flag.StringVar(&c.model, "model", "intfloat/multilingual-e5-small", "model served by TEI (checked against /info)")
	flag.StringVar(&c.prefix, "prefix", "query: ", "input prefix, as cache.embedding.prefix in the gateway")
	flag.StringVar(&c.redisAddr, "redis", "localhost:6380", "Redis Stack (the cache instance) for the retrieval evaluation")
	flag.StringVar(&langs, "langs", "en,zh", "languages to evaluate")
	flag.StringVar(&sizes, "sizes", "1000,5000,20000", "retrieval index sizes")
	flag.StringVar(&c.out, "out", "tools/semeval/results", "where the report is written")
	flag.Float64Var(&sweepStep, "step", sweepStep, "threshold grid step")
	flag.Parse()
	c.langs = strings.Split(langs, ",")
	for _, s := range strings.Split(sizes, ",") {
		n, err := strconv.Atoi(s)
		if err != nil {
			fail(err)
		}
		c.sizes = append(c.sizes, n)
	}
	if err := run(c); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "eval:", err)
	os.Exit(1)
}

func logf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05 ")+format+"\n", a...)
}

func run(c config) error {
	ctx := context.Background()
	pairs, filler, err := loadAll(c)
	if err != nil {
		return err
	}
	pairs, identical := dropIdentical(pairs)
	emb, err := newEmbedder(c)
	if err != nil {
		return err
	}
	var texts []string
	for _, p := range pairs {
		texts = append(texts, p.A, p.B)
	}
	for _, f := range filler {
		texts = append(texts, f...)
	}
	if err := emb.ensure(ctx, texts); err != nil {
		return err
	}

	rep := &report{cfg: c, info: emb.info, pairs: pairs, identical: identical}
	rep.pairwise = pairwiseAll(pairs, emb)

	rdb := redis.NewClient(&redis.Options{Addr: c.redisAddr, Protocol: 2})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	for _, g := range groups(pairs) {
		for _, size := range c.sizes {
			pool := filler[g.lang]
			if g.lang == "zh" {
				// Chinese filler is the other split's sentences, so the pool is small (see the report).
				pool = filler["zh_"+otherSplit(g.split)]
			}
			r, err := retrieve(ctx, rdb, emb, c, g, pool, size)
			if errors.Is(err, errPoolTooSmall) {
				logf("skip %s/%s at %d: %v", g.source, g.split, size, err)
				continue
			}
			if err != nil {
				return err
			}
			rep.retrieval = append(rep.retrieval, r)
		}
	}
	return rep.write()
}

func otherSplit(s string) string {
	if s == "test" {
		return "tune"
	}
	return "test"
}

// ---- Data ----

func loadAll(c config) ([]Pair, map[string][]string, error) {
	var pairs []Pair
	filler := map[string][]string{}
	pub := filepath.Join(c.data, "public")
	for _, name := range []string{"qqp", "paws", "pawsx_zh"} {
		lang := "en"
		if name == "pawsx_zh" {
			lang = "zh"
		}
		if !slices.Contains(c.langs, lang) {
			continue
		}
		for _, split := range []string{"tune", "test"} {
			ps, err := readPublic(filepath.Join(pub, name+"_"+split+".jsonl"), name, lang, split)
			if err != nil {
				return nil, nil, fmt.Errorf("%w (run tools/semeval/fetch first)", err)
			}
			pairs = append(pairs, ps...)
			if lang == "zh" {
				for _, p := range ps {
					filler["zh_"+split] = append(filler["zh_"+split], p.A, p.B)
				}
			}
		}
	}
	if slices.Contains(c.langs, "en") {
		self, err := readSelfBuilt(filepath.Join(c.data, "anchors.jsonl"))
		if err != nil {
			return nil, nil, err
		}
		pairs = append(pairs, self...)
		lines, err := readLines(filepath.Join(pub, "qqp_filler.txt"))
		if err != nil {
			return nil, nil, err
		}
		filler["en"] = lines
	}
	// Filler must never contain an evaluated question: it would be a real duplicate counted as a wrong hit.
	used := map[string]bool{}
	for _, p := range pairs {
		used[normText(p.A)], used[normText(p.B)] = true, true
	}
	for k, list := range filler {
		filler[k] = dedupeExcluding(list, used, k != "en")
	}
	return pairs, filler, nil
}

type dataKey struct{ Source, Lang, Split string }

// dropIdentical removes pairs whose texts are equal after normalization (some PAWS / PAWS-X pairs, a few
// labeled 0): they score 1.0 whatever the model, and the gateway's exact cache would answer them anyway.
func dropIdentical(pairs []Pair) ([]Pair, map[dataKey]int) {
	dropped := map[dataKey]int{}
	out := pairs[:0:0]
	for _, p := range pairs {
		if normText(p.A) == normText(p.B) {
			dropped[dataKey{p.Source, p.Lang, p.Split}]++
			continue
		}
		out = append(out, p)
	}
	return out, dropped
}

func readPublic(path, source, lang, split string) ([]Pair, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Pair
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var r struct {
			A, B  string
			Label int
		}
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			return nil, err
		}
		cat := "negative"
		if r.Label == 1 {
			cat = "paraphrase"
		}
		out = append(out, Pair{Source: source, Lang: lang, Split: split, Category: cat, A: r.A, B: r.B, Label: r.Label})
	}
	return out, sc.Err()
}

func readSelfBuilt(path string) ([]Pair, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Pair
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var a struct {
			Split         string   `json:"split"`
			Anchor        string   `json:"anchor"`
			Paraphrases   []string `json:"paraphrases"`
			HardNegatives []struct {
				Category, Text string
			} `json:"hard_negatives"`
		}
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil {
			return nil, err
		}
		for _, p := range a.Paraphrases {
			out = append(out, Pair{Source: "selfbuilt", Lang: "en", Split: a.Split, Category: "paraphrase", A: a.Anchor, B: p, Label: 1})
		}
		for _, h := range a.HardNegatives {
			out = append(out, Pair{Source: "selfbuilt", Lang: "en", Split: a.Split, Category: h.Category, A: a.Anchor, B: h.Text})
		}
	}
	return out, sc.Err()
}

func readLines(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, l)
		}
	}
	return out, nil
}

var nonWord = regexp.MustCompile(`[^\p{L}\p{N}]+`)

func normText(s string) string {
	return strings.TrimSpace(nonWord.ReplaceAllString(strings.ToLower(s), " "))
}

// dedupeExcluding drops duplicates and anything in used. keepUsed keeps used texts (the Chinese filler
// comes from the other split, which is evaluated too, so it must not be filtered against itself).
func dedupeExcluding(list []string, used map[string]bool, keepUsed bool) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range list {
		n := normText(s)
		if seen[n] || (!keepUsed && used[n]) {
			continue
		}
		seen[n] = true
		out = append(out, s)
	}
	return out
}

// ---- Embeddings ----

type embedder struct {
	cfg   config
	info  string
	path  string
	mu    sync.Mutex
	vecs  map[string][]float32
	dirty bool
}

func newEmbedder(c config) (*embedder, error) {
	resp, err := http.Get(strings.TrimRight(c.tei, "/") + "/info")
	if err != nil {
		return nil, fmt.Errorf("embedding service: %w", err)
	}
	defer resp.Body.Close()
	var info struct {
		ModelID      string `json:"model_id"`
		ModelSHA     string `json:"model_sha"`
		Version      string `json:"version"`
		MaxBatchSize int    `json:"max_client_batch_size"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, err
	}
	if info.ModelID != c.model {
		return nil, fmt.Errorf("TEI serves %q, expected %q", info.ModelID, c.model)
	}
	e := &embedder{cfg: c, vecs: map[string][]float32{},
		info: fmt.Sprintf("%s (revision %s), text-embeddings-inference %s, prefix %q", info.ModelID, info.ModelSHA, info.Version, c.prefix),
		path: filepath.Join(c.data, "public", "emb", strings.ReplaceAll(c.model, "/", "_")+".gob")}
	if f, err := os.Open(e.path); err == nil {
		err = gob.NewDecoder(f).Decode(&e.vecs)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("embedding cache %s: %w", e.path, err)
		}
	}
	return e, nil
}

func (e *embedder) key(text string) string { return e.cfg.prefix + text }

func (e *embedder) get(text string) []float32 { return e.vecs[e.key(text)] }

// ensure embeds every text that is not cached yet, in batches, and saves the cache.
func (e *embedder) ensure(ctx context.Context, texts []string) error {
	var todo []string
	seen := map[string]bool{}
	for _, t := range texts {
		k := e.key(t)
		if _, ok := e.vecs[k]; !ok && !seen[k] {
			seen[k] = true
			todo = append(todo, t)
		}
	}
	logf("embeddings: %d cached, %d to compute", len(seen)+len(e.vecs)-len(todo), len(todo))
	const batch = 32
	var (
		wg   sync.WaitGroup
		errs = make(chan error, 1)
		done int
		sem  = make(chan struct{}, 4)
	)
	for i := 0; i < len(todo); i += batch {
		chunk := todo[i:min(i+batch, len(todo))]
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			vecs, err := e.call(ctx, chunk)
			if err != nil {
				select {
				case errs <- err:
				default:
				}
				return
			}
			e.mu.Lock()
			for j, t := range chunk {
				e.vecs[e.key(t)] = vecs[j]
			}
			e.dirty = true
			done += len(chunk)
			if done%(batch*100) < batch {
				logf("embeddings: %d/%d", done, len(todo))
			}
			e.mu.Unlock()
		}()
	}
	wg.Wait()
	select {
	case err := <-errs:
		_ = e.save()
		return err
	default:
	}
	return e.save()
}

func (e *embedder) call(ctx context.Context, texts []string) ([][]float32, error) {
	inputs := make([]string, len(texts))
	for i, t := range texts {
		inputs[i] = e.cfg.prefix + t
	}
	body, _ := json.Marshal(map[string]any{"inputs": inputs, "normalize": true, "truncate": true})
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(e.cfg.tei, "/")+"/embed", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			var out [][]float32
			if resp.StatusCode == http.StatusOK {
				err = json.NewDecoder(resp.Body).Decode(&out)
			} else {
				err = fmt.Errorf("status %d", resp.StatusCode)
			}
			resp.Body.Close()
			if err == nil && len(out) == len(texts) {
				return out, nil
			}
			if err == nil {
				err = fmt.Errorf("got %d vectors for %d inputs", len(out), len(texts))
			}
		}
		lastErr = err
		time.Sleep(time.Duration(attempt+1) * time.Second)
	}
	return nil, lastErr
}

func (e *embedder) save() error {
	if !e.dirty {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(e.path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(e.path + ".tmp")
	if err != nil {
		return err
	}
	if err := gob.NewEncoder(f).Encode(e.vecs); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(e.path+".tmp", e.path)
}

func cosine(a, b []float32) float64 { // the vectors are normalized
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

// ---- Statistics ----

// wilson returns the Wilson 95% interval for k successes out of n.
func wilson(k, n int) (lo, hi float64) {
	if n == 0 {
		return 0, 1
	}
	const z = 1.96
	p, nf := float64(k)/float64(n), float64(n)
	den := 1 + z*z/nf
	center := (p + z*z/(2*nf)) / den
	half := z * math.Sqrt(p*(1-p)/nf+z*z/(4*nf*nf)) / den
	return math.Max(0, center-half), math.Min(1, center+half)
}

type rate struct{ K, N int }

func (r rate) P() float64 {
	if r.N == 0 {
		return 0
	}
	return float64(r.K) / float64(r.N)
}

func (r rate) String() string {
	lo, hi := wilson(r.K, r.N)
	return fmt.Sprintf("%.1f%% [%.1f, %.1f] (%d/%d)", 100*r.P(), 100*lo, 100*hi, r.K, r.N)
}

// sweepStep is the threshold grid step (-step).
var sweepStep = 0.001

// thresholds swept: 0.500 to 0.999 (wider than DESIGN's first 0.70–0.99, because E5 similarities are
// compressed towards the top).
func thresholds() []float64 {
	var ts []float64
	for i := 0; 0.5+sweepStep*float64(i) <= 0.999+1e-9; i++ {
		ts = append(ts, math.Round((0.5+sweepStep*float64(i))*1e5)/1e5)
	}
	return ts
}

// ---- Pairwise ----

type scored struct {
	Pair
	Sim float64
}

type pairwiseResult struct {
	Name      string // source or pooled group
	Threshold float64
	Feasible  bool // some threshold met the false-hit limit on the tune split
	TuneHit   rate
	TuneFalse rate
	TestHit   rate
	TestFalse rate
	ByCat     map[string]rate // test false-hit rate per hard-negative category (self-built)
	Test      []scored        // for the curves
}

const maxFalse = 0.01

func pairwiseAll(pairs []Pair, emb *embedder) []pairwiseResult {
	var all []scored
	for _, p := range pairs {
		all = append(all, scored{p, cosine(emb.get(p.A), emb.get(p.B))})
	}
	sets := []struct {
		name string
		keep func(scored) bool
	}{
		{"qqp", func(s scored) bool { return s.Source == "qqp" }},
		{"paws", func(s scored) bool { return s.Source == "paws" }},
		{"selfbuilt", func(s scored) bool { return s.Source == "selfbuilt" }},
		{"en: qqp + selfbuilt", func(s scored) bool { return s.Source == "qqp" || s.Source == "selfbuilt" }},
		{"pawsx_zh", func(s scored) bool { return s.Source == "pawsx_zh" }},
	}
	var out []pairwiseResult
	for _, set := range sets {
		var tune, test []scored
		for _, s := range all {
			if !set.keep(s) {
				continue
			}
			if s.Split == "tune" {
				tune = append(tune, s)
			} else {
				test = append(test, s)
			}
		}
		if len(tune) == 0 {
			continue
		}
		r := pairwiseResult{Name: set.name, ByCat: map[string]rate{}, Test: test}
		r.Threshold, r.Feasible = pickPairwise(tune)
		r.TuneHit, r.TuneFalse = pairRates(tune, r.Threshold)
		r.TestHit, r.TestFalse = pairRates(test, r.Threshold)
		for _, s := range test {
			if s.Label == 0 {
				c := r.ByCat[s.Category]
				c.N++
				if s.Sim >= r.Threshold {
					c.K++
				}
				r.ByCat[s.Category] = c
			}
		}
		out = append(out, r)
	}
	return out
}

func pairRates(ss []scored, t float64) (hit, falseHit rate) {
	for _, s := range ss {
		if s.Label == 1 {
			hit.N++
			if s.Sim >= t {
				hit.K++
			}
		} else {
			falseHit.N++
			if s.Sim >= t {
				falseHit.K++
			}
		}
	}
	return
}

// pickPairwise returns the threshold with the highest hit rate whose false-hit rate is ≤ 1%.
func pickPairwise(tune []scored) (float64, bool) {
	best, bestHit, ok := 0.999, -1.0, false
	for _, t := range thresholds() {
		hit, fh := pairRates(tune, t)
		if fh.P() <= maxFalse && hit.P() > bestHit {
			best, bestHit, ok = t, hit.P(), true
		}
	}
	return best, ok
}

// ---- Retrieval ----

type group struct {
	source, lang, split string
	pairs               []Pair
}

func groups(pairs []Pair) []group {
	m := map[[2]string]*group{}
	var order [][2]string
	for _, p := range pairs {
		k := [2]string{p.Source, p.Split}
		if m[k] == nil {
			m[k] = &group{source: p.Source, lang: p.Lang, split: p.Split}
			order = append(order, k)
		}
		m[k].pairs = append(m[k].pairs, p)
	}
	var out []group
	for _, k := range order {
		out = append(out, *m[k])
	}
	return out
}

type query struct {
	B        string
	Category string
	Positive bool
	Anchor   int     // index of its own anchor in the index
	Top      int     // index of the top-1 entry (-1: none)
	Sim      float64 // similarity of the top-1 entry
	ExactTop int     // top-1 by exact search, to measure HNSW recall
}

type retrievalResult struct {
	Source, Lang, Split string
	Size, Anchors       int
	Subsampled          bool
	Skipped             int // queries whose own text is already in the index
	Queries             []query
	Entries             []string // index position -> text, for the wrong-hit sample
}

var errPoolTooSmall = errors.New("filler pool too small")

// retrieve builds an index of size entries (the group's anchors plus filler) in Redis and finds every
// query's top-1 neighbour. When the group has more anchors than half the index, a fixed random subset
// of anchors (with all their queries) is used.
func retrieve(ctx context.Context, rdb *redis.Client, emb *embedder, c config, g group, pool []string, size int) (retrievalResult, error) {
	anchorIdx := map[string]int{}
	var anchors []string
	for _, p := range g.pairs {
		if _, ok := anchorIdx[p.A]; !ok {
			anchorIdx[p.A] = len(anchors)
			anchors = append(anchors, p.A)
		}
	}
	keep := make([]bool, len(anchors))
	sub := len(anchors) > size/2
	if sub {
		perm := rand.New(rand.NewPCG(uint64(size), 1)).Perm(len(anchors))
		for _, i := range perm[:size/2] {
			keep[i] = true
		}
	} else {
		for i := range keep {
			keep[i] = true
		}
	}
	var entries []string // index position -> text
	pos := map[int]int{} // anchor index -> entry position
	for i, a := range anchors {
		if keep[i] {
			pos[i] = len(entries)
			entries = append(entries, a)
		}
	}
	need := size - len(entries)
	if need > len(pool) {
		return retrievalResult{}, fmt.Errorf("%w: need %d filler, have %d", errPoolTooSmall, need, len(pool))
	}
	fill := slices.Clone(pool)
	rand.New(rand.NewPCG(uint64(size), 2)).Shuffle(len(fill), func(i, j int) { fill[i], fill[j] = fill[j], fill[i] })
	entries = append(entries, fill[:need]...)
	if err := emb.ensure(ctx, entries); err != nil {
		return retrievalResult{}, err
	}

	prefix := fmt.Sprintf("semeval:%d:", time.Now().UnixNano())
	ix := cache.NewIndex(rdb, prefix, len(emb.get(entries[0])), 5*time.Second)
	defer rdb.Do(context.Background(), "FT.DROPINDEX", prefix+"semcache", "DD")
	f := cache.Filter{Tenant: "eval", Alias: "eval", Ctx: "eval", Version: "eval"}
	if err := parallel(len(entries), 8, func(i int) error {
		return ix.Add(ctx, emb.get(entries[i]), f, strconv.Itoa(i), time.Hour)
	}); err != nil {
		return retrievalResult{}, err
	}
	if n, err := numDocs(ctx, rdb, prefix+"semcache"); err != nil || n != len(entries) {
		return retrievalResult{}, fmt.Errorf("index holds %d documents, expected %d (eviction? raise CACHE_MAXMEMORY): %v", n, len(entries), err)
	}

	indexed := map[string]bool{}
	for _, e := range entries {
		indexed[normText(e)] = true
	}
	r := retrievalResult{Source: g.source, Lang: g.lang, Split: g.split, Size: size, Anchors: len(pos), Subsampled: sub, Entries: entries}
	for _, p := range g.pairs {
		ai := anchorIdx[p.A]
		if !keep[ai] {
			continue
		}
		// In PAWS most sentences appear in several pairs, so a query's text is often another pair's anchor.
		// The exact cache answers such a query before the semantic one, so it says nothing about the threshold.
		if indexed[normText(p.B)] {
			r.Skipped++
			continue
		}
		r.Queries = append(r.Queries, query{Category: p.Category, Positive: p.Label == 1, Anchor: pos[ai], B: p.B})
	}
	vecs := make([][]float32, len(entries))
	for i, t := range entries {
		vecs[i] = emb.get(t)
	}
	err := parallel(len(r.Queries), 8, func(i int) error {
		q := &r.Queries[i]
		v := emb.get(q.B)
		key, sim, found, err := ix.Search(ctx, v, f)
		if err != nil {
			return err
		}
		q.Top, q.Sim = -1, 0
		if found {
			q.Top, _ = strconv.Atoi(key)
			q.Sim = sim
		}
		q.ExactTop = exactTop(vecs, v)
		return nil
	})
	logf("retrieval %s/%s size %d: %d anchors, %d queries", g.source, g.split, size, len(pos), len(r.Queries))
	return r, err
}

func exactTop(vecs [][]float32, v []float32) int {
	best, bi := -2.0, -1
	for i, e := range vecs {
		if s := cosine(e, v); s > best {
			best, bi = s, i
		}
	}
	return bi
}

func numDocs(ctx context.Context, rdb *redis.Client, index string) (int, error) {
	res, err := rdb.Do(ctx, "FT.INFO", index).Slice()
	if err != nil {
		return 0, err
	}
	for i := 0; i+1 < len(res); i += 2 {
		if k, _ := res[i].(string); k == "num_docs" {
			switch v := res[i+1].(type) {
			case string:
				return strconv.Atoi(v)
			case int64:
				return int(v), nil
			}
		}
	}
	return 0, errors.New("num_docs not found")
}

func parallel(n, workers int, fn func(i int) error) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		ferr error
		next int
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				if ferr != nil || next >= n {
					mu.Unlock()
					return
				}
				i := next
				next++
				mu.Unlock()
				if err := fn(i); err != nil {
					mu.Lock()
					if ferr == nil {
						ferr = err
					}
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	return ferr
}

// retrievalRates counts, at threshold t: correct hits and wrong hits among paraphrase queries, false
// hits among hard-negative queries, and the bad-hit rate (wrong + false) over all queries.
type retrievalRates struct {
	Correct, Wrong, False, Bad rate
}

func ratesAt(qs []query, t float64) retrievalRates {
	var r retrievalRates
	for _, q := range qs {
		hit := q.Top >= 0 && q.Sim >= t
		r.Bad.N++
		if q.Positive {
			r.Correct.N++
			r.Wrong.N++
			if hit && q.Top == q.Anchor {
				r.Correct.K++
			} else if hit {
				r.Wrong.K++
				r.Bad.K++
			}
		} else {
			r.False.N++
			if hit {
				r.False.K++
				r.Bad.K++
			}
		}
	}
	return r
}

// pickRetrieval returns the threshold with the highest correct-hit rate whose bad-hit rate is ≤ 1%.
func pickRetrieval(qs []query) (float64, bool) {
	best, bestHit, ok := 0.999, -1.0, false
	for _, t := range thresholds() {
		r := ratesAt(qs, t)
		if r.Bad.P() <= maxFalse && r.Correct.P() > bestHit {
			best, bestHit, ok = t, r.Correct.P(), true
		}
	}
	return best, ok
}

// ---- Report ----

type report struct {
	cfg       config
	info      string
	pairs     []Pair
	identical map[dataKey]int
	pairwise  []pairwiseResult
	retrieval []retrievalResult
}

func (r *report) find(source, split string, size int) []query {
	for _, x := range r.retrieval {
		if x.Source == source && x.Split == split && x.Size == size {
			return x.Queries
		}
	}
	return nil
}

func (r *report) write() error {
	var b strings.Builder
	name := strings.ReplaceAll(r.cfg.model, "/", "_")
	fmt.Fprintf(&b, "# Semantic cache threshold evaluation: %s\n\n", r.cfg.model)
	fmt.Fprintf(&b, "- Generated: %s by `tools/semeval/eval`\n- Embeddings: %s\n", time.Now().UTC().Format(time.RFC3339), r.info)
	b.WriteString("- Threshold rule: highest hit rate with a false-hit rate ≤ 1% (pairwise), or with (wrong + false hits) / all queries ≤ 1% (retrieval); chosen on the tune split, reported on the test split. Intervals are Wilson 95%.\n")
	fmt.Fprintf(&b, "- Thresholds swept from 0.500 to 0.999 in steps of %g.\n", sweepStep)
	fmt.Fprintf(&b, "- Curves (test split): `%s_pairwise.svg`, `%s_retrieval.svg`; numbers in `%s_curves.csv`.\n\n", name, name, name)

	b.WriteString("## Data\n\nPairs whose two texts are identical after normalization are dropped (they score 1.0 with any model).\n\n")
	b.WriteString("| Source | Language | Split | Paraphrase pairs | Hard-negative pairs | Identical pairs dropped |\n|---|---|---|---:|---:|---:|\n")
	cnt := map[dataKey][2]int{}
	var keys []dataKey
	for _, p := range r.pairs {
		k := dataKey{p.Source, p.Lang, p.Split}
		if _, ok := cnt[k]; !ok {
			keys = append(keys, k)
		}
		c := cnt[k]
		c[1-p.Label]++
		cnt[k] = c
	}
	for _, k := range keys {
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %d | %d |\n", k.Source, k.Lang, k.Split, cnt[k][0], cnt[k][1], r.identical[k])
	}

	b.WriteString("\n## Pairwise\n\n| Set | Threshold (tune) | Test hit rate | Test false-hit rate |\n|---|---:|---|---|\n")
	for _, p := range r.pairwise {
		t := fmt.Sprintf("%.4f", p.Threshold)
		if !p.Feasible {
			t += " (no threshold met the limit)"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", p.Name, t, p.TestHit, p.TestFalse)
	}
	for _, p := range r.pairwise {
		if p.Name == "selfbuilt" {
			b.WriteString("\nSelf-built test false-hit rate by category at its own threshold:\n\n")
			for _, c := range sortedKeys(p.ByCat) {
				fmt.Fprintf(&b, "- %s: %s\n", c, p.ByCat[c])
			}
		}
	}

	b.WriteString("\n## Retrieval\n\nFor each source and index size: the threshold chosen on the tune split, and the test-split rates at that threshold. Queries whose own text is already in the index are skipped: the exact cache answers them first.\n\n")
	b.WriteString("| Source | Index size | Anchors (test) | Queries skipped (test) | Threshold (tune) | Correct hits | Wrong hits | False hits | Bad hits / all | HNSW top-1 = exact top-1 |\n|---|---:|---:|---:|---:|---|---|---|---|---:|\n")
	for _, x := range r.retrieval {
		if x.Split != "test" {
			continue
		}
		tune := r.find(x.Source, "tune", x.Size)
		if tune == nil {
			continue
		}
		t, ok := pickRetrieval(tune)
		ts := fmt.Sprintf("%.4f", t)
		if !ok {
			ts += " (none met the limit)"
		}
		rr := ratesAt(x.Queries, t)
		same := 0
		for _, q := range x.Queries {
			if q.Top == q.ExactTop {
				same++
			}
		}
		anchors := strconv.Itoa(x.Anchors)
		if x.Subsampled {
			anchors += " (subsample)"
		}
		fmt.Fprintf(&b, "| %s | %d | %s | %d | %s | %s | %s | %s | %s | %.1f%% |\n", x.Source, x.Size, anchors, x.Skipped, ts, rr.Correct, rr.Wrong, rr.False, rr.Bad,
			100*float64(same)/float64(len(x.Queries)))
	}

	b.WriteString("\n## Thresholds per language (retrieval, pooled over sources at the largest index size per language)\n\n")
	for _, lang := range r.cfg.langs {
		size := 0
		for _, x := range r.retrieval {
			if x.Lang == lang && x.Size > size {
				size = x.Size
			}
		}
		variants := []struct {
			name string
			skip string
		}{{"all sources", ""}}
		if lang == "en" {
			variants = append(variants, struct {
				name string
				skip string
			}{"without PAWS", "paws"})
		}
		for _, v := range variants {
			var tune, test []query
			var srcs []string
			for _, x := range r.retrieval {
				if x.Lang != lang || x.Size != size || x.Source == v.skip {
					continue
				}
				if x.Split == "tune" {
					tune = append(tune, x.Queries...)
					srcs = append(srcs, x.Source)
				} else {
					test = append(test, x.Queries...)
				}
			}
			if len(tune) == 0 {
				continue
			}
			t, ok := pickRetrieval(tune)
			rr := ratesAt(test, t)
			note := ""
			if !ok {
				note = " (no threshold met the limit)"
			}
			fmt.Fprintf(&b, "- **%s, %s** (%s; index size %d): threshold **%.4f**%s — test correct hits %s, wrong hits %s, false hits %s\n",
				lang, v.name, strings.Join(srcs, " + "), size, t, note, rr.Correct, rr.Wrong, rr.False)
		}
	}
	if err := r.writeWrongHits(); err != nil {
		return err
	}
	if err := os.MkdirAll(r.cfg.out, 0o755); err != nil {
		return err
	}
	if err := r.writeCurves(name); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.cfg.out, name+".md"), []byte(b.String()), 0o644)
}

// writeWrongHits writes up to 25 wrong hits per source (test split, largest index) for inspection by
// hand. The file quotes public data, so it stays in the git-ignored public directory.
func (r *report) writeWrongHits() error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Wrong hits for inspection (%s)\n\nTest split: paraphrase queries whose top-1 is another entry, at the source's tune threshold. QQP: every wrong hit at every index size (for the audit); other sources: the first 25 at the largest size.\n", r.cfg.model)
	largest := map[string]int{}
	for _, x := range r.retrieval {
		if x.Split == "test" && x.Size > largest[x.Source] {
			largest[x.Source] = x.Size
		}
	}
	for _, x := range r.retrieval {
		if x.Split != "test" || (x.Source != "qqp" && x.Size != largest[x.Source]) {
			continue
		}
		t, _ := pickRetrieval(r.find(x.Source, "tune", x.Size))
		fmt.Fprintf(&b, "\n## %s (index %d, threshold %.4f)\n\n", x.Source, x.Size, t)
		n := 0
		for _, q := range x.Queries {
			if q.Positive && q.Top >= 0 && q.Top != q.Anchor && q.Sim >= t && (x.Source == "qqp" || n < 25) {
				n++
				fmt.Fprintf(&b, "- %s-%d-%02d %.4f\n  - query: %s\n  - expected: %s\n  - got: %s\n", x.Source, x.Size, n, q.Sim, q.B, x.Entries[q.Anchor], x.Entries[q.Top])
			}
		}
	}
	return os.WriteFile(filepath.Join(r.cfg.data, "public", "wrong_hits_"+strings.ReplaceAll(r.cfg.model, "/", "_")+".md"), []byte(b.String()), 0o644)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
