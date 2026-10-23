// Command cachereplay measures the semantic cache's moving parts (DESIGN.md §16.11).
//
// Embedding latency: questions from the self-built evaluation set are embedded one per request through the gateway's own
// TEI client (cache.NewTEI, the same prefix and HTTP path as a semantic lookup), with N requests in flight (closed loop:
// each of N workers sends its next request as soon as the previous one returns). Every request runs without the lookup
// timeout so the full distribution is visible; the report compares it with the budget (cache.embedding.timeout, 150ms).
// A second set of runs is open loop: requests arrive at a fixed mean rate (Poisson), as semantic lookups would at a given
// request rate, whatever the latency.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

type config struct {
	tei, prefix, data, out string
	mode                   string
	abandonN               int
	abandonAfter           time.Duration
	caps                   []int
	levels                 []int
	rates                  []float64
	requests, warmup       int
	budget                 time.Duration
}

func main() {
	var c config
	var levels, rates, caps string
	flag.StringVar(&c.mode, "mode", "latency", "latency: latency under load; abandon: does the service compute abandoned requests; budget: in-flight caps against the budget")
	flag.StringVar(&caps, "caps", "0,4,6,8,12", "budget mode: in-flight caps to compare (0: none)")
	flag.IntVar(&c.abandonN, "abandon-requests", 400, "abandon mode: requests sent at once")
	flag.DurationVar(&c.abandonAfter, "abandon-after", 150*time.Millisecond, "abandon mode: client timeout (the lookup budget)")
	flag.StringVar(&c.tei, "tei", "http://localhost:8090", "text-embeddings-inference base URL")
	flag.StringVar(&c.prefix, "prefix", "query: ", "input prefix, as cache.embedding.prefix in the gateway")
	flag.StringVar(&c.data, "data", "tools/semeval/data/anchors.jsonl", "questions to embed (self-built evaluation set)")
	flag.StringVar(&levels, "concurrency", "1,2,4,8,16,32", "requests in flight, one run each")
	flag.StringVar(&rates, "rates", "20,40,50,60,70,80", "open-loop arrival rates (requests per second), one run each")
	flag.IntVar(&c.requests, "requests", 1000, "measured requests per run")
	flag.IntVar(&c.warmup, "warmup", 100, "unmeasured requests before each run")
	flag.DurationVar(&c.budget, "budget", 150*time.Millisecond, "embedding budget of a semantic lookup (cache.embedding.timeout)")
	flag.StringVar(&c.out, "out", "tools/cachereplay/results", "where the report is written")
	flag.Parse()
	for _, s := range strings.Split(levels, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 1 {
			fail(fmt.Errorf("bad -concurrency %q", levels))
		}
		c.levels = append(c.levels, n)
	}
	for _, s := range strings.Split(rates, ",") {
		v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil || v <= 0 {
			fail(fmt.Errorf("bad -rates %q", rates))
		}
		c.rates = append(c.rates, v)
	}
	for _, s := range strings.Split(caps, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 0 {
			fail(fmt.Errorf("bad -caps %q", caps))
		}
		c.caps = append(c.caps, n)
	}
	if err := run(c); err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "cachereplay:", err)
	os.Exit(1)
}

func logf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05 ")+format+"\n", a...)
}

type teiInfo struct {
	ModelID          string `json:"model_id"`
	Version          string `json:"version"`
	MaxBatchTokens   int    `json:"max_batch_tokens"`
	MaxBatchRequests int    `json:"max_batch_requests"`
}

type result struct {
	inFlight     int
	rate         float64         // open loop: mean arrival rate
	lat          []time.Duration // sorted
	errors       int
	wall         time.Duration
	overBudget   int
	budget       time.Duration
	requestsSent int
}

func (r result) pct(p float64) time.Duration {
	if len(r.lat) == 0 {
		return 0
	}
	i := int(p*float64(len(r.lat))+0.999999) - 1 // nearest rank
	return r.lat[max(0, min(i, len(r.lat)-1))]
}

func run(c config) error {
	texts, err := loadTexts(c.data)
	if err != nil {
		return err
	}
	info, err := fetchInfo(c.tei)
	if err != nil {
		return err
	}
	logf("%d questions; %s (TEI %s)", len(texts), info.ModelID, info.Version)
	switch c.mode {
	case "abandon":
		return abandon(c, texts, c.abandonN, c.abandonAfter)
	case "budget":
		return budgetMode(c, texts)
	case "latency":
	default:
		return fmt.Errorf("unknown -mode %q", c.mode)
	}
	tei := cache.NewTEI(c.tei, c.prefix)
	var results []result
	next := 0
	for _, n := range c.levels {
		measure(tei, texts, &next, n, c.warmup)
		r := measure(tei, texts, &next, n, c.requests)
		r.budget = c.budget
		for _, d := range r.lat {
			if d > c.budget {
				r.overBudget++
			}
		}
		logf("in flight %2d: p50 %s p99 %s, %.0f req/s, %d errors", n, ms(r.pct(0.5)), ms(r.pct(0.99)), float64(len(r.lat))/r.wall.Seconds(), r.errors)
		results = append(results, r)
	}
	var open []result
	for _, rate := range c.rates {
		r := measureOpen(tei, texts, &next, rate, c.requests)
		r.budget = c.budget
		for _, d := range r.lat {
			if d > c.budget {
				r.overBudget++
			}
		}
		logf("%3.0f req/s: p50 %s p99 %s, %d errors", rate, ms(r.pct(0.5)), ms(r.pct(0.99)), r.errors)
		open = append(open, r)
	}
	return writeReport(c, info, texts, results, open)
}

// measure sends count requests with n in flight, taking texts round-robin from *next.
func measure(tei *cache.TEI, texts []string, next *int, n, count int) result {
	var (
		sent atomic.Int64
		mu   sync.Mutex
		wg   sync.WaitGroup
		r    = result{inFlight: n, requestsSent: count}
	)
	start := *next
	*next += count
	t0 := time.Now()
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(sent.Add(1)) - 1
				if i >= count {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				s := time.Now()
				_, err := tei.Embed(ctx, texts[(start+i)%len(texts)])
				d := time.Since(s)
				cancel()
				mu.Lock()
				if err != nil {
					r.errors++
				} else {
					r.lat = append(r.lat, d)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	r.wall = time.Since(t0)
	slices.Sort(r.lat)
	return r
}

// measureOpen sends count requests with exponential inter-arrival times at the given mean rate, each in its own goroutine.
func measureOpen(tei *cache.TEI, texts []string, next *int, rate float64, count int) result {
	var (
		mu sync.Mutex
		wg sync.WaitGroup
		r  = result{rate: rate, requestsSent: count}
	)
	start := *next
	*next += count
	rng := rand.New(rand.NewPCG(uint64(rate), 3))
	t0 := time.Now()
	at := t0
	for i := 0; i < count; i++ {
		at = at.Add(time.Duration(rng.ExpFloat64() / rate * float64(time.Second)))
		time.Sleep(time.Until(at))
		wg.Add(1)
		go func(text string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			s := time.Now()
			_, err := tei.Embed(ctx, text)
			d := time.Since(s)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				r.errors++
			} else {
				r.lat = append(r.lat, d)
			}
		}(texts[(start+i)%len(texts)])
	}
	wg.Wait()
	r.wall = time.Since(t0)
	slices.Sort(r.lat)
	return r
}

func loadTexts(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var a struct {
			Anchor        string   `json:"anchor"`
			Paraphrases   []string `json:"paraphrases"`
			HardNegatives []struct {
				Text string `json:"text"`
			} `json:"hard_negatives"`
		}
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil {
			return nil, err
		}
		out = append(out, a.Anchor)
		out = append(out, a.Paraphrases...)
		for _, h := range a.HardNegatives {
			out = append(out, h.Text)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no questions", path)
	}
	rand.New(rand.NewPCG(1, 2)).Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out, nil
}

func fetchInfo(base string) (teiInfo, error) {
	var info teiInfo
	resp, err := http.Get(strings.TrimRight(base, "/") + "/info")
	if err != nil {
		return info, fmt.Errorf("embedding service: %w", err)
	}
	defer resp.Body.Close()
	return info, json.NewDecoder(resp.Body).Decode(&info)
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond)) }

func cpuModel() string {
	b, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown CPU"
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "model name"); ok {
			return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(v), ":"))
		}
	}
	return "unknown CPU"
}

func writeReport(c config, info teiInfo, texts []string, rs, open []result) error {
	chars := 0
	for _, t := range texts {
		chars += len([]rune(t))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Embedding latency under concurrency: %s\n\n", info.ModelID)
	fmt.Fprintf(&b, "- Generated: %s by `tools/cachereplay`\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- Embedding service: text-embeddings-inference %s on CPU (compose `embedding` profile: no CPU limit, 2 GiB memory), max_batch_tokens %d, max_batch_requests %d\n",
		info.Version, info.MaxBatchTokens, info.MaxBatchRequests)
	fmt.Fprintf(&b, "- Host: %s, %d logical CPUs (shared by the embedding service and this client)\n", cpuModel(), runtime.NumCPU())
	fmt.Fprintf(&b, "- Requests: one question per request through the gateway's TEI client (prefix %q), %d distinct self-built questions (mean %.0f characters), %d unmeasured warm-up requests and %d measured requests per run; closed loop with N requests in flight\n",
		c.prefix, len(texts), float64(chars)/float64(len(texts)), c.warmup, c.requests)
	fmt.Fprintf(&b, "- Budget: %s (`cache.embedding.timeout`; a lookup that exceeds it skips the semantic cache)\n\n", ms(c.budget))
	b.WriteString("## Closed loop: N requests in flight\n\n")
	b.WriteString("| In flight | Throughput | P50 | P90 | P99 | Max | Over budget | Errors |\n|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rs {
		fmt.Fprintf(&b, "| %d | %.0f req/s | %s | %s | %s | %s | %.1f%% (%d/%d) | %d |\n", r.inFlight, float64(len(r.lat))/r.wall.Seconds(),
			ms(r.pct(0.5)), ms(r.pct(0.9)), ms(r.pct(0.99)), ms(r.lat[len(r.lat)-1]), 100*float64(r.overBudget)/float64(len(r.lat)), r.overBudget, len(r.lat), r.errors)
	}
	b.WriteString("\n## Open loop: Poisson arrivals at a fixed mean rate\n\n")
	b.WriteString("| Arrival rate | P50 | P90 | P99 | Max | Over budget | Errors |\n|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range open {
		fmt.Fprintf(&b, "| %.0f req/s | %s | %s | %s | %s | %.1f%% (%d/%d) | %d |\n", r.rate,
			ms(r.pct(0.5)), ms(r.pct(0.9)), ms(r.pct(0.99)), ms(r.lat[len(r.lat)-1]), 100*float64(r.overBudget)/float64(len(r.lat)), r.overBudget, len(r.lat), r.errors)
	}
	if err := os.MkdirAll(c.out, 0o755); err != nil {
		return err
	}
	name := "embedding_latency_" + strings.ReplaceAll(info.ModelID, "/", "_") + ".md"
	return os.WriteFile(filepath.Join(c.out, name), []byte(b.String()), 0o644)
}
