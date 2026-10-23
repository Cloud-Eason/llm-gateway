package cache

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Embedder converts text to a vector.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// ErrEmbedBusy is returned by an embedder from LimitEmbedder when its limit of calls in flight is reached.
var ErrEmbedBusy = errors.New("embedding service: too many calls in flight")

// LimitEmbedder caps the embedding calls in flight at n (n <= 0: no cap). A call over the cap fails at once with
// ErrEmbedBusy instead of queueing: a semantic lookup that would wait past its budget is skipped without the wait,
// and the calls that are sent stay within budget (DESIGN.md §16.9, §16.11).
func LimitEmbedder(e Embedder, n int) Embedder {
	if n <= 0 {
		return e
	}
	return &limitEmbedder{e: e, sem: make(chan struct{}, n)}
}

type limitEmbedder struct {
	e   Embedder
	sem chan struct{}
}

func (l *limitEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	select {
	case l.sem <- struct{}{}:
	default:
		return nil, ErrEmbedBusy
	}
	defer func() { <-l.sem }()
	return l.e.Embed(ctx, text)
}

// EvaluatedModel and EvaluatedPrefix are the embedding model and input prefix that the default semantic_threshold and
// semantic_languages were evaluated with (DESIGN.md §16.10); with any other model they need a new evaluation.
const (
	EvaluatedModel  = "intfloat/multilingual-e5-small"
	EvaluatedPrefix = "query: "
)

// EvaluationWarning returns a warning when the served model or the prefix is not the evaluated one, or "".
func EvaluationWarning(modelID, prefix string) string {
	if modelID == EvaluatedModel && prefix == EvaluatedPrefix {
		return ""
	}
	return fmt.Sprintf("the embedding service serves %q with prefix %q, but semantic_threshold and semantic_languages were evaluated for %q with prefix %q (DESIGN.md §16.10): similarities are not comparable across models, so re-run tools/semeval before relying on the semantic cache",
		modelID, prefix, EvaluatedModel, EvaluatedPrefix)
}

// TEI calls HuggingFace text-embeddings-inference's POST /embed (DESIGN.md §16.9).
type TEI struct {
	base   string
	url    string
	prefix string
	client *http.Client
}

// NewTEI returns a client that prepends prefix to every input (E5 models expect "query: ", §5.5.1).
func NewTEI(baseURL, prefix string) *TEI {
	base := strings.TrimRight(baseURL, "/")
	return &TEI{base: base, url: base + "/embed", prefix: prefix, client: &http.Client{}}
}

// Prefix is the input prefix the client prepends.
func (t *TEI) Prefix() string { return t.prefix }

// ModelID asks the service which model it serves (GET /info).
func (t *TEI) ModelID(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.base+"/info", nil)
	if err != nil {
		return "", err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("embedding service /info: status %d", resp.StatusCode)
	}
	var info struct {
		ModelID string `json:"model_id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return "", err
	}
	return info.ModelID, nil
}

func (t *TEI) Embed(ctx context.Context, text string) ([]float32, error) {
	body, _ := json.Marshal(map[string]any{"inputs": []string{t.prefix + text}, "normalize": true})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("embedding service: status %d", resp.StatusCode)
	}
	var out [][]float32
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	if len(out) != 1 || len(out[0]) == 0 {
		return nil, errors.New("embedding service: empty response")
	}
	return out[0], nil
}

// Filter is the exact-match filter for semantic lookups: nearest-neighbour matching only among entries with the same tenant, same alias, same context (identical except for the last question),
// and same model version.
type Filter struct {
	Tenant, Alias, Ctx, Version string
}

// Index is the RediSearch vector index on the cache instance (HNSW, cosine distance). Documents point to exact-cache entry keys
// rather than storing responses again; once an exact-cache entry is evicted, a semantic hit finds no entry and is treated as a miss.
type Index struct {
	rdb       redis.UniversalClient // must use RESP2 (Protocol: 2); FT.SEARCH replies are parsed as arrays
	prefix    string
	dim       int
	opTimeout time.Duration

	once    sync.Mutex
	created bool
}

func NewIndex(rdb redis.UniversalClient, prefix string, dim int, opTimeout time.Duration) *Index {
	return &Index{rdb: rdb, prefix: prefix, dim: dim, opTimeout: opTimeout}
}

func (ix *Index) name() string { return ix.prefix + "semcache" }

// Ensure creates the index if it doesn't exist. The index DIM comes from config; switching embedding models requires dropping and recreating it.
func (ix *Index) Ensure(ctx context.Context) error {
	ix.once.Lock()
	defer ix.once.Unlock()
	if ix.created {
		return nil
	}
	err := ix.rdb.Do(ctx, "FT.CREATE", ix.name(), "ON", "HASH", "PREFIX", "1", ix.prefix+"sc:",
		"SCHEMA", "tenant", "TAG", "alias", "TAG", "ctx", "TAG", "version", "TAG",
		"vec", "VECTOR", "HNSW", "6", "TYPE", "FLOAT32", "DIM", strconv.Itoa(ix.dim), "DISTANCE_METRIC", "COSINE").Err()
	if err != nil && !strings.Contains(err.Error(), "already exists") {
		return err
	}
	ix.created = true
	return nil
}

// Search returns the exact-cache key of the nearest-neighbour entry and its similarity (1 − cosine distance). found = false when there are no candidates.
func (ix *Index) Search(ctx context.Context, vec []float32, f Filter) (entryKey string, similarity float64, found bool, err error) {
	if err := ix.Ensure(ctx); err != nil {
		return "", 0, false, err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ix.opTimeout)
	defer cancel()
	query := fmt.Sprintf("(@tenant:{%s} @alias:{%s} @ctx:{%s} @version:{%s})=>[KNN 1 @vec $q AS dist]",
		escapeTag(f.Tenant), escapeTag(f.Alias), escapeTag(f.Ctx), escapeTag(f.Version))
	res, err := ix.rdb.Do(ctx, "FT.SEARCH", ix.name(), query, "PARAMS", "2", "q", vecBytes(vec),
		"SORTBY", "dist", "RETURN", "2", "entry", "dist", "LIMIT", "0", "1", "DIALECT", "2").Slice()
	if err != nil {
		return "", 0, false, err
	}
	// RESP2: [total, doc id, [field, value, ...]]
	if len(res) < 3 {
		return "", 0, false, nil
	}
	fields, _ := res[2].([]any)
	var dist float64 = math.NaN()
	for i := 0; i+1 < len(fields); i += 2 {
		name, _ := fields[i].(string)
		val, _ := fields[i+1].(string)
		switch name {
		case "entry":
			entryKey = val
		case "dist":
			dist, _ = strconv.ParseFloat(val, 64)
		}
	}
	if entryKey == "" || math.IsNaN(dist) {
		return "", 0, false, nil
	}
	return entryKey, 1 - dist, true, nil
}

// Add writes a semantic document. The document's TTL matches the exact-cache entry's.
func (ix *Index) Add(ctx context.Context, vec []float32, f Filter, entryKey string, ttl time.Duration) error {
	if err := ix.Ensure(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ix.opTimeout)
	defer cancel()
	doc := ix.prefix + "sc:" + entryKey
	_, err := ix.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, doc, "tenant", tagValue(f.Tenant), "alias", tagValue(f.Alias), "ctx", tagValue(f.Ctx), "version", tagValue(f.Version),
			"entry", entryKey, "vec", vecBytes(vec))
		p.Expire(ctx, doc, ttl)
		return nil
	})
	return err
}

func vecBytes(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, x := range v {
		binary.LittleEndian.PutUint32(b[4*i:], math.Float32bits(x))
	}
	return b
}

// tagValue is the value written to a TAG field: an empty string can't be expressed in a query, so a placeholder is used instead (consistent between writes and queries).
func tagValue(s string) string {
	if s == "" {
		return "__empty__"
	}
	return s
}

// escapeTag escapes special characters in TAG queries (in RediSearch, all punctuation other than alphanumerics and underscore must be escaped).
func escapeTag(s string) string {
	s = tagValue(s)
	var b strings.Builder
	for _, r := range s {
		if !(r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r > 127) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}
