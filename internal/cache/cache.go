package cache

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// Cache layers, used as metric label values and X-Gateway-Cache values.
const (
	LayerExact    = "exact"
	LayerSemantic = "semantic"
)

type Options struct {
	Store    *Store
	Versions *Versions
	// When Index and Embedder are nil, the semantic cache is not used.
	Index        *Index
	Embedder     Embedder
	EmbedTimeout time.Duration
	// SemanticLanguages lists the languages (see Language) whose queries may use the semantic cache; queries in any other
	// language use the exact cache only (neither looked up in nor written to the semantic index). nil: every language.
	SemanticLanguages []string
	QueueSize         int
	Metrics           *observability.Metrics
	Logger            *slog.Logger
}

// Cache combines the exact cache, semantic cache, version tracking, singleflight, and asynchronous writes.
type Cache struct {
	store    *Store
	versions *Versions
	index    *Index
	embedder Embedder
	embedTO  time.Duration
	langs    map[string]bool // nil: every language
	group    *Group
	m        *observability.Metrics
	log      *slog.Logger

	writes chan writeJob
	wg     sync.WaitGroup
}

func New(opts Options) *Cache {
	if opts.QueueSize <= 0 {
		opts.QueueSize = 1000
	}
	if opts.EmbedTimeout <= 0 {
		opts.EmbedTimeout = 150 * time.Millisecond
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	c := &Cache{store: opts.Store, versions: opts.Versions, index: opts.Index, embedder: opts.Embedder,
		embedTO: opts.EmbedTimeout, group: NewGroup(), m: opts.Metrics, log: opts.Logger,
		writes: make(chan writeJob, opts.QueueSize)}
	if opts.SemanticLanguages != nil {
		c.langs = map[string]bool{}
		for _, l := range opts.SemanticLanguages {
			c.langs[l] = true
		}
	}
	for i := 0; i < 2; i++ {
		c.wg.Add(1)
		go c.writer()
	}
	return c
}

// Close returns after draining the remaining writes in the queue.
func (c *Cache) Close() {
	close(c.writes)
	c.wg.Wait()
}

func (c *Cache) Group() *Group { return c.group }

// Semantic reports whether the semantic cache is configured.
func (c *Cache) Semantic() bool { return c.index != nil && c.embedder != nil }

// Lookup describes one lookup. Target is the ID of the alias's primary target (provider/model).
type Lookup struct {
	Material  Material
	Decision  Decision
	Tenant    string
	Alias     string
	Target    string
	TTL       time.Duration
	Threshold float64
}

// Hit is a single hit.
type Hit struct {
	Entry      *Entry
	Resp       *openai.ChatCompletionResponse
	Layer      string
	Similarity float64
}

// Get queries the exact cache, then the semantic cache. On a miss, the returned vector (the embedding computed for the semantic lookup) is passed to Put for reuse.
// Any cache failure is treated as a miss.
func (c *Cache) Get(ctx context.Context, l Lookup) (*Hit, []float32) {
	if !l.Decision.Read {
		return nil, nil
	}
	current := c.versions.Current(ctx, l.Target)
	if hit := c.exact(ctx, l.Material.Key, current, LayerExact); hit != nil {
		return hit, nil
	}
	if !l.Decision.Semantic || !c.Semantic() || l.Material.Query == "" {
		return nil, nil
	}
	if !c.languageAllowed(l.Material.Query) {
		c.m.CacheLookups.WithLabelValues(LayerSemantic, "skipped_language").Inc()
		return nil, nil
	}
	vec, result := c.embed(ctx, l.Material.Query)
	if vec == nil {
		skipped := "skipped"
		if result == "busy" {
			skipped = "skipped_busy"
		}
		c.m.CacheLookups.WithLabelValues(LayerSemantic, skipped).Inc()
		return nil, nil
	}
	key, sim, found, err := c.index.Search(ctx, vec, Filter{Tenant: l.Tenant, Alias: l.Alias, Ctx: l.Material.CtxHash, Version: current})
	switch {
	case err != nil:
		c.log.Warn("semantic cache search failed", slog.Any("err", err))
		c.m.CacheLookups.WithLabelValues(LayerSemantic, "skipped").Inc()
		return nil, vec
	case !found:
		c.m.CacheLookups.WithLabelValues(LayerSemantic, "miss").Inc()
		return nil, vec
	case sim < l.Threshold:
		c.m.CacheSimilarity.WithLabelValues("miss").Observe(sim)
		c.m.CacheLookups.WithLabelValues(LayerSemantic, "miss").Inc()
		return nil, vec
	}
	c.m.CacheSimilarity.WithLabelValues("hit").Observe(sim)
	hit := c.exact(ctx, key, current, LayerSemantic)
	if hit == nil {
		return nil, vec // the entry the semantic document points to has been evicted or its version doesn't match
	}
	hit.Similarity = sim
	return hit, vec
}

func (c *Cache) exact(ctx context.Context, key, current, layer string) *Hit {
	e, err := c.store.Get(ctx, key)
	switch {
	case err != nil:
		c.log.Warn("cache lookup failed", slog.String("layer", layer), slog.Any("err", err))
		c.m.CacheLookups.WithLabelValues(layer, "skipped").Inc()
		return nil
	case e == nil:
		c.m.CacheLookups.WithLabelValues(layer, "miss").Inc()
		return nil
	case current != "" && e.Version != current:
		// The primary target has moved to a new version: stop returning the old answer and delete it while we're here.
		c.m.CacheLookups.WithLabelValues(layer, "version_mismatch").Inc()
		_ = c.store.Delete(ctx, key)
		return nil
	}
	resp, err := e.Decode()
	if err != nil {
		c.m.CacheLookups.WithLabelValues(layer, "skipped").Inc()
		return nil
	}
	c.m.CacheLookups.WithLabelValues(layer, "hit").Inc()
	c.m.CacheHits.WithLabelValues(layer).Inc()
	return &Hit{Entry: e, Resp: resp, Layer: layer}
}

func (c *Cache) languageAllowed(query string) bool {
	return c.langs == nil || c.langs[Language(query)]
}

// embed computes the embedding under a short timeout; on timeout or error it returns nil (skip the semantic cache without affecting the request).
// result is ok, timeout, error, or busy (the embedder's in-flight cap was reached; not observed as a latency).
func (c *Cache) embed(ctx context.Context, text string) ([]float32, string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.embedTO)
	defer cancel()
	start := time.Now()
	vec, err := c.embedder.Embed(ctx, text)
	result := "ok"
	switch {
	case errors.Is(err, ErrEmbedBusy):
		return nil, "busy"
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		result, vec = "timeout", nil
	case err != nil:
		result, vec = "error", nil
	}
	c.m.CacheEmbedding.WithLabelValues(result).Observe(time.Since(start).Seconds())
	return vec, result
}

// ObserveVersion records the version of a successful response from the primary target (cacheable or not).
func (c *Cache) ObserveVersion(ctx context.Context, target string, resp *openai.ChatCompletionResponse) {
	if resp != nil {
		c.versions.Observe(ctx, target, VersionOf(resp.Model, resp.SystemFingerprint))
	}
}

type writeJob struct {
	lookup Lookup
	entry  *Entry
	vec    []float32
}

// Put writes asynchronously (bounded queue; drops and counts when full) without adding request latency. The caller guarantees resp comes from the primary target and is complete and cacheable.
func (c *Cache) Put(l Lookup, resp *openai.ChatCompletionResponse, provider, model string, vec []float32) {
	if !l.Decision.Write {
		return
	}
	e := &Entry{Response: resp.Raw, Provider: provider, Model: model,
		Version: VersionOf(resp.Model, resp.SystemFingerprint), CreatedAt: time.Now()}
	select {
	case c.writes <- writeJob{lookup: l, entry: e, vec: vec}:
	default:
		c.m.CacheWriteDropped.WithLabelValues(LayerExact).Inc()
	}
}

func (c *Cache) writer() {
	defer c.wg.Done()
	for job := range c.writes {
		ctx := context.Background()
		l := job.lookup
		if err := c.store.Set(ctx, l.Material.Key, job.entry, l.TTL); err != nil {
			c.m.CacheWriteDropped.WithLabelValues(LayerExact).Inc()
			continue
		}
		if !l.Decision.Semantic || !c.Semantic() || l.Material.Query == "" || !c.languageAllowed(l.Material.Query) {
			continue
		}
		vec := job.vec
		if vec == nil { // no embedding computed at lookup time (e.g. refresh mode doesn't read the cache)
			if vec, _ = c.embed(ctx, l.Material.Query); vec == nil {
				c.m.CacheWriteDropped.WithLabelValues(LayerSemantic).Inc()
				continue
			}
		}
		f := Filter{Tenant: l.Tenant, Alias: l.Alias, Ctx: l.Material.CtxHash, Version: job.entry.Version}
		if err := c.index.Add(ctx, vec, f, l.Material.Key, l.TTL); err != nil {
			c.m.CacheWriteDropped.WithLabelValues(LayerSemantic).Inc()
		}
	}
}
