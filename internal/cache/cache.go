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

// 缓存层，用作指标标签与 X-Gateway-Cache 的取值。
const (
	LayerExact    = "exact"
	LayerSemantic = "semantic"
)

type Options struct {
	Store    *Store
	Versions *Versions
	// Index 与 Embedder 为 nil 时不使用语义缓存。
	Index        *Index
	Embedder     Embedder
	EmbedTimeout time.Duration
	QueueSize    int
	Metrics      *observability.Metrics
	Logger       *slog.Logger
}

// Cache 组合精确缓存、语义缓存、版本跟踪、singleflight 与异步写入。
type Cache struct {
	store    *Store
	versions *Versions
	index    *Index
	embedder Embedder
	embedTO  time.Duration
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
	for i := 0; i < 2; i++ {
		c.wg.Add(1)
		go c.writer()
	}
	return c
}

// Close 处理完队列中剩余的写入后返回。
func (c *Cache) Close() {
	close(c.writes)
	c.wg.Wait()
}

func (c *Cache) Group() *Group { return c.group }

// Semantic 报告是否配置了语义缓存。
func (c *Cache) Semantic() bool { return c.index != nil && c.embedder != nil }

// Lookup 描述一次查询。Target 是别名首选目标的 ID（provider/model）。
type Lookup struct {
	Material  Material
	Decision  Decision
	Tenant    string
	Alias     string
	Target    string
	TTL       time.Duration
	Threshold float64
}

// Hit 是一次命中。
type Hit struct {
	Entry      *Entry
	Resp       *openai.ChatCompletionResponse
	Layer      string
	Similarity float64
}

// Get 依次查询精确缓存与语义缓存。返回的向量（语义查询时算出的 embedding）在未命中时交给 Put 复用。
// 缓存的任何故障都按未命中处理。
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
	vec := c.embed(ctx, l.Material.Query)
	if vec == nil {
		c.m.CacheLookups.WithLabelValues(LayerSemantic, "skipped").Inc()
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
		return nil, vec // 语义文档指向的条目已被淘汰或版本不符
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
		// 首选目标已经升级到新版本：旧回答不再返回，顺手删除。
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

// embed 在短超时内计算 embedding；超时或出错返回 nil（跳过语义缓存，不影响请求）。
func (c *Cache) embed(ctx context.Context, text string) []float32 {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.embedTO)
	defer cancel()
	start := time.Now()
	vec, err := c.embedder.Embed(ctx, text)
	result := "ok"
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		result, vec = "timeout", nil
	case err != nil:
		result, vec = "error", nil
	}
	c.m.CacheEmbedding.WithLabelValues(result).Observe(time.Since(start).Seconds())
	return vec
}

// ObserveVersion 记录首选目标一次成功响应的版本（无论是否可缓存）。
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

// Put 异步写入（有界队列，满了丢弃并计数），不增加请求延迟。调用方保证 resp 来自首选目标、完整且可缓存。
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
		if !l.Decision.Semantic || !c.Semantic() || l.Material.Query == "" {
			continue
		}
		vec := job.vec
		if vec == nil { // 查询时没有算 embedding（例如 refresh 模式不读缓存）
			if vec = c.embed(ctx, l.Material.Query); vec == nil {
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
