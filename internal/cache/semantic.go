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

// Embedder 把文本转换为向量。
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// TEI 调用 HuggingFace text-embeddings-inference 的 POST /embed（DESIGN.md §16.9）。
type TEI struct {
	url    string
	client *http.Client
}

func NewTEI(baseURL string) *TEI {
	return &TEI{url: strings.TrimRight(baseURL, "/") + "/embed", client: &http.Client{}}
}

func (t *TEI) Embed(ctx context.Context, text string) ([]float32, error) {
	body, _ := json.Marshal(map[string]any{"inputs": []string{text}, "normalize": true})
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

// Filter 是语义查询的精确过滤条件：只在同一租户、同一别名、同一上下文（除最后一个问题外完全相同）、
// 同一模型版本的条目之间做最近邻匹配。
type Filter struct {
	Tenant, Alias, Ctx, Version string
}

// Index 是缓存实例上的 RediSearch 向量索引（HNSW，余弦距离）。文档指向精确缓存的条目 key，
// 不重复存储响应；精确缓存的条目被淘汰后，语义命中会因为找不到条目而按未命中处理。
type Index struct {
	rdb       redis.UniversalClient // 必须使用 RESP2（Protocol: 2），FT.SEARCH 的返回按数组解析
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

// Ensure 在索引不存在时创建它。索引的 DIM 来自配置，换 embedding 模型需要删除重建。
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

// Search 返回最近邻条目的精确缓存 key 与相似度（1 − 余弦距离）。没有候选时 found = false。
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
	// RESP2：[总数, 文档 id, [字段, 值, ...]]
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

// Add 写入一个语义文档。文档的 TTL 与精确缓存条目相同。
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

// tagValue 是写入 TAG 字段的值：空字符串无法在查询中表达，用占位符代替（写入与查询保持一致）。
func tagValue(s string) string {
	if s == "" {
		return "__empty__"
	}
	return s
}

// escapeTag 转义 TAG 查询中的特殊字符（RediSearch 中除字母数字和下划线外的标点都需要转义）。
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
