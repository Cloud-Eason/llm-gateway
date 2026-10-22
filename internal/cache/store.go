package cache

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

// Store 把精确缓存条目存在独立的缓存 Redis 实例（maxmemory + allkeys-lru，DESIGN.md §16.2）。
// 所有操作都有短超时：缓存不可用时查找按未命中处理、写入直接放弃，缓存永远不影响请求成功。
type Store struct {
	rdb       redis.UniversalClient
	prefix    string
	opTimeout time.Duration
}

func NewStore(rdb redis.UniversalClient, prefix string, opTimeout time.Duration) *Store {
	return &Store{rdb: rdb, prefix: prefix, opTimeout: opTimeout}
}

func (s *Store) key(k string) string { return s.prefix + "cache:" + k }

func (s *Store) ctx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.opTimeout)
}

// Get 返回缓存条目；未命中时返回 (nil, nil)。
func (s *Store) Get(ctx context.Context, key string) (*Entry, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	b, err := s.rdb.Get(ctx, s.key(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var e Entry
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, err
	}
	return &e, nil
}

func (s *Store) Set(ctx context.Context, key string, e *Entry, ttl time.Duration) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	return s.rdb.Set(ctx, s.key(key), b, ttl).Err()
}

func (s *Store) Delete(ctx context.Context, key string) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	return s.rdb.Del(ctx, s.key(key)).Err()
}

// Versions 记录每个目标最近一次观测到的模型版本（DESIGN.md §16.4）。本实例的观测立即生效；
// 其他实例的观测通过缓存 Redis 共享，每个目标最多每 versionSync 同步一次。
type Versions struct {
	rdb       redis.UniversalClient
	prefix    string
	opTimeout time.Duration
	m         *observability.Metrics
	now       func() time.Time

	mu       sync.Mutex
	current  map[string]string
	syncedAt map[string]time.Time
}

const versionSync = 10 * time.Second

func NewVersions(rdb redis.UniversalClient, prefix string, opTimeout time.Duration, m *observability.Metrics) *Versions {
	return &Versions{rdb: rdb, prefix: prefix, opTimeout: opTimeout, m: m, now: time.Now,
		current: map[string]string{}, syncedAt: map[string]time.Time{}}
}

func (v *Versions) key(target string) string { return v.prefix + "cachever:" + target }

// Observe 记录目标的一次成功响应所代表的版本；变化时写入共享存储并计数。
func (v *Versions) Observe(ctx context.Context, target, version string) {
	if version == "" {
		return
	}
	v.mu.Lock()
	prev := v.current[target]
	v.current[target], v.syncedAt[target] = version, v.now()
	v.mu.Unlock()
	if prev == version {
		return
	}
	if prev != "" {
		v.m.CacheVersionChanges.WithLabelValues(target).Inc()
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), v.opTimeout)
	defer cancel()
	_ = v.rdb.Set(ctx, v.key(target), version, 0).Err()
}

// Current 返回目标当前的版本；还没有任何观测时返回空字符串（此时不做版本比较）。
func (v *Versions) Current(ctx context.Context, target string) string {
	v.mu.Lock()
	cur, synced := v.current[target], v.syncedAt[target]
	v.mu.Unlock()
	if v.now().Sub(synced) < versionSync {
		return cur
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), v.opTimeout)
	defer cancel()
	remote, err := v.rdb.Get(ctx, v.key(target)).Result()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.syncedAt[target] = v.now()
	if err == nil && remote != "" {
		v.current[target] = remote
	}
	return v.current[target]
}
