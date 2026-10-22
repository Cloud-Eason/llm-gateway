package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// Invalidation 是通过 Pub/Sub 广播的缓存失效消息。
// TenantID 非空时，还要删除 L1 中属于该租户的全部条目（覆盖与停用并发创建的 key）。
type Invalidation struct {
	Hashes   []string `json:"hashes,omitempty"`
	TenantID string   `json:"tenant_id,omitempty"`
}

// SharedCache 是跨实例共享的 L2 缓存及失效通道。生产实现是 RedisCache，单元测试注入 fake。
type SharedCache interface {
	// Get 返回 (快照, 是否负缓存, 错误)；未命中时三者都是零值。
	Get(ctx context.Context, hash string) (*Principal, bool, error)
	// Set 写入快照；p 为 nil 时写入负缓存。
	Set(ctx context.Context, hash string, p *Principal, ttl time.Duration) error
	Delete(ctx context.Context, hashes ...string) error
	Publish(ctx context.Context, inv Invalidation) error
	// Subscribe 阻塞直到 ctx 结束。每次（重新）订阅成功调用 onSubscribed，每条消息调用 onMessage。
	Subscribe(ctx context.Context, onSubscribed func(), onMessage func(Invalidation)) error
}

// negativeMarker 是负缓存的值。合法快照是 JSON 对象，不会与它冲突。
const negativeMarker = "-"

// RedisCache 用 Redis 实现 SharedCache。所有 key 和频道名都带 prefix。
type RedisCache struct {
	rdb       redis.UniversalClient
	prefix    string
	opTimeout time.Duration
	log       *slog.Logger
}

func NewRedisCache(rdb redis.UniversalClient, prefix string, opTimeout time.Duration, log *slog.Logger) *RedisCache {
	return &RedisCache{rdb: rdb, prefix: prefix, opTimeout: opTimeout, log: log}
}

func (c *RedisCache) key(hash string) string { return c.prefix + "auth:" + hash }

// Channel 是失效消息的 Pub/Sub 频道。必须带前缀：Pub/Sub 对整个 Redis 实例广播，不按 DB 隔离。
func (c *RedisCache) Channel() string { return c.prefix + "auth:invalidate" }

func (c *RedisCache) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.opTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.opTimeout)
}

func (c *RedisCache) Get(ctx context.Context, hash string) (*Principal, bool, error) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	v, err := c.rdb.Get(ctx, c.key(hash)).Bytes()
	switch {
	case errors.Is(err, redis.Nil):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	case string(v) == negativeMarker:
		return nil, true, nil
	}
	var p Principal
	if err := json.Unmarshal(v, &p); err != nil {
		return nil, false, fmt.Errorf("decode cached principal: %w", err)
	}
	return &p, false, nil
}

func (c *RedisCache) Set(ctx context.Context, hash string, p *Principal, ttl time.Duration) error {
	val := []byte(negativeMarker)
	if p != nil {
		var err error
		if val, err = json.Marshal(p); err != nil {
			return err
		}
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.rdb.Set(ctx, c.key(hash), val, ttl).Err()
}

// Delete 用 pipeline 逐个 DEL 而不是一条多 key 的 DEL：切换到 Redis Cluster 时不会因为跨 slot 而失败。
func (c *RedisCache) Delete(ctx context.Context, hashes ...string) error {
	if len(hashes) == 0 {
		return nil
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err := c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, h := range hashes {
			p.Del(ctx, c.key(h))
		}
		return nil
	})
	return err
}

func (c *RedisCache) Publish(ctx context.Context, inv Invalidation) error {
	b, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	return c.rdb.Publish(ctx, c.Channel(), b).Err()
}

// Subscribe 使用 ChannelWithSubscriptions：go-redis 断线重连后会自动重新订阅，并投递一条
// *redis.Subscription 消息——这就是“重连”的信号，调用方据此清空 L1，弥补断线期间丢失的失效消息。
func (c *RedisCache) Subscribe(ctx context.Context, onSubscribed func(), onMessage func(Invalidation)) error {
	ps := c.rdb.Subscribe(ctx, c.Channel())
	defer ps.Close()
	ch := ps.ChannelWithSubscriptions()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-ch:
			if !ok {
				return errors.New("redis subscription closed")
			}
			switch m := msg.(type) {
			case *redis.Subscription:
				if m.Kind == "subscribe" {
					onSubscribed()
				}
			case *redis.Message:
				var inv Invalidation
				if err := json.Unmarshal([]byte(m.Payload), &inv); err != nil {
					c.log.Warn("ignoring malformed invalidation message", slog.Any("err", err))
					continue
				}
				onMessage(inv)
			}
		}
	}
}
