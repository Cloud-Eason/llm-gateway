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

// Invalidation is a cache invalidation message broadcast over Pub/Sub.
// When TenantID is set, all L1 entries belonging to that tenant are removed as well (covering keys created concurrently with a deactivation).
type Invalidation struct {
	Hashes   []string `json:"hashes,omitempty"`
	TenantID string   `json:"tenant_id,omitempty"`
}

// SharedCache is the cross-instance L2 cache plus the invalidation channel. Production uses RedisCache; unit tests inject a fake.
type SharedCache interface {
	// Get returns (snapshot, negative-cache flag, error); on a miss all three are zero values.
	Get(ctx context.Context, hash string) (*Principal, bool, error)
	// Set writes a snapshot; a nil p writes a negative cache entry.
	Set(ctx context.Context, hash string, p *Principal, ttl time.Duration) error
	Delete(ctx context.Context, hashes ...string) error
	Publish(ctx context.Context, inv Invalidation) error
	// Subscribe blocks until ctx is done. It calls onSubscribed after each successful (re)subscription and onMessage for each message.
	Subscribe(ctx context.Context, onSubscribed func(), onMessage func(Invalidation)) error
}

// negativeMarker is the negative cache value. Valid snapshots are JSON objects, so they never collide with it.
const negativeMarker = "-"

// RedisCache implements SharedCache on Redis. All keys and channel names carry the prefix.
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

// Channel is the Pub/Sub channel for invalidation messages. It must be prefixed: Pub/Sub broadcasts across the whole Redis instance and is not isolated per DB.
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

// Delete issues pipelined individual DELs rather than one multi-key DEL, so it does not fail on cross-slot keys after moving to Redis Cluster.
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

// Subscribe uses ChannelWithSubscriptions: after a disconnect go-redis automatically resubscribes and delivers a
// *redis.Subscription message; that is the "reconnected" signal, on which the caller flushes L1 to make up for invalidations lost while disconnected.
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
