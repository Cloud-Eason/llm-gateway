package provider

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// streakTTL: how long the consecutive-429 count is kept after the last 429. Beyond it the key has been healthy for a while, so it starts again from base.
const streakTTL = 10 * time.Minute

// RedisCooldownStore stores key cooldowns in Redis, shared by multiple gateway instances.
//
//	{prefix}cool:{provider:id}     value is the cooldown deadline (unix ms), TTL = cooldown duration
//	{prefix}cool429:{provider:id}  consecutive 429 count
type RedisCooldownStore struct {
	rdb       redis.UniversalClient
	prefix    string
	opTimeout time.Duration
}

func NewRedisCooldownStore(rdb redis.UniversalClient, prefix string, opTimeout time.Duration) *RedisCooldownStore {
	return &RedisCooldownStore{rdb: rdb, prefix: prefix, opTimeout: opTimeout}
}

func (s *RedisCooldownStore) key(kind, provider, id string) string {
	return s.prefix + kind + ":{" + provider + ":" + id + "}"
}

func (s *RedisCooldownStore) ctx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.opTimeout)
}

func (s *RedisCooldownStore) Load(ctx context.Context, provider string, ids []string) (map[string]time.Time, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	out := map[string]time.Time{}
	// Pipelined individual GETs rather than one MGET: the keys have different hash tags and are not in the same slot under Cluster.
	cmds := make([]*redis.StringCmd, len(ids))
	_, err := s.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, id := range ids {
			cmds[i] = p.Get(ctx, s.key("cool", provider, id))
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	for i, c := range cmds {
		if ms, err := strconv.ParseInt(c.Val(), 10, 64); err == nil {
			out[ids[i]] = time.UnixMilli(ms)
		}
	}
	return out, nil
}

func (s *RedisCooldownStore) Set(ctx context.Context, provider, id string, until time.Time) error {
	ttl := time.Until(until)
	if ttl <= 0 {
		return nil
	}
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	return s.rdb.Set(ctx, s.key("cool", provider, id), until.UnixMilli(), ttl).Err()
}

func (s *RedisCooldownStore) IncrStreak(ctx context.Context, provider, id string) (int64, error) {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	k := s.key("cool429", provider, id)
	var incr *redis.IntCmd
	_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		incr = p.Incr(ctx, k)
		p.Expire(ctx, k, streakTTL)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return incr.Val(), nil
}

func (s *RedisCooldownStore) ResetStreak(ctx context.Context, provider, id string) error {
	ctx, cancel := s.ctx(ctx)
	defer cancel()
	return s.rdb.Del(ctx, s.key("cool429", provider, id)).Err()
}
