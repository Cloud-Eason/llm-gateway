package provider

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// streakTTL：连续 429 计数在最后一次 429 之后保留多久。超过它说明 key 已经恢复了一段时间，重新从 base 开始。
const streakTTL = 10 * time.Minute

// RedisCooldownStore 把 key 冷却存到 Redis，多个网关实例共享。
//
//	{prefix}cool:{provider:id}     值为冷却截止时间（unix 毫秒），TTL = 冷却时长
//	{prefix}cool429:{provider:id}  连续 429 计数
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
	// 逐个 GET 走 pipeline 而不是一条 MGET：key 的 hash tag 各不相同，Cluster 下不在同一个 slot。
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
