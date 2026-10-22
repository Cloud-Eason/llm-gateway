//go:build integration

// Package testinfra 为集成测试启动 PostgreSQL 和 Redis 容器（testcontainers）。
//
// Go 的每个包是独立的测试进程，容器无法跨包共享，因此每个包在 TestMain 里启动一套、包内所有测试共用。
// 隔离：PG 每个测试一个独立 schema（被测代码自己会提交事务，不能用外层事务回滚隔离）；
// Redis 每个测试一个随机前缀，所有 key 和 Pub/Sub 频道名都带这个前缀。
package testinfra

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

const (
	PostgresImage = "postgres:17-alpine"
	RedisImage    = "redis/redis-stack-server:7.4.0-v6"
)

// Env 是一个包共用的容器环境。
type Env struct {
	PGDSN     string
	RedisAddr string
	admin     *pgxpool.Pool
	stop      []func()
}

// Main 在 TestMain 中使用：启动容器 → 运行测试 → 销毁容器。
//
//	var env *testinfra.Env
//	func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }
func Main(m *testing.M, env **Env) int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	e, err := start(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "testinfra: start containers:", err)
		if e != nil {
			e.close()
		}
		return 1
	}
	*env = e
	defer e.close()
	return m.Run()
}

func start(ctx context.Context) (*Env, error) {
	e := &Env{}
	pg, err := tcpostgres.Run(ctx, PostgresImage,
		tcpostgres.WithDatabase("gateway"), tcpostgres.WithUsername("gateway"), tcpostgres.WithPassword("gateway"),
		tcpostgres.BasicWaitStrategies())
	if pg != nil {
		e.stop = append(e.stop, func() { _ = testcontainers.TerminateContainer(pg) })
	}
	if err != nil {
		return e, err
	}
	if e.PGDSN, err = pg.ConnectionString(ctx, "sslmode=disable"); err != nil {
		return e, err
	}
	if e.admin, err = pgxpool.New(ctx, e.PGDSN); err != nil {
		return e, err
	}

	rd, err := tcredis.Run(ctx, RedisImage)
	if rd != nil {
		e.stop = append(e.stop, func() { _ = testcontainers.TerminateContainer(rd) })
	}
	if err != nil {
		return e, err
	}
	if e.RedisAddr, err = rd.Endpoint(ctx, ""); err != nil {
		return e, err
	}
	return e, nil
}

func (e *Env) close() {
	if e.admin != nil {
		e.admin.Close()
	}
	for i := len(e.stop) - 1; i >= 0; i-- {
		e.stop[i]()
	}
}

func randomSuffix() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// NewStore 为当前测试创建独立 schema，在其中执行全部迁移，返回只看得到这个 schema 的 Store。
func (e *Env) NewStore(t testing.TB) *store.Store {
	t.Helper()
	ctx := context.Background()
	schema := "t_" + randomSuffix()
	if _, err := e.admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(e.PGDSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 10
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = e.admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	})
	if err := store.Migrate(ctx, pool, "up", io.Discard); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return store.New(pool)
}

// NewRedis 返回 Redis 客户端和当前测试独有的 key 前缀；测试结束时删除该前缀下的所有 key。
func (e *Env) NewRedis(t testing.TB) (*redis.Client, string) {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: e.RedisAddr, ContextTimeoutEnabled: true})
	prefix := "test:" + randomSuffix() + ":"
	t.Cleanup(func() {
		ctx := context.Background()
		iter := rdb.Scan(ctx, 0, prefix+"*", 100).Iterator()
		for iter.Next(ctx) {
			rdb.Del(ctx, iter.Val())
		}
		_ = rdb.Close()
	})
	return rdb, prefix
}
