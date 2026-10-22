//go:build integration

// Package testinfra starts PostgreSQL and Redis containers for integration tests (testcontainers).
//
// Each Go package runs as a separate test process and containers cannot be shared across packages, so each package starts one set in TestMain, shared by all its tests.
// Isolation: PG uses a separate schema per test (the code under test commits its own transactions, so rolling back an outer transaction cannot isolate it);
// Redis uses a random prefix per test, applied to every key and Pub/Sub channel name.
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
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

const (
	PostgresImage = "postgres:17-alpine"
	RedisImage    = "redis/redis-stack-server:7.4.0-v6"
)

// Env is the container environment shared by one package.
type Env struct {
	PGDSN     string
	RedisAddr string
	admin     *pgxpool.Pool
	stop      []func()
}

// Main is used in TestMain: start containers → run tests → destroy containers.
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

	// The redis module waits only 10s for the port (Postgres gets the 60s default). Under `go test -p 2 -race`, with every
	// package starting its own containers, Docker can take longer and the run failed once with "external check ... context
	// deadline exceeded" after Redis had logged it was ready. Same checks, with a limit inside Main's 3 minutes.
	rd, err := tcredis.Run(ctx, RedisImage, testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
		wait.ForListeningPort("6379/tcp").WithStartupTimeout(2*time.Minute), wait.ForLog("* Ready to accept connections")))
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

// NewStore creates a dedicated schema for the current test, runs all migrations in it, and returns a Store that sees only that schema.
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

// NewRedis returns a Redis client and a key prefix unique to the current test; all keys under the prefix are deleted when the test ends.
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
