//go:build integration

package cache_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var env *testinfra.Env

func TestMain(m *testing.M) { os.Exit(testinfra.Main(m, &env)) }

// When the cache instance is full only cache entries are evicted; evicted semantic documents also disappear from the vector index, keeping the index consistent with the keys that actually exist.
func TestEvictionKeepsIndexConsistent(t *testing.T) {
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: env.RedisAddr, Protocol: 2})
	defer rdb.Close()
	prefix := fmt.Sprintf("evict%d:", time.Now().UnixNano())
	if err := rdb.ConfigSet(ctx, "maxmemory-policy", "allkeys-lru").Err(); err != nil {
		t.Fatal(err)
	}
	used, _ := rdb.Info(ctx, "memory").Result()
	var usedBytes int64
	for _, line := range strings.Split(used, "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "used_memory:"); ok {
			fmt.Sscan(v, &usedBytes)
		}
	}
	// set the limit to current usage + 2MB and write ~6MB of entries, which must trigger eviction.
	if err := rdb.ConfigSet(ctx, "maxmemory", fmt.Sprint(usedBytes+2<<20)).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rdb.ConfigSet(context.Background(), "maxmemory", "0").Err()
		_ = rdb.ConfigSet(context.Background(), "maxmemory-policy", "noeviction").Err()
	})

	store := cache.NewStore(rdb, prefix, time.Second)
	ix := cache.NewIndex(rdb, prefix, 4, time.Second)
	payload := []byte(`{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("x", 4000) + `"},"finish_reason":"stop"}]}`)
	const n = 1500
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%04d", i)
		if err := store.Set(ctx, key, &cache.Entry{Response: payload, Version: "v"}, time.Hour); err != nil {
			t.Fatalf("write %d: %v (allkeys-lru must evict instead of rejecting writes)", i, err)
		}
		if err := ix.Add(ctx, []float32{1, float32(i), 0, 0}, cache.Filter{Tenant: "t", Alias: "a", Ctx: "c", Version: "v"}, key, time.Hour); err != nil {
			t.Fatalf("index %d: %v", i, err)
		}
	}
	entries, _ := rdb.Keys(ctx, prefix+"cache:*").Result()
	docs, _ := rdb.Keys(ctx, prefix+"sc:*").Result()
	if len(entries) >= n || len(docs) >= n {
		t.Fatalf("nothing was evicted: %d entries, %d docs", len(entries), len(docs))
	}
	info, err := rdb.Do(ctx, "FT.INFO", prefix+"semcache").Slice()
	if err != nil {
		t.Fatal(err)
	}
	var numDocs int64
	for i := 0; i+1 < len(info); i += 2 {
		if info[i] == "num_docs" {
			fmt.Sscan(fmt.Sprint(info[i+1]), &numDocs)
		}
	}
	t.Logf("wrote %d, kept %d entries and %d semantic docs, index num_docs=%d", n, len(entries), len(docs), numDocs)
	if numDocs != int64(len(docs)) {
		t.Fatalf("index has %d docs but %d semantic keys exist: evicted keys must leave the index", numDocs, len(docs))
	}
	// A nearest-neighbour query only returns documents that still exist; if the entry it points to has been evicted, Store.Get returns a miss.
	key, _, found, err := ix.Search(ctx, []float32{1, 0, 0, 0}, cache.Filter{Tenant: "t", Alias: "a", Ctx: "c", Version: "v"})
	if err != nil || !found {
		t.Fatalf("search: %v %v", found, err)
	}
	if exists, _ := rdb.Exists(ctx, prefix+"sc:"+key).Result(); exists != 1 {
		t.Fatalf("search returned an evicted document %s", key)
	}
}
