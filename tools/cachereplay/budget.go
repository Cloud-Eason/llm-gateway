package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

// budgetRun is one open-loop run of semantic lookups as the gateway makes them: each embedding call goes through
// cache.LimitEmbedder with the given cap and is abandoned at the budget.
type budgetRun struct {
	cap               int // 0: no cap
	rate              float64
	ok, timeout, busy int
	errors            int
	added             []time.Duration // time each lookup added to its request, sorted
	okLat             []time.Duration // latency of the lookups that finished, sorted
	batchedByService  int64
	requests          int
}

func budgetMode(c config, texts []string) error {
	tei := cache.NewTEI(c.tei, c.prefix)
	next := 0
	var runs []budgetRun
	for _, cp := range c.caps {
		for _, rate := range c.rates {
			r := measureBudget(c, tei, texts, &next, cp, rate)
			logf("cap %2d, %3.0f req/s: ok %d, timeout %d, busy %d, added p99 %s", cp, rate, r.ok, r.timeout, r.busy, ms(pctOf(r.added, 0.99)))
			runs = append(runs, r)
			time.Sleep(2 * time.Second) // let the service go idle between runs
		}
	}
	return writeBudgetReport(c, runs)
}

func measureBudget(c config, tei *cache.TEI, texts []string, next *int, cp int, rate float64) budgetRun {
	emb := cache.LimitEmbedder(tei, cp)
	r := budgetRun{cap: cp, rate: rate, requests: c.requests}
	before, _ := teiCounters(c.tei)
	var mu sync.Mutex
	var wg sync.WaitGroup
	rng := rand.New(rand.NewPCG(uint64(rate)*100+uint64(cp), 4))
	start := *next
	*next += c.requests
	at := time.Now()
	for i := 0; i < c.requests; i++ {
		at = at.Add(time.Duration(rng.ExpFloat64() / rate * float64(time.Second)))
		time.Sleep(time.Until(at))
		wg.Add(1)
		go func(text string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), c.budget)
			defer cancel()
			s := time.Now()
			_, err := emb.Embed(ctx, text)
			d := time.Since(s)
			mu.Lock()
			defer mu.Unlock()
			r.added = append(r.added, d)
			switch {
			case err == nil:
				r.ok++
				r.okLat = append(r.okLat, d)
			case errors.Is(err, cache.ErrEmbedBusy):
				r.busy++
			case errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil:
				r.timeout++
			default:
				r.errors++
			}
		}(texts[(start+i)%len(texts)])
	}
	wg.Wait()
	time.Sleep(500 * time.Millisecond)
	after, _ := teiCounters(c.tei)
	r.batchedByService = after.batched - before.batched
	slices.Sort(r.added)
	slices.Sort(r.okLat)
	return r
}

func pctOf(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	i := int(p*float64(len(ds))+0.999999) - 1
	return ds[max(0, min(i, len(ds)-1))]
}

func writeBudgetReport(c config, runs []budgetRun) error {
	var b strings.Builder
	b.WriteString("# Embedding in-flight cap against the lookup budget\n\n")
	fmt.Fprintf(&b, "- Generated: %s by `tools/cachereplay -mode budget`\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- Open loop (Poisson arrivals), %d lookups per run; each embedding call goes through `cache.LimitEmbedder` with the cap and is abandoned after the budget (%s), as in the gateway. Same host and service as the latency report.\n", c.requests, ms(c.budget))
	b.WriteString("- **Served**: embedded within the budget. **Timed out**: abandoned at the budget (the request waited the full budget for nothing). **Skipped (busy)**: over the cap, skipped at once. **Added P99**: time the lookup step added to its request, over all lookups.\n\n")
	b.WriteString("| Cap | Arrival rate | Served | Timed out | Skipped (busy) | Served P99 | Added P99 | Inputs embedded by the service |\n|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range runs {
		capS := "none"
		if r.cap > 0 {
			capS = fmt.Sprint(r.cap)
		}
		n := float64(r.requests)
		fmt.Fprintf(&b, "| %s | %.0f req/s | %.1f%% | %.1f%% | %.1f%% | %s | %s | %d |\n", capS, r.rate,
			100*float64(r.ok)/n, 100*float64(r.timeout)/n, 100*float64(r.busy)/n, ms(pctOf(r.okLat, 0.99)), ms(pctOf(r.added, 0.99)), r.batchedByService)
	}
	if err := os.MkdirAll(c.out, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(c.out, "embedding_cap.md"), []byte(b.String()), 0o644)
}
