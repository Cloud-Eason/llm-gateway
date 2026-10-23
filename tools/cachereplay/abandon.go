package main

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

// abandon checks whether the embedding service still computes requests whose client has given up, as the gateway does
// when a lookup exceeds its budget (DESIGN.md §16.11). n requests are sent at once and each is abandoned after timeout;
// the service's own counters then show how many inputs it embedded after every client had gone, and how long its queue
// took to drain.
func abandon(c config, texts []string, n int, timeout time.Duration) error {
	tei := cache.NewTEI(c.tei, c.prefix)
	before, err := teiCounters(c.tei)
	if err != nil {
		return err
	}
	var completed atomic.Int64
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(text string) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if _, err := tei.Embed(ctx, text); err == nil {
				completed.Add(1)
			}
		}(texts[i%len(texts)])
	}
	wg.Wait()
	gone := time.Since(t0)
	atGone, err := teiCounters(c.tei)
	if err != nil {
		return err
	}
	// Wait until the queue is empty and nothing has been batched for a second.
	last, stable := atGone, time.Now()
	for time.Since(stable) < time.Second {
		time.Sleep(100 * time.Millisecond)
		cur, err := teiCounters(c.tei)
		if err != nil {
			return err
		}
		if cur.batched != last.batched || cur.queue > 0 {
			last, stable = cur, time.Now()
		}
		if time.Since(t0) > 2*time.Minute {
			return fmt.Errorf("the embedding service did not go idle within 2 minutes")
		}
	}
	drained := stable.Sub(t0)
	var b strings.Builder
	fmt.Fprintf(&b, "# Abandoned embedding requests\n\n- Generated: %s by `tools/cachereplay -mode abandon`\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- Sent %d requests at once, each abandoned by its client after %s; %d completed in time; every client was gone after %s.\n",
		n, timeout, completed.Load(), gone.Round(time.Millisecond))
	fmt.Fprintf(&b, "- Inputs the service put into inference batches (`te_batch_next_size_sum`): %d by the time every client was gone, %d in total; its queue was empty and idle after %s.\n",
		atGone.batched-before.batched, last.batched-before.batched, drained.Round(100*time.Millisecond))
	fmt.Fprintf(&b, "- Embed requests the service counted as successful (`te_embed_success`): %d.\n", last.success-before.success)
	fmt.Print(b.String())
	if err := os.MkdirAll(c.out, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(c.out, "abandoned_requests.md"), []byte(b.String()), 0o644)
}

type counters struct {
	batched, success int64 // inputs put into inference batches; embed requests that succeeded
	queue            int64
}

// teiCounters reads the text-embeddings-inference Prometheus metrics.
func teiCounters(base string) (counters, error) {
	resp, err := http.Get(strings.TrimRight(base, "/") + "/metrics")
	if err != nil {
		return counters{}, err
	}
	defer resp.Body.Close()
	var c counters
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		name, val, ok := strings.Cut(sc.Text(), " ")
		if !ok || strings.HasPrefix(name, "#") {
			continue
		}
		v, err := strconv.ParseFloat(val, 64)
		if err != nil {
			continue
		}
		switch name {
		case "te_batch_next_size_sum":
			c.batched = int64(v)
		case "te_embed_success":
			c.success = int64(v)
		case "te_queue_size":
			c.queue = int64(v)
		}
	}
	return c, sc.Err()
}
