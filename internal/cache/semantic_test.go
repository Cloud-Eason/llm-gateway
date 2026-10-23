package cache_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

func TestTEIPrependsPrefix(t *testing.T) {
	var got struct {
		Inputs    []string `json:"inputs"`
		Normalize bool     `json:"normalize"`
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/embed" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		_, _ = io.WriteString(w, `[[0.6,0.8]]`)
	}))
	defer ts.Close()

	v, err := cache.NewTEI(ts.URL+"/", "query: ").Embed(context.Background(), "how far is the moon")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Inputs) != 1 || got.Inputs[0] != "query: how far is the moon" || !got.Normalize {
		t.Fatalf("request = %+v", got)
	}
	if len(v) != 2 || v[1] != 0.8 {
		t.Fatalf("vector = %v", v)
	}
}

func TestTEIModelIDAndEvaluationWarning(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"model_id":"BAAI/bge-small-en-v1.5","version":"1.8.3"}`)
	}))
	defer ts.Close()

	tei := cache.NewTEI(ts.URL+"/", "")
	id, err := tei.ModelID(context.Background())
	if err != nil || id != "BAAI/bge-small-en-v1.5" {
		t.Fatalf("ModelID = %q, %v", id, err)
	}
	if cache.EvaluationWarning(id, tei.Prefix()) == "" {
		t.Error("a model other than the evaluated one must produce a warning")
	}
	if cache.EvaluationWarning(cache.EvaluatedModel, "") == "" {
		t.Error("the evaluated model without its prefix must produce a warning")
	}
	if w := cache.EvaluationWarning(cache.EvaluatedModel, cache.EvaluatedPrefix); w != "" {
		t.Errorf("the evaluated model and prefix: unexpected warning %q", w)
	}
}

type blockingEmbedder struct{ entered, release chan struct{} }

func (b *blockingEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	b.entered <- struct{}{}
	<-b.release
	return []float32{1}, nil
}

func TestLimitEmbedderFailsFastOverTheCap(t *testing.T) {
	b := &blockingEmbedder{entered: make(chan struct{}, 2), release: make(chan struct{})}
	e := cache.LimitEmbedder(b, 2)
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { _, err := e.Embed(context.Background(), "q"); done <- err }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-b.entered:
		case <-time.After(time.Second):
			t.Fatal("calls under the cap did not reach the embedder")
		}
	}
	start := time.Now()
	if _, err := e.Embed(context.Background(), "q"); !errors.Is(err, cache.ErrEmbedBusy) {
		t.Fatalf("a call over the cap: %v, want ErrEmbedBusy", err)
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Errorf("a call over the cap took %s: it must fail at once", d)
	}
	close(b.release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	b.entered = make(chan struct{}, 1)
	if _, err := e.Embed(context.Background(), "q"); err != nil {
		t.Fatalf("after the calls returned, the slots must be free: %v", err)
	}
	if cache.LimitEmbedder(b, 0) != cache.Embedder(b) {
		t.Error("n <= 0 must not wrap the embedder")
	}
}
