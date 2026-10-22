package cache_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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
