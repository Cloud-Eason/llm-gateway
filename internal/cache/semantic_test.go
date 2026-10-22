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
