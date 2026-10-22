package router_test

import (
	"strings"
	"testing"

	"github.com/Cloud-Eason/llm-gateway/internal/router"
)

func exists(names ...string) func(string) bool {
	return func(n string) bool {
		for _, x := range names {
			if x == n {
				return true
			}
		}
		return false
	}
}

func TestResolve(t *testing.T) {
	r, err := router.New([]router.Route{
		{Alias: "chat-default", Targets: []router.Target{{Provider: "deepseek", Model: "deepseek-chat"}, {Provider: "openai", Model: "gpt-4o-mini"}}},
	}, exists("deepseek", "openai"))
	if err != nil {
		t.Fatal(err)
	}
	rt, ok := r.Resolve("chat-default")
	if !ok || len(rt.Targets) != 2 || rt.Targets[0].Provider != "deepseek" {
		t.Fatalf("unexpected route: %+v", rt)
	}
	if _, ok := r.Resolve("nope"); ok {
		t.Fatal("unknown alias must not resolve")
	}
}

func TestNewRejectsInvalidRoutes(t *testing.T) {
	_, err := router.New([]router.Route{
		{Alias: "a", Targets: []router.Target{{Provider: "missing", Model: "x"}}},
		{Alias: "a", Targets: []router.Target{{Provider: "p", Model: "x"}}},
		{Alias: "b"},
	}, exists("p"))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"unknown provider", "duplicate", "no targets"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q should mention %q", err, want)
		}
	}
}
