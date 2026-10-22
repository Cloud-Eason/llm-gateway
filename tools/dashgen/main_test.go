package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// The committed JSON must equal the generator output: guards against someone editing only the JSON (overwritten on the next generation) or only the generator (forgetting to regenerate).
func TestCommittedDashboardIsUpToDate(t *testing.T) {
	want, err := render()
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("../../" + defaultOut)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("deploy/grafana/dashboards/llm-gateway.json is out of date: run make dashboards")
	}
}

func TestExpressionsAreConcrete(t *testing.T) {
	exprs := allExprs()
	if len(exprs) < 20 {
		t.Fatalf("only %d expressions", len(exprs))
	}
	for _, e := range exprs {
		if strings.Contains(e.Expr, "$") {
			t.Errorf("%s: unsubstituted variable in %q", e.Panel, e.Expr)
		}
	}
}
