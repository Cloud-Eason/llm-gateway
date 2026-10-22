package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// 已提交的 JSON 必须与生成器的输出一致：防止有人只改了 JSON（下次生成会被覆盖）或只改了生成器（忘了重新生成）。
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
