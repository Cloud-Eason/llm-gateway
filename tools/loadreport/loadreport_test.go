package main

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestSpread(t *testing.T) {
	s := spreadOf([]float64{3, 1, 2})
	if s.Med != 2 || s.Min != 1 || s.Max != 3 || s.N != 3 {
		t.Fatalf("spread = %+v", s)
	}
	if got := s.f(1); got != "2.0 (1.0–3.0)" {
		t.Fatalf("format = %q", got)
	}
	if s := spreadOf([]float64{math.NaN(), 4}); s.Med != 4 || s.N != 1 || s.f(0) != "4" {
		t.Fatalf("NaN not skipped: %+v", s)
	}
	if s := spreadOf(nil); s.f(2) != "–" {
		t.Fatalf("empty spread = %q", s.f(2))
	}
}

func TestParseBytes(t *testing.T) {
	for in, want := range map[string]float64{"35.9MiB": 35.9 * (1 << 20), "1GiB": 1 << 30, "512KiB": 512 << 10, "0B": 0} {
		if got := parseBytes(in); math.Abs(got-want) > 1 {
			t.Errorf("parseBytes(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestInternalQuantileBucket(t *testing.T) {
	sample := func(le, v string) promSample {
		return promSample{Metric: map[string]string{"le": le, "stream": "false"}, Value: [2]any{0.0, v}}
	}
	r := &run{Prom: &promExtract{
		ProcessingBuckets:   []promSample{sample("0.001", "40"), sample("0.0015", "90"), sample("0.005", "99"), sample("+Inf", "100")},
		ProcessingQuantiles: map[string][]promSample{"0.5": {{Metric: map[string]string{"stream": "false"}, Value: [2]any{0.0, "0.0012"}}}},
	}}
	ms, lo, hi := r.internalQuantile("0.5", false)
	if math.Abs(ms-1.2) > 1e-9 || lo != 1 || hi != 1.5 {
		t.Fatalf("P50 = %v in (%v, %v], want 1.2 in (1, 1.5]", ms, lo, hi)
	}
}

// The committed report must be what the generator makes of the committed results.
func TestReportUpToDate(t *testing.T) {
	root := filepath.Join("..", "..")
	runs, err := loadRuns(filepath.Join(root, "loadtest", "results"))
	if err != nil {
		t.Fatal(err)
	}
	cal, err := loadCalibration(filepath.Join(root, "loadtest", "results", "calibration", "summary.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	got := render(runs, cal, filepath.Join(root, "loadtest", "results"))
	want, err := os.ReadFile(filepath.Join(root, "docs", "loadtest-report.md"))
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Fatal("docs/loadtest-report.md is stale: run go run ./tools/loadreport")
	}
}
