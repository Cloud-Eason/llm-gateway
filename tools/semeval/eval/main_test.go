package main

import (
	"math"
	"testing"
)

func TestWilson(t *testing.T) {
	// Values from DESIGN.md §16.10: n = 1000, 5 observed -> upper bound about 1.2%; 0 observed -> about 0.4%.
	if _, hi := wilson(5, 1000); math.Abs(hi-0.0117) > 0.0005 {
		t.Errorf("wilson(5, 1000) upper = %.4f", hi)
	}
	if lo, hi := wilson(0, 1000); lo > 1e-9 || math.Abs(hi-0.0038) > 0.0005 {
		t.Errorf("wilson(0, 1000) = %.4f, %.4f", lo, hi)
	}
}

func TestPickPairwise(t *testing.T) {
	var tune []scored
	for i := 0; i < 100; i++ {
		tune = append(tune, scored{Pair: Pair{Label: 1}, Sim: 0.90 + float64(i)/1000}) // 0.900 .. 0.999
		tune = append(tune, scored{Pair: Pair{Label: 0}, Sim: 0.80 + float64(i)/1000}) // 0.800 .. 0.899
	}
	th, ok := pickPairwise(tune)
	// The highest hit rate with at most 1 false hit in 100: any threshold in (0.898, 0.900] keeps every paraphrase.
	if !ok || th < 0.8975 || th > 0.9 {
		t.Fatalf("threshold = %v, %v", th, ok)
	}
}

func TestRatesAt(t *testing.T) {
	qs := []query{
		{Positive: true, Anchor: 0, Top: 0, Sim: 0.95},  // correct hit
		{Positive: true, Anchor: 1, Top: 2, Sim: 0.95},  // wrong hit
		{Positive: true, Anchor: 1, Top: 1, Sim: 0.80},  // miss
		{Positive: false, Anchor: 0, Top: 0, Sim: 0.93}, // false hit
		{Positive: false, Anchor: 0, Top: 3, Sim: 0.70}, // correct miss
	}
	r := ratesAt(qs, 0.9)
	if r.Correct.K != 1 || r.Wrong.K != 1 || r.False.K != 1 || r.Bad.K != 2 || r.Bad.N != 5 || r.Correct.N != 3 || r.False.N != 2 {
		t.Fatalf("rates = %+v", r)
	}
}
