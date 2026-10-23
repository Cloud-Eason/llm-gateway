package main

import (
	"fmt"
	"math"
	"slices"
	"strconv"
)

// spread is the median and the range of one statistic over the repeats of a configuration (DESIGN.md §18.5: with 3
// runs this is a spread, not a confidence interval).
type spread struct {
	Med, Min, Max float64
	N             int
}

func spreadOf(vals []float64) spread {
	vals = slices.DeleteFunc(slices.Clone(vals), math.IsNaN)
	if len(vals) == 0 {
		return spread{Med: math.NaN(), Min: math.NaN(), Max: math.NaN()}
	}
	slices.Sort(vals)
	med := vals[len(vals)/2]
	if len(vals)%2 == 0 {
		med = (vals[len(vals)/2-1] + vals[len(vals)/2]) / 2
	}
	return spread{Med: med, Min: vals[0], Max: vals[len(vals)-1], N: len(vals)}
}

// f formats a spread as "median (min–max)" with the given decimals.
func (s spread) f(dec int) string {
	if math.IsNaN(s.Med) {
		return "–"
	}
	if s.N == 1 || s.Min == s.Max {
		return strconv.FormatFloat(s.Med, 'f', dec, 64)
	}
	return fmt.Sprintf("%.*f (%.*f–%.*f)", dec, s.Med, dec, s.Min, dec, s.Max)
}

func collect(runs []*run, f func(*run) float64) spread {
	vals := make([]float64, 0, len(runs))
	for _, r := range runs {
		vals = append(vals, f(r))
	}
	return spreadOf(vals)
}

// trend reads a statistic ("med", "p(99)", "count", ...) of a k6 summary metric; NaN when absent.
func (r *run) trend(metric, stat string) float64 {
	m, ok := r.Summary[metric]
	if !ok {
		return math.NaN()
	}
	v, ok := m[stat].(float64)
	if !ok {
		return math.NaN()
	}
	return v
}

func (r *run) count(metric string) float64 {
	v := r.trend(metric, "count")
	if math.IsNaN(v) {
		return 0
	}
	return v
}

const measured = "http_req_duration{phase:measure}"

func (r *run) latency(stat string) float64 { return r.trend(measured, stat) }
func (r *run) n() float64                  { return r.trend(measured, "count") }
func (r *run) dropped() float64            { return r.count("dropped_iterations{scenario:measure}") }
func (r *run) failedRate() float64         { return r.trend("http_req_failed{phase:measure}", "value") }

// ratio is the run's VM/host clock ratio (host seconds per VM second), 1 when it could not be measured.
func (r *run) ratio() float64 {
	if r.Manifest.Clock.Ratio == nil {
		return 1
	}
	return *r.Manifest.Clock.Ratio
}

// internalQuantile is the gateway's own processing time (gateway_processing_seconds, §18.3) at quantile q, in ms, for
// streaming or non-streaming requests, with the histogram bucket it falls in.
func (r *run) internalQuantile(q string, stream bool) (ms float64, lo, hi float64) {
	ms, lo, hi = math.NaN(), math.NaN(), math.NaN()
	if r.Prom == nil {
		return
	}
	want := strconv.FormatBool(stream)
	for _, s := range r.Prom.ProcessingQuantiles[q] {
		if s.Metric["stream"] == want {
			ms = s.v() * 1000
		}
	}
	type bucket struct{ le, cum float64 }
	var bs []bucket
	for _, s := range r.Prom.ProcessingBuckets {
		if s.Metric["stream"] != want {
			continue
		}
		le, err := strconv.ParseFloat(s.Metric["le"], 64)
		if err == nil {
			bs = append(bs, bucket{le, s.v()})
		}
	}
	slices.SortFunc(bs, func(a, b bucket) int { return cmpFloat(a.le, b.le) })
	if len(bs) == 0 || bs[len(bs)-1].cum == 0 {
		return
	}
	qf, _ := strconv.ParseFloat(q, 64)
	target, prev := qf*bs[len(bs)-1].cum, 0.0
	for _, b := range bs {
		if b.cum >= target {
			return ms, prev * 1000, b.le * 1000
		}
		prev = b.le
	}
	return
}

func (r *run) internalCount(stream bool) float64 {
	if r.Prom == nil {
		return math.NaN()
	}
	for _, s := range r.Prom.ProcessingCount {
		if s.Metric["stream"] == strconv.FormatBool(stream) {
			return s.v()
		}
	}
	return math.NaN()
}

func (r *run) stalls() float64 {
	if r.Prom == nil || len(r.Prom.MeteringStalls) == 0 {
		return 0
	}
	return r.Prom.MeteringStalls[0].v()
}

// window returns a time range of the run's manifest in unix seconds ("k6", "measured" or "grafana").
func (r *run) window(name string) (float64, float64) {
	w := r.Manifest.TimeRange[name]
	return float64(w.FromMs) / 1000, float64(w.ToMs) / 1000
}

// coreCPU sums, per docker stats reading inside the k6 window, the CPU of the containers pinned to cpuset, and returns
// the median and 90th percentile of those sums (percent of one core).
func (r *run) coreCPU(cpuset string) (med, p90 float64) {
	pinned := map[string]bool{}
	for name, c := range r.Manifest.Containers {
		if c.Cpuset == cpuset {
			pinned[name] = true
		}
	}
	a, b := r.window("k6")
	sums := map[float64]float64{}
	for _, s := range r.Stats {
		if pinned[s.Name] && s.T >= a && s.T <= b {
			sums[s.T] += s.CPU
		}
	}
	vals := make([]float64, 0, len(sums))
	for _, v := range sums {
		vals = append(vals, v)
	}
	if len(vals) == 0 {
		return math.NaN(), math.NaN()
	}
	slices.Sort(vals)
	return vals[len(vals)/2], vals[int(float64(len(vals))*0.9)]
}

// containerUse is a container's median CPU (percent of one core) and peak memory (bytes) inside the k6 window.
func (r *run) containerUse(name string) (cpu, mem float64) {
	a, b := r.window("k6")
	var cpus []float64
	for _, s := range r.Stats {
		if s.Name == name && s.T >= a && s.T <= b {
			cpus = append(cpus, s.CPU)
			mem = math.Max(mem, s.Mem)
		}
	}
	if len(cpus) == 0 {
		return math.NaN(), math.NaN()
	}
	slices.Sort(cpus)
	return cpus[len(cpus)/2], mem
}

// seriesAt returns the last value of a Prometheus series at or before t, NaN if there is none.
func seriesAt(s promSeries, t float64) float64 {
	v := math.NaN()
	for _, p := range s.points() {
		if p[0] > t {
			break
		}
		v = p[1]
	}
	return v
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
