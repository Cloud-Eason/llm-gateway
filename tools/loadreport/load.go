package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// run is one measured run: the files loadtest/run.sh (and the scenario runners) left in its directory.
type run struct {
	Dir, Scenario, Label string
	Index                int
	Manifest             manifest
	Summary              map[string]map[string]any // k6 --summary-export "metrics"
	Prom                 *promExtract
	Metering             *meteringCheck
	Knee                 *kneeResult
	Phases               *phases
	Fault                *faultTimes
	Alerts               []promSeries
	Ledger               *ledger
	PerInstance          []promSample
	GC                   *gcCheck
	Stats                []statSample
}

type manifest struct {
	Scenario   string                    `json:"scenario"`
	Label      string                    `json:"label"`
	Run        int                       `json:"run"`
	Target     string                    `json:"target"`
	Mode       string                    `json:"mode"`
	Rate       float64                   `json:"rate"`
	WarmupS    int                       `json:"warmup_s"`
	DurationS  int                       `json:"duration_s"`
	KeyLimits  struct{ RPM, TPM string } `json:"key_limits"`
	ExtraK6Env string                    `json:"extra_k6_env"`
	Git        struct {
		Commit string `json:"commit"`
		Dirty  bool   `json:"dirty"`
	} `json:"git"`
	Versions map[string]string `json:"versions"`
	Host     struct {
		CPU        string `json:"cpu"`
		Nproc      int    `json:"nproc"`
		DockerCPUs string `json:"docker_cpus"`
		DockerMemB string `json:"docker_memory_bytes"`
	} `json:"host"`
	Mock       map[string]any `json:"mock"`
	Containers map[string]struct {
		Image        string   `json:"image"`
		Cpuset       string   `json:"cpuset"`
		Memory       int64    `json:"memory_limit_bytes"`
		EnvOverrides []string `json:"env_overrides"`
	} `json:"containers"`
	Clock struct {
		Source string   `json:"clocksource"`
		Ratio  *float64 `json:"vm_to_host_ratio"`
		Valid  bool     `json:"valid"`
	} `json:"clock"`
	TimeRange map[string]struct {
		FromMs int64 `json:"from_ms"`
		ToMs   int64 `json:"to_ms"`
	} `json:"time_range"`
}

type promSample struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

func (s promSample) v() float64 { f, _ := strconv.ParseFloat(s.Value[1].(string), 64); return f }

type promSeries struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

// points returns the series as (unix seconds, value) pairs.
func (s promSeries) points() [][2]float64 {
	out := make([][2]float64, 0, len(s.Values))
	for _, p := range s.Values {
		v, _ := strconv.ParseFloat(p[1].(string), 64)
		out = append(out, [2]float64{p[0].(float64), v})
	}
	return out
}

type promExtract struct {
	Window struct {
		Start, End, Seconds float64
	} `json:"window"`
	ProcessingBuckets   []promSample            `json:"processing_buckets"`
	ProcessingCount     []promSample            `json:"processing_count"`
	ProcessingQuantiles map[string][]promSample `json:"processing_quantiles"`
	MeteringStalls      []promSample            `json:"metering_stalls"`
	UpstreamAttempts    []promSample            `json:"upstream_attempts"`
	Fallbacks           []promSample            `json:"fallbacks"`
	CacheLookups        []promSample            `json:"cache_lookups"`
	Series              map[string][]promSeries `json:"series"`
}

type meteringCheck struct {
	K6Requests       int64 `json:"k6_requests"`
	K6429            int64 `json:"k6_429"`
	Expected         int64 `json:"expected"`
	UsageDaily       int64 `json:"usage_daily"`
	Exact            bool  `json:"exact"`
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
}

type kneeResult struct {
	Rule          string   `json:"rule"`
	KneeRate      *float64 `json:"knee_rate"`
	FirstDropping *float64 `json:"first_dropping_rate"`
	Stages        []struct {
		Rate    float64  `json:"rate"`
		N       int      `json:"n"`
		P50     *float64 `json:"p50_ms"`
		P99     *float64 `json:"p99_ms"`
		Dropped int      `json:"dropped"`
		Failed  int      `json:"failed"`
	} `json:"stages"`
}

type phaseStats struct {
	N      int            `json:"n"`
	Status map[string]int `json:"status"`
	P50    *float64       `json:"p50_ms"`
	P95    *float64       `json:"p95_ms"`
	P99    *float64       `json:"p99_ms"`
	Max    *float64       `json:"max_ms"`
}

type phases struct {
	Phases map[string]phaseStats `json:"phases"`
}

// gcCheck is the heap after a forced collection before the run and after its recovery window (loadtest/streams.sh).
type gcCheck struct {
	Before struct {
		HeapInuse float64 `json:"heap_inuse_bytes"`
	} `json:"before"`
	After struct {
		HeapInuse float64 `json:"heap_inuse_bytes"`
	} `json:"after"`
}

type faultTimes struct {
	Kind    string  `json:"kind"`
	Applied float64 `json:"applied"`
	Removed float64 `json:"removed"`
}

type ledger struct {
	Before []struct{ Data []ledgerRow } `json:"before"`
	After  []struct{ Data []ledgerRow } `json:"after"`
}

type ledgerRow struct {
	Provider string `json:"provider"`
	KeyID    string `json:"upstream_key_id"`
	Outcome  string `json:"outcome"`
	Attempts int64  `json:"attempts"`
}

// statSample is one `docker stats` reading: unix seconds, container, CPU percent of one core, memory in bytes.
type statSample struct {
	T    float64
	Name string
	CPU  float64
	Mem  float64
}

// calibrationRow is one line of loadtest/results/calibration/summary.jsonl (loadtest/calibrate.sh).
type calibrationRow struct {
	Group   string  `json:"group"`
	Rate    float64 `json:"rate"`
	N       int     `json:"n"`
	P50     float64 `json:"p50_ms"`
	P99     float64 `json:"p99_ms"`
	P999    float64 `json:"p999_ms"`
	Bound   float64 `json:"bound_ms"`
	Dropped int     `json:"dropped"`
	Failed  float64 `json:"failed_rate"`
	Ratio   float64 `json:"vm_to_host_ratio"`
	Pass    bool    `json:"pass"`
	Dir     string  `json:"dir"`
}

// loadRuns reads every run directory under root/<scenario>/<label>/run-*, leaving out superseded and wiring results
// (directories starting with "_") and voided runs (*-invalid).
func loadRuns(root string) ([]*run, error) {
	var runs []*run
	scenarios, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, sc := range scenarios {
		if !sc.IsDir() || strings.HasPrefix(sc.Name(), "_") {
			continue
		}
		labels, _ := os.ReadDir(filepath.Join(root, sc.Name()))
		for _, lb := range labels {
			if !lb.IsDir() {
				continue
			}
			dirs, _ := os.ReadDir(filepath.Join(root, sc.Name(), lb.Name()))
			for _, d := range dirs {
				if !d.IsDir() || !strings.HasPrefix(d.Name(), "run-") || strings.HasSuffix(d.Name(), "-invalid") {
					continue
				}
				r, err := loadRun(filepath.Join(root, sc.Name(), lb.Name(), d.Name()))
				if err != nil {
					return nil, err
				}
				if r.Index > 0 { // run 0 is a wiring check
					runs = append(runs, r)
				}
			}
		}
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].Dir < runs[j].Dir })
	return runs, nil
}

func loadRun(dir string) (*run, error) {
	r := &run{Dir: dir}
	if err := readJSON(filepath.Join(dir, "manifest.json"), &r.Manifest); err != nil {
		return nil, err
	}
	r.Scenario, r.Label, r.Index = r.Manifest.Scenario, r.Manifest.Label, r.Manifest.Run
	var sum struct {
		Metrics map[string]map[string]any `json:"metrics"`
	}
	if err := readJSON(filepath.Join(dir, "k6-summary.json"), &sum); err != nil {
		return nil, err
	}
	r.Summary = sum.Metrics
	optional := []struct {
		name string
		dst  any
	}{
		{"metering.json", &r.Metering}, {"knee.json", &r.Knee}, {"phases.json", &r.Phases}, {"fault.json", &r.Fault},
		{"alerts.json", &r.Alerts}, {"upstream_usage.json", &r.Ledger}, {"per_instance.json", &r.PerInstance}, {"gc.json", &r.GC},
	}
	for _, o := range optional {
		if err := readJSON(filepath.Join(dir, o.name), o.dst); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	var p promExtract
	if err := readJSON(filepath.Join(dir, "prometheus.json"), &p); err == nil {
		r.Prom = &p
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	stats, err := readStats(filepath.Join(dir, "stats.csv"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	r.Stats = stats
	return r, nil
}

func readJSON(path string, dst any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, dst); err != nil {
		return errors.New(path + ": " + err.Error())
	}
	return nil
}

func readStats(path string) ([]statSample, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	cr := csv.NewReader(f)
	cr.FieldsPerRecord = -1
	var out []statSample
	for {
		rec, err := cr.Read()
		if err != nil {
			break
		}
		if len(rec) < 4 {
			continue
		}
		t, err1 := strconv.ParseFloat(rec[0], 64)
		cpu, err2 := strconv.ParseFloat(strings.TrimSuffix(rec[2], "%"), 64)
		if err1 != nil || err2 != nil {
			continue
		}
		name := rec[1]
		if strings.Contains(name, "k6-run") { // `docker compose run` names each k6 container differently
			name = "llm-gateway-k6"
		}
		out = append(out, statSample{T: t, Name: name, CPU: cpu, Mem: parseBytes(strings.TrimSpace(strings.Split(rec[3], "/")[0]))})
	}
	return out, nil
}

// parseBytes reads docker stats sizes such as "35.9MiB" or "1.2GiB".
func parseBytes(s string) float64 {
	for _, u := range []struct {
		suffix string
		mult   float64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"kB", 1e3}, {"MB", 1e6}, {"GB", 1e9}, {"B", 1}} {
		if strings.HasSuffix(s, u.suffix) {
			v, _ := strconv.ParseFloat(strings.TrimSuffix(s, u.suffix), 64)
			return v * u.mult
		}
	}
	return 0
}

func loadCalibration(path string) ([]calibrationRow, error) {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var rows []calibrationRow
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var c calibrationRow
		if err := json.Unmarshal(sc.Bytes(), &c); err != nil {
			return nil, err
		}
		rows = append(rows, c)
	}
	return rows, sc.Err()
}
