// Command fetch downloads the public paraphrase datasets used by the semantic cache evaluation
// (DESIGN.md §16.10) from the Hugging Face datasets-server and writes them as JSONL.
//
// The downloaded data is NOT committed: QQP is distributed under Quora's Terms of Service
// (non-commercial use) without explicit permission to redistribute, so every dataset is fetched
// at evaluation time instead. Only this script and the resulting manifest (row counts, checksums)
// are versioned, which makes the evaluation reproducible.
//
//	go run ./tools/semeval/fetch -out tools/semeval/data/public
//	go run ./tools/semeval/fetch -out tools/semeval/data/public -sample 20   # only write a label sanity-check sample
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Pair is one labeled sentence pair. Label is 1 when the two texts are paraphrases (same meaning).
type Pair struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Lang   string `json:"lang"`
	Split  string `json:"split"` // tune | test
	A      string `json:"a"`
	B      string `json:"b"`
	Label  int    `json:"label"`
}

// slice describes which rows to fetch from one dataset split.
type slice struct {
	name, dataset, config, hfSplit, split, lang string
	offset, rows                                int
	a, b, label                                 string // column names
}

// The evaluation uses held-out splits only (validation / test), never training data, except QQP train
// questions used as retrieval filler (index padding, not labeled pairs).
var slices = []slice{
	// QQP: human-labeled Quora question pairs. Validation has 40,430 rows; the first 12,000 are split
	// half tune / half test. Its negatives are topically related questions, not adversarial.
	{"qqp_tune", "nyu-mll/glue", "qqp", "validation", "tune", "en", 0, 6000, "question1", "question2", "label"},
	{"qqp_test", "nyu-mll/glue", "qqp", "validation", "test", "en", 6000, 6000, "question1", "question2", "label"},
	// PAWS (Wikipedia, human-labeled): adversarial pairs with high lexical overlap, created by
	// word swapping and back-translation — the hardest negatives for a semantic cache.
	{"paws_tune", "google-research-datasets/paws", "labeled_final", "validation", "tune", "en", 0, 8000, "sentence1", "sentence2", "label"},
	{"paws_test", "google-research-datasets/paws", "labeled_final", "test", "test", "en", 0, 8000, "sentence1", "sentence2", "label"},
	// PAWS-X Chinese (human-translated PAWS evaluation pairs): the Chinese secondary evaluation.
	{"pawsx_zh_tune", "google-research-datasets/paws-x", "zh", "validation", "tune", "zh", 0, 2000, "sentence1", "sentence2", "label"},
	{"pawsx_zh_test", "google-research-datasets/paws-x", "zh", "test", "test", "zh", 0, 2000, "sentence1", "sentence2", "label"},
}

// filler: distinct QQP training questions used to grow the retrieval index to 1k / 5k / 20k entries.
var filler = slice{name: "qqp_filler", dataset: "nyu-mll/glue", config: "qqp", hfSplit: "train", lang: "en", offset: 0, rows: 15000,
	a: "question1", b: "question2"}

const rowsAPI = "https://datasets-server.huggingface.co/rows"

func main() {
	out := flag.String("out", "tools/semeval/data/public", "output directory (git-ignored)")
	sample := flag.Int("sample", 0, "only write review_sample.md with this many pairs per source and label from the fetched test splits")
	flag.Parse()
	if *sample > 0 {
		if err := writeSample(*out, *sample); err != nil {
			fail(err)
		}
		return
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fail(err)
	}
	manifest := map[string]map[string]any{}
	seen := map[string]bool{} // texts used in labeled pairs: excluded from the filler
	for _, s := range slices {
		rows, err := fetch(s)
		if err != nil {
			fail(fmt.Errorf("%s: %w", s.name, err))
		}
		var pairs []Pair
		for i, r := range rows {
			a, b := str(r[s.a]), str(r[s.b])
			label, ok := r[s.label].(float64)
			if a == "" || b == "" || !ok || (label != 0 && label != 1) {
				continue // QQP test rows have label -1; skip anything unlabeled or malformed
			}
			seen[a], seen[b] = true, true
			pairs = append(pairs, Pair{ID: fmt.Sprintf("%s-%d", s.name, s.offset+i), Source: strings.SplitN(s.name, "_", 2)[0],
				Lang: s.lang, Split: s.split, A: a, B: b, Label: int(label)})
		}
		sum, err := writeJSONL(filepath.Join(*out, s.name+".jsonl"), pairs)
		if err != nil {
			fail(err)
		}
		pos := 0
		for _, p := range pairs {
			pos += p.Label
		}
		manifest[s.name] = map[string]any{"dataset": s.dataset, "config": s.config, "hf_split": s.hfSplit,
			"offset": s.offset, "pairs": len(pairs), "positives": pos, "negatives": len(pairs) - pos, "sha256": sum}
		fmt.Fprintf(os.Stderr, "%s: %d pairs (%d positive)\n", s.name, len(pairs), pos)
	}

	rows, err := fetch(filler)
	if err != nil {
		fail(err)
	}
	var questions []string
	for _, r := range rows {
		for _, col := range []string{filler.a, filler.b} {
			if q := str(r[col]); q != "" && !seen[q] {
				seen[q] = true
				questions = append(questions, q)
			}
		}
	}
	data := []byte(strings.Join(questions, "\n") + "\n")
	if err := os.WriteFile(filepath.Join(*out, "qqp_filler.txt"), data, 0o644); err != nil {
		fail(err)
	}
	h := sha256.Sum256(data)
	manifest["qqp_filler"] = map[string]any{"dataset": filler.dataset, "config": filler.config, "hf_split": filler.hfSplit,
		"rows": filler.rows, "questions": len(questions), "sha256": hex.EncodeToString(h[:])}
	fmt.Fprintf(os.Stderr, "qqp_filler: %d distinct questions\n", len(questions))

	keys := make([]string, 0, len(manifest))
	for k := range manifest {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ordered := make([]any, 0, len(keys))
	for _, k := range keys {
		manifest[k]["name"] = k
		ordered = append(ordered, manifest[k])
	}
	b, _ := json.MarshalIndent(map[string]any{"fetched_at": time.Now().UTC().Format(time.RFC3339), "slices": ordered}, "", "  ")
	// The manifest is committed (one level up from the git-ignored data directory).
	if err := os.WriteFile(filepath.Join(filepath.Dir(*out), "public_manifest.json"), append(b, '\n'), 0o644); err != nil {
		fail(err)
	}
}

func str(v any) string {
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

// fetch pages through the datasets-server rows API (at most 100 rows per request) with a few workers.
func fetch(s slice) ([]map[string]any, error) {
	const page = 100
	n := (s.rows + page - 1) / page
	results := make([][]map[string]any, n)
	errs := make(chan error, n)
	sem := make(chan struct{}, 2) // the datasets-server rate-limits aggressive clients (HTTP 429)
	var wg sync.WaitGroup
	client := &http.Client{Timeout: time.Minute}
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			q := url.Values{"dataset": {s.dataset}, "config": {s.config}, "split": {s.hfSplit},
				"offset": {fmt.Sprint(s.offset + i*page)}, "length": {fmt.Sprint(min(page, s.rows-i*page))}}
			var lastErr error
			for attempt := 0; attempt < 8; attempt++ {
				resp, err := client.Get(rowsAPI + "?" + q.Encode())
				if err != nil {
					lastErr = err
				} else {
					body, _ := io.ReadAll(resp.Body)
					resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						var parsed struct {
							Rows []struct {
								Row map[string]any `json:"row"`
							} `json:"rows"`
						}
						if err := json.Unmarshal(body, &parsed); err != nil {
							lastErr = err
						} else {
							for _, r := range parsed.Rows {
								results[i] = append(results[i], r.Row)
							}
							return
						}
					} else {
						lastErr = fmt.Errorf("status %d", resp.StatusCode)
					}
				}
				time.Sleep(min(time.Duration(1<<attempt)*time.Second, 30*time.Second)) // exponential backoff
			}
			errs <- lastErr
		}(i)
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		return nil, err
	}
	var all []map[string]any
	for _, r := range results {
		all = append(all, r...)
	}
	return all, nil
}

func writeJSONL(path string, pairs []Pair) (string, error) {
	var b strings.Builder
	for _, p := range pairs {
		line, err := json.Marshal(p)
		if err != nil {
			return "", err
		}
		b.Write(line)
		b.WriteByte('\n')
	}
	h := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(h[:]), os.WriteFile(path, []byte(b.String()), 0o644)
}

// writeSample writes a small random sample of each public test split, per label, so a reviewer can
// sanity-check label quality. It stays in the git-ignored directory with the data it quotes.
func writeSample(dir string, n int) error {
	r := rand.New(rand.NewPCG(20261022, 7))
	var b strings.Builder
	fmt.Fprintf(&b, "# Public datasets: label sanity-check sample (%d pairs per source and label, fixed seed)\n\n", n)
	b.WriteString("These labels come from human annotators; this sample only checks that they were loaded correctly and look plausible.\n" +
		"Fill in the Verdict column: ok (label correct) / wrong (label wrong) / unsure.\n\n")
	for _, name := range []string{"qqp_test", "paws_test", "pawsx_zh_test"} {
		f, err := os.Open(filepath.Join(dir, name+".jsonl"))
		if err != nil {
			return err
		}
		byLabel := map[int][]Pair{}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var p Pair
			if err := json.Unmarshal(sc.Bytes(), &p); err != nil {
				f.Close()
				return err
			}
			byLabel[p.Label] = append(byLabel[p.Label], p)
		}
		f.Close()
		if err := sc.Err(); err != nil {
			return err
		}
		for _, label := range []int{1, 0} {
			rows := byLabel[label]
			r.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
			what := "label 0: different meaning"
			if label == 1 {
				what = "label 1: same meaning"
			}
			fmt.Fprintf(&b, "## %s (%s)\n\n| ID | A | B | Verdict |\n|---|---|---|---|\n", name, what)
			for _, p := range rows[:min(n, len(rows))] {
				fmt.Fprintf(&b, "| %s | %s | %s |  |\n", p.ID, cell(p.A), cell(p.B))
			}
			b.WriteString("\n")
		}
	}
	return os.WriteFile(filepath.Join(dir, "review_sample.md"), []byte(b.String()), 0o644)
}

func cell(s string) string { return strings.ReplaceAll(strings.ReplaceAll(s, "|", "\\|"), "\n", " ") }

func fail(err error) {
	fmt.Fprintln(os.Stderr, "fetch:", err)
	os.Exit(1)
}
