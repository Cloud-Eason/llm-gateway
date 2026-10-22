// Command gen generates the self-built part of the semantic cache evaluation dataset (DESIGN.md §16.10)
// with an LLM, runs rule checks on it, and writes a stratified sample for human review.
//
// The public datasets (QQP, PAWS, PAWS-X) supply most positives and hard negatives; this tool only
// covers the hard-negative categories they lack: a different entity, a different number, and a
// different time/unit/range. Retrieval filler comes from the public datasets, not from here.
//
//	set -a; source .env; set +a
//	go run ./tools/semeval/gen -out tools/semeval/data               # generate anchors.jsonl + report + review sample
//	go run ./tools/semeval/gen -out tools/semeval/data -topics 1     # pilot run on the first topic (cost check)
//	go run ./tools/semeval/gen -out tools/semeval/data -append       # add anchors for topics not yet in anchors.jsonl
//	go run ./tools/semeval/gen -out tools/semeval/data -sample 200   # only rewrite the review sample
//	go run ./tools/semeval/gen -out tools/semeval/data -regen number,time_unit   # regenerate the hard negatives of some categories
//	go run ./tools/semeval/gen -out tools/semeval/data -filter       # apply the cross-checked review and an LLM validity check
//
// The prompts are in this file and are committed together with the dataset.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

// Categories are the hard-negative categories: worded almost exactly like the anchor, but one key
// element differs, so the correct answer differs.
var Categories = map[string]string{
	"entity":    "a different entity: replace a place, person, product, brand, organization, language or similar with another one (e.g. \"How long is the train ride from Boston to New York?\" -> \"How long is the train ride from Boston to Philadelphia?\")",
	"number":    "a different number: replace one number written in digits (a quantity, price, budget, age, size, version or other value; not a year, date or time of day, which belong to time_unit) with a different number (e.g. \"Best laptop for programming under $800?\" -> \"Best laptop for programming under $2,000?\")",
	"time_unit": "a different time, unit or range: change a date, duration, season, unit of measure, or lower/upper bound (e.g. \"Can I return shoes within 14 days?\" -> \"Can I return shoes within 90 days?\"; \"in miles\" -> \"in kilometers\")",
}

var Topics = []string{
	"travel and transportation", "cooking and recipes", "health and medicine", "fitness and sports", "personal finance",
	"insurance", "taxes", "everyday law", "Python programming", "Go and Java programming",
	"databases", "Linux and DevOps", "cybersecurity", "smartphones", "computer hardware",
	"office software", "online shopping", "returns and customer service", "education and studying", "standardized tests",
	"math and unit conversion", "physics and chemistry", "history", "geography", "careers and job hunting",
	"renting and buying a home", "cars", "pets", "weather and climate", "banking",
	// Added with -append after the regeneration left the test set short of 1,000 hard negatives.
	"gardening", "home repair and DIY", "nutrition and diet", "photography and cameras", "cloud computing",
	"video games and consoles", "music and instruments", "parenting and childcare", "streaming services and subscriptions", "energy bills and utilities",
}

const anchorPrompt = `You are building an English evaluation dataset for a semantic cache. A semantic cache treats questions with the same meaning as the same question and returns the cached answer.
We therefore need exact-meaning paraphrases (should hit the cache) and "hard negatives": questions that look almost identical but have a different answer (must never hit).

Topic: %s
Generate %d distinct, specific questions (anchors) that real users would ask an AI assistant. Pick anchors that contain an entity, a number written in digits, and a time, unit or range, each of which can be changed naturally. For each anchor give:
1. paraphrases: 2 rewrites with exactly the same meaning and exactly the same answer. Change wording, word order, register or synonyms; do not add or remove any information. Keep every entity, number, date and unit unchanged.
2. hard_negatives: exactly 3, one for each category below. Copy the anchor word for word and replace exactly one value with another value of the same kind, so that the question has a different answer.
   Never add a new clause, condition or qualifier, and never change what is being asked (e.g. "maximum" -> "average" or "passengers" -> "vehicles" is not allowed).
%s
Each question must be 5 to 35 words, natural, and something a real user would ask. Use American English.

Output JSON only, in this format:
{"items":[{"anchor":"...","paraphrases":["...","..."],"hard_negatives":[{"category":"entity","text":"..."},{"category":"number","text":"..."},{"category":"time_unit","text":"..."}]}]}`

type HardNeg struct {
	Category string `json:"category"`
	Text     string `json:"text"`
	Answer   string `json:"answer,omitempty"` // the generator's short answer to Text (regenerated categories only, for auditing)
}

// Anchor is one anchor question with its paraphrases and hard negatives.
type Anchor struct {
	ID            string    `json:"id"`
	Topic         string    `json:"topic"`
	Lang          string    `json:"lang"`
	Split         string    `json:"split"` // tune | test
	Text          string    `json:"anchor"`
	Answer        string    `json:"anchor_answer,omitempty"`
	Paraphrases   []string  `json:"paraphrases"`
	HardNegatives []HardNeg `json:"hard_negatives"`
}

// Usage accumulates the token usage reported by the API, for the cost section of the report.
type Usage struct {
	Requests, PromptTokens, CompletionTokens, CacheHitTokens int
}

type client struct {
	url, key, model string
	http            *http.Client

	mu    sync.Mutex
	usage Usage
}

func (c *client) chat(prompt string) ([]byte, error) {
	body, _ := json.Marshal(map[string]any{
		"model": c.model, "temperature": 1.0, "max_tokens": 8000,
		"thinking":        map[string]string{"type": "disabled"},
		"response_format": map[string]string{"type": "json_object"},
		"messages":        []map[string]string{{"role": "user", "content": prompt}},
	})
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, _ := http.NewRequest(http.MethodPost, c.url+"/chat/completions", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+c.key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("status %d", resp.StatusCode) // the body is not logged: it may echo part of the key
			time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
			continue
		}
		var out struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
			Usage struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
				CacheHitTokens   int `json:"prompt_cache_hit_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(b, &out); err != nil || len(out.Choices) == 0 {
			lastErr = errors.New("unexpected response")
			continue
		}
		c.mu.Lock()
		c.usage.Requests++
		c.usage.PromptTokens += out.Usage.PromptTokens
		c.usage.CompletionTokens += out.Usage.CompletionTokens
		c.usage.CacheHitTokens += out.Usage.CacheHitTokens
		c.mu.Unlock()
		return []byte(out.Choices[0].Message.Content), nil
	}
	return nil, lastErr
}

func main() {
	out := flag.String("out", "tools/semeval/data", "output directory")
	perTopic := flag.Int("anchors", 26, "anchors per topic")
	nTopics := flag.Int("topics", 30, "use only the first n topics (pilot runs); the first run used 30")
	appendNew := flag.Bool("append", false, "generate only topics missing from anchors.jsonl and append them")
	sample := flag.Int("sample", 0, "only (re)write the human review sample of this many pairs")
	filter := flag.Bool("filter", false, "apply the cross-checked review (human_check.md) and an LLM validity check to anchors.jsonl")
	regen := flag.String("regen", "", "comma-separated categories whose hard negatives are regenerated for the existing anchors")
	concurrency := flag.Int("concurrency", 6, "parallel requests")
	flag.Parse()

	key := os.Getenv("DEEPSEEK_API_KEY")
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, "gen:", strings.ReplaceAll(err.Error(), key, "[REDACTED]"))
		os.Exit(1)
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fail(err)
	}
	if *sample > 0 {
		anchors, err := readAnchors(filepath.Join(*out, "anchors.jsonl"))
		if err != nil {
			fail(err)
		}
		if err := writeSample(filepath.Join(*out, "review_sample.md"), anchors, *sample, nil); err != nil {
			fail(err)
		}
		return
	}
	if key == "" {
		fail(errors.New("DEEPSEEK_API_KEY is not set"))
	}
	c := &client{url: "https://api.deepseek.com", key: key, model: "deepseek-flash", http: &http.Client{Timeout: 5 * time.Minute}}
	if *filter {
		if err := runFilter(c, *out, *concurrency); err != nil {
			fail(err)
		}
		return
	}
	if *regen != "" {
		if err := runRegen(c, *out, strings.Split(*regen, ","), *concurrency); err != nil {
			fail(err)
		}
		return
	}

	var catList strings.Builder
	for _, k := range sortedKeys(Categories) {
		fmt.Fprintf(&catList, "   - %s: %s\n", k, Categories[k])
	}

	topics := Topics[:min(*nTopics, len(Topics))]
	var existing []Anchor
	if *appendNew {
		var err error
		if existing, err = readAnchors(filepath.Join(*out, "anchors.jsonl")); err != nil {
			fail(err)
		}
		have := map[string]bool{}
		for _, a := range existing {
			have[a.Topic] = true
		}
		topics = slices.DeleteFunc(slices.Clone(Topics), func(t string) bool { return have[t] })
	}
	var (
		mu      sync.Mutex
		anchors = map[string][]Anchor{}
		failed  []string
		done    int
	)
	sem := make(chan struct{}, *concurrency)
	var wg sync.WaitGroup
	for _, topic := range topics {
		wg.Add(1)
		sem <- struct{}{}
		go func(topic string) {
			defer wg.Done()
			defer func() { <-sem }()
			// Raw responses are kept (and committed) so the dataset can be rebuilt without the API.
			// The first 30 topics predate this cache; their output is preserved in anchors.jsonl itself.
			cache := filepath.Join(*out, "gen_cache", "anchors-"+topicID(topic)+".json")
			raw, err := os.ReadFile(cache)
			if err != nil {
				if raw, err = c.chat(fmt.Sprintf(anchorPrompt, topic, *perTopic, catList.String())); err == nil {
					_ = os.MkdirAll(filepath.Dir(cache), 0o755)
					err = os.WriteFile(cache, raw, 0o644)
				}
			}
			var parsed struct {
				Items []Anchor `json:"items"`
			}
			if err == nil {
				err = json.Unmarshal(raw, &parsed)
			}
			mu.Lock()
			defer mu.Unlock()
			done++
			fmt.Fprintf(os.Stderr, "%d/%d topics done\n", done, len(topics))
			if err != nil {
				failed = append(failed, topic+": "+err.Error())
				return
			}
			anchors[topic] = parsed.Items
		}(topic)
	}
	wg.Wait()

	seen := map[string]bool{}
	for _, a := range existing {
		for _, q := range questions(a) {
			seen[norm(q)] = true
		}
	}
	report, final := validate(anchors, seen)
	report.Failed, report.Usage, report.PerTopic = failed, c.usage, *perTopic
	if len(failed) > 0 && *appendNew {
		fail(fmt.Errorf("%d failed requests, nothing appended: %s", len(failed), strings.Join(failed, "; ")))
	}
	reportName := "generation_report.md"
	if *appendNew {
		reportName = "generation_report_append.md"
	}
	if err := writeJSONL(filepath.Join(*out, "anchors.jsonl"), append(existing, final...)); err != nil {
		fail(err)
	}
	if err := writeReport(filepath.Join(*out, reportName), report); err != nil {
		fail(err)
	}
	if !*appendNew {
		if err := writeSample(filepath.Join(*out, "review_sample.md"), final, 200, nil); err != nil {
			fail(err)
		}
	}
	fmt.Fprintf(os.Stderr, "anchors=%d failed requests=%d usage=%+v\n", len(final), len(failed), c.usage)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---- Rule checks ----

type Report struct {
	PerTopic                                          int
	Generated, Kept                                   int
	DroppedAnchor, DroppedParaphrase, DroppedNegative map[string]int
	NotHard                                           int
	ByCategory                                        map[string]map[string]int // split -> category -> count
	Paraphrases                                       map[string]int            // split -> count
	Usage                                             Usage
	Failed                                            []string
}

// words lower-cases a question and splits it into words, keeping digits and the characters of
// numbers such as "$1,500" or "2.5" together.
func words(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '$' && r != '%' && r != '.' && r != ',' && r != '\''
	})
}

func clean(ws []string) map[string]bool {
	m := map[string]bool{}
	for _, w := range ws {
		if w = strings.Trim(w, ".,'"); w != "" {
			m[w] = true
		}
	}
	return m
}

// wordJaccard measures how close two questions are on the surface (Jaccard over word sets).
// A hard negative must stay lexically close to its anchor.
func wordJaccard(a, b string) float64 {
	ga, gb := clean(words(a)), clean(words(b))
	inter := 0
	for g := range ga {
		if gb[g] {
			inter++
		}
	}
	union := len(ga) + len(gb) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

func numbers(s string) []string {
	var out []string
	for _, w := range words(s) {
		if w = strings.Trim(w, ".,'"); strings.ContainsFunc(w, unicode.IsDigit) {
			out = append(out, w)
		}
	}
	return out
}

// numberSwapped reports whether b replaces at least one of a's numbers without adding or removing
// any, which rules out negatives like "... for a group of 6" that add a condition instead.
func numberSwapped(a, b string) bool {
	na, nb := numbers(a), numbers(b)
	return len(na) > 0 && len(na) == len(nb) && !slices.Equal(na, nb)
}

func okLen(s string) bool {
	n := len(words(s))
	return n >= 4 && n <= 40
}

// norm is the key used for duplicate detection: case and punctuation do not make a question new.
func norm(s string) string {
	return strings.Join(words(strings.Trim(s, "?!. ")), " ")
}

// minHardJaccard: below this, the "hard" negative differs from the anchor in more than its key element.
const minHardJaccard = 0.5

// seen holds the normalized questions already in the dataset (append mode); it is extended in place.
func validate(byTopic map[string][]Anchor, seen map[string]bool) (Report, []Anchor) {
	r := Report{DroppedAnchor: map[string]int{}, DroppedParaphrase: map[string]int{}, DroppedNegative: map[string]int{},
		ByCategory: map[string]map[string]int{"tune": {}, "test": {}}, Paraphrases: map[string]int{}}
	var out []Anchor
	for _, topic := range sortedKeys(byTopic) {
		n := 0
		for _, a := range byTopic[topic] {
			r.Generated++
			a.Text = strings.TrimSpace(a.Text)
			switch {
			case !okLen(a.Text):
				r.DroppedAnchor["length"]++
				continue
			case seen[norm(a.Text)]:
				r.DroppedAnchor["duplicate"]++
				continue
			}
			local := map[string]bool{norm(a.Text): true}
			var paras []string
			for _, p := range a.Paraphrases {
				p = strings.TrimSpace(p)
				switch {
				case !okLen(p):
					r.DroppedParaphrase["length"]++
				case local[norm(p)]:
					r.DroppedParaphrase["identical to anchor or duplicate"]++
				case seen[norm(p)]:
					r.DroppedParaphrase["duplicate of another anchor's question"]++
				default:
					paras = append(paras, p)
					local[norm(p)] = true
				}
			}
			var negs []HardNeg
			for _, hn := range a.HardNegatives {
				hn.Text = strings.TrimSpace(hn.Text)
				switch {
				case Categories[hn.Category] == "":
					r.DroppedNegative["unknown category"]++
				case slices.ContainsFunc(negs, func(x HardNeg) bool { return x.Category == hn.Category }):
					r.DroppedNegative["second negative of the same category"]++
				case !okLen(hn.Text):
					r.DroppedNegative["length"]++
				case local[norm(hn.Text)]:
					r.DroppedNegative["identical to anchor, paraphrase or another negative"]++
				case seen[norm(hn.Text)]:
					r.DroppedNegative["duplicate of another anchor's question"]++
				case hn.Category == "number" && !numberSwapped(a.Text, hn.Text):
					r.DroppedNegative["number: no number replaced (or one added/removed)"]++
				case wordJaccard(a.Text, hn.Text) < minHardJaccard:
					// Too far from the anchor on the surface to count as "hard"; dropped rather than
					// relabeled, so easy negatives never inflate the hard-negative statistics.
					r.NotHard++
				default:
					negs = append(negs, hn)
					local[norm(hn.Text)] = true
				}
			}
			if len(paras) == 0 || len(negs) == 0 {
				r.DroppedAnchor["no valid paraphrase or negative"]++
				continue
			}
			// Interleaved split within each topic: about 3/7 tune, 4/7 test (the test set needs ≥ 1000 hard negatives).
			a.Split = "test"
			if n%7 < 3 {
				a.Split = "tune"
			}
			a.ID = fmt.Sprintf("%s-%02d", topicID(topic), n)
			a.Topic, a.Lang, a.Paraphrases, a.HardNegatives = topic, "en", paras, negs
			n++
			for k := range local {
				seen[k] = true
			}
			r.Paraphrases[a.Split] += len(paras)
			for _, hn := range negs {
				r.ByCategory[a.Split][hn.Category]++
			}
			out = append(out, a)
			r.Kept++
		}
	}
	return r, out
}

func topicID(t string) string {
	return fmt.Sprintf("t%02d", slices.Index(Topics, t))
}

// ---- Output ----

func writeJSONL(path string, anchors []Anchor) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	for _, a := range anchors {
		if err := enc.Encode(a); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b.Bytes(), 0o644)
}

func readAnchors(path string) ([]Anchor, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Anchor
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var a Anchor
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, sc.Err()
}

func writeReport(path string, r Report) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Self-built hard negatives: generation report\n\n- Generated: %s\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- Model: deepseek-flash (thinking disabled, temperature 1.0), %d anchors requested per topic; prompts in `tools/semeval/gen/main.go`\n", r.PerTopic)
	fmt.Fprintf(&b, "- API usage: %d requests, %d prompt tokens (%d cache hits), %d completion tokens\n\n",
		r.Usage.Requests, r.Usage.PromptTokens, r.Usage.CacheHitTokens, r.Usage.CompletionTokens)
	fmt.Fprintf(&b, "## Rule checks\n\n- Anchors generated: %d, kept: %d\n", r.Generated, r.Kept)
	for _, m := range []struct {
		name string
		v    map[string]int
	}{{"Dropped anchors", r.DroppedAnchor}, {"Dropped paraphrases", r.DroppedParaphrase}, {"Dropped hard negatives", r.DroppedNegative}} {
		fmt.Fprintf(&b, "- %s: %s\n", m.name, fmtCounts(m.v))
	}
	fmt.Fprintf(&b, "- Hard negatives dropped as not hard (word Jaccard with the anchor < %.1f): %d\n\n", minHardJaccard, r.NotHard)
	fmt.Fprintf(&b, "## Counts by split\n\n| | tune | test |\n|---|---:|---:|\n")
	fmt.Fprintf(&b, "| paraphrases (positives) | %d | %d |\n", r.Paraphrases["tune"], r.Paraphrases["test"])
	tuneTotal, testTotal := 0, 0
	for _, c := range sortedKeys(Categories) {
		fmt.Fprintf(&b, "| hard negatives: %s | %d | %d |\n", c, r.ByCategory["tune"][c], r.ByCategory["test"][c])
		tuneTotal += r.ByCategory["tune"][c]
		testTotal += r.ByCategory["test"][c]
	}
	fmt.Fprintf(&b, "| **hard negatives total** | **%d** | **%d** |\n", tuneTotal, testTotal)
	if len(r.Failed) > 0 {
		b.WriteString("\n## Failed requests\n\n")
		for _, f := range r.Failed {
			fmt.Fprintf(&b, "- %s\n", f)
		}
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func fmtCounts(m map[string]int) string {
	if len(m) == 0 {
		return "none"
	}
	var parts []string
	for _, k := range sortedKeys(m) {
		parts = append(parts, fmt.Sprintf("%s %d", k, m[k]))
	}
	return strings.Join(parts, ", ")
}

// writeSample writes a stratified random sample for human review: a paraphrase must have exactly the
// same meaning and answer; a hard negative must have a different answer.
// Only limits the sample to these categories ("paraphrase" or hard-negative categories); nil means all.
func writeSample(path string, anchors []Anchor, n int, only []string) error {
	r := rand.New(rand.NewPCG(20261022, 6))
	type row struct{ cat, a, b, id string }
	byCat := map[string][]row{}
	for _, a := range anchors {
		for _, p := range a.Paraphrases {
			byCat["paraphrase"] = append(byCat["paraphrase"], row{"paraphrase", a.Text, p, a.ID})
		}
		for _, hn := range a.HardNegatives {
			byCat[hn.Category] = append(byCat[hn.Category], row{hn.Category, a.Text, hn.Text, a.ID})
		}
	}
	if only != nil {
		for c := range byCat {
			if !slices.Contains(only, c) {
				delete(byCat, c)
			}
		}
	}
	cats := sortedKeys(byCat)
	if len(cats) == 0 {
		return errors.New("no pairs to sample")
	}
	per := n / len(cats)
	var b strings.Builder
	fmt.Fprintf(&b, "# Human review sample (%d pairs, stratified by category, fixed seed)\n\n", per*len(cats))
	b.WriteString("Fill in the Verdict column: ok (label correct) / wrong (the paraphrase actually means something different, " +
		"or the hard negative actually has the same answer) / unsure.\n\n")
	for _, c := range cats {
		rows := byCat[c]
		r.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		expect := "should have a different answer"
		if c == "paraphrase" {
			expect = "should mean exactly the same"
		}
		fmt.Fprintf(&b, "## %s (%s)\n\n| # | Anchor | Compared question | Verdict |\n|---|---|---|---|\n", c, expect)
		for i, x := range rows[:min(per, len(rows))] {
			fmt.Fprintf(&b, "| %s-%d | %s | %s |  |\n", x.id, i, cell(x.a), cell(x.b))
		}
		b.WriteString("\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func cell(s string) string { return strings.ReplaceAll(s, "|", "\\|") }
