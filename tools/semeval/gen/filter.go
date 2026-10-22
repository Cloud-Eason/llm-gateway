package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// The filter cleans anchors.jsonl in three steps (DESIGN.md §16.10):
//
//  1. decisions on the cross-checked review (review_decisions.tsv);
//  2. an LLM well-formedness check of every question (checkPrompt): something that does not exist,
//     a false premise, or a question that cannot be answered without unstated context. Every flag is
//     adjudicated by a reviewer (check_adjudication.tsv) because about a quarter of the flags are wrong;
//     only flags confirmed there remove a question;
//  3. decisions from the full blind review of the number and time_unit pairs (full_review.tsv).
//
// Labels are judged only by reviews (steps 1 and 3), never by the LLM check: two earlier attempts to let
// the check judge labels removed many valid pairs (their raw responses are not kept).
const checkPrompt = `You are checking an English evaluation dataset of user questions. For each question below, decide whether it is well-formed:
- "nonexistent": it names a product, model, version, place, person, event or other thing that does not exist (e.g. "RTX 4091", "Go 8", "Mazda Forester", "Berlin Missile Crisis").
- "false_premise": it presupposes something false (e.g. "the 1919 stock market crash", "an oxygen atom with atomic number 9").
- "unanswerable": it cannot be answered without context it does not give (e.g. a discount code or a return policy without saying which store), or it is self-contradictory or incoherent.
- "" (empty): none of these; the question is fine. A question that is merely unusual, time-sensitive or hard to answer precisely is fine.

Questions (key: A is the anchor; p0/p1, entity, number, time_unit are questions derived from it):
%s
Output JSON only, one item per anchor in the same order, listing only the questions that are NOT fine:
{"items":[{"id":"...","issues":[{"k":"A","issue":"nonexistent"},{"k":"number","issue":"false_premise"}]},{"id":"...","issues":[]}]}`

// checkVersion names the cache directory, so a prompt change never reuses responses to an older prompt.
const checkVersion = "v3"

type checkIssue struct {
	Key   string `json:"k"`
	Issue string `json:"issue"`
}

type checkItem struct {
	ID     string       `json:"id"`
	Issues []checkIssue `json:"issues"`
}

// decision is one line of a decisions file (review_decisions.tsv, full_review.tsv).
type decision struct {
	AnchorID, Category, Action, Reason, B string
}

func readDecisions(path string) ([]decision, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []decision
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		c := strings.Split(line, "\t")
		if len(c) != 5 {
			return nil, fmt.Errorf("%s: bad line %q", path, line)
		}
		switch c[2] {
		case "keep", "remove", "remove_anchor":
		default:
			return nil, fmt.Errorf("%s: unknown action %q", path, c[2])
		}
		out = append(out, decision{AnchorID: c[0], Category: c[1], Action: c[2], Reason: c[3], B: c[4]})
	}
	return out, sc.Err()
}

// FilterReport counts what each step removed.
type FilterReport struct {
	Before, After               map[string]map[string]int // split -> category -> pairs
	AnchorsBefore, AnchorsAfter int
	Steps                       []stepCount
	Usage                       Usage
}

type stepCount struct {
	Name    string
	Pairs   map[string]map[string]int // category -> reason -> pairs
	Anchors map[string]int            // reason -> anchors
}

func newStep(name string) stepCount {
	return stepCount{Name: name, Pairs: map[string]map[string]int{}, Anchors: map[string]int{}}
}

func (s stepCount) pair(cat, reason string) {
	if s.Pairs[cat] == nil {
		s.Pairs[cat] = map[string]int{}
	}
	s.Pairs[cat][reason]++
}

func runFilter(c *client, dir string, concurrency int) error {
	path := filepath.Join(dir, "anchors.jsonl")
	anchors, err := readAnchors(path)
	if err != nil {
		return err
	}
	r := FilterReport{Before: countPairs(anchors), AnchorsBefore: len(anchors)}

	// Step 1: decisions on the cross-checked review.
	review, err := readDecisions(filepath.Join(dir, "review_decisions.tsv"))
	if err != nil {
		return err
	}
	step := newStep("1. cross-checked review (`review_decisions.tsv`)")
	anchors = applyDecisions(anchors, review, step)
	r.Steps = append(r.Steps, step)

	// Step 2: LLM well-formedness check, cached per topic.
	results, err := checkAll(c, dir, anchors, concurrency)
	if err != nil {
		return err
	}
	adjudicated, err := readDecisions(filepath.Join(dir, "check_adjudication.tsv"))
	if err != nil {
		return err
	}
	confirmed := map[string]bool{} // anchor id + key -> the flag is right
	for _, d := range adjudicated {
		confirmed[d.AnchorID+"\x00"+d.Category] = d.Action == "remove"
	}
	step = newStep(fmt.Sprintf("2. LLM well-formedness check (`check_cache/%s/`), flags confirmed in `check_adjudication.tsv`", checkVersion))
	var kept []Anchor
	for _, a := range anchors {
		issues := map[string]string{}
		for _, is := range results[a.ID].Issues {
			if is.Issue == "" {
				continue
			}
			ok, found := confirmed[a.ID+"\x00"+is.Key]
			if !found {
				return fmt.Errorf("flag %s/%s (%s) has no adjudication in check_adjudication.tsv", a.ID, is.Key, is.Issue)
			}
			if ok {
				issues[is.Key] = is.Issue
			}
		}
		if is := issues["A"]; is != "" {
			step.Anchors[is]++
			continue
		}
		var paras []string
		for j, p := range a.Paraphrases {
			if is := issues[fmt.Sprintf("p%d", j)]; is != "" {
				step.pair("paraphrase", is)
				continue
			}
			paras = append(paras, p)
		}
		var negs []HardNeg
		for _, h := range a.HardNegatives {
			if is := issues[h.Category]; is != "" {
				step.pair(h.Category, is)
				continue
			}
			negs = append(negs, h)
		}
		a.Paraphrases, a.HardNegatives = paras, negs
		if len(a.HardNegatives) == 0 {
			step.Anchors["no hard negative left"]++
			continue
		}
		kept = append(kept, a)
	}
	anchors = kept
	r.Steps = append(r.Steps, step)

	// Step 3: the full blind review of number and time_unit, once it has been done.
	full, err := readDecisions(filepath.Join(dir, "full_review.tsv"))
	switch {
	case err == nil:
		step = newStep("3. full blind review of number and time_unit (`full_review.tsv`)")
		anchors = applyDecisions(anchors, full, step)
		r.Steps = append(r.Steps, step)
	case !os.IsNotExist(err):
		return err
	}

	r.After, r.AnchorsAfter, r.Usage = countPairs(anchors), len(anchors), c.usage
	if err := writeJSONL(path, anchors); err != nil {
		return err
	}
	return writeFilterReport(filepath.Join(dir, "filter_report.md"), r)
}

// applyDecisions removes the pairs (or whole anchors) that a decisions file marks.
func applyDecisions(anchors []Anchor, ds []decision, step stepCount) []Anchor {
	byAnchor := map[string][]decision{}
	for _, d := range ds {
		byAnchor[d.AnchorID] = append(byAnchor[d.AnchorID], d)
	}
	var kept []Anchor
	for _, a := range anchors {
		drop := false
		var paras []string
		for _, p := range a.Paraphrases {
			if d, ok := match(byAnchor[a.ID], "paraphrase", p); ok && d.Action != "keep" {
				drop = drop || d.Action == "remove_anchor"
				step.pair("paraphrase", reasonClass(d))
				continue
			}
			paras = append(paras, p)
		}
		var negs []HardNeg
		for _, h := range a.HardNegatives {
			if d, ok := match(byAnchor[a.ID], h.Category, h.Text); ok && d.Action != "keep" {
				drop = drop || d.Action == "remove_anchor"
				step.pair(h.Category, reasonClass(d))
				continue
			}
			negs = append(negs, h)
		}
		if drop {
			step.Anchors["anchor ill-formed"]++
			continue
		}
		a.Paraphrases, a.HardNegatives = paras, negs
		if len(a.HardNegatives) == 0 {
			step.Anchors["no hard negative left"]++
			continue
		}
		kept = append(kept, a)
	}
	return kept
}

func match(ds []decision, cat, text string) (decision, bool) {
	for _, d := range ds {
		if d.Category == cat && norm(d.B) == norm(text) {
			return d, true
		}
	}
	return decision{}, false
}

// reasonClass groups free-text reasons for the report: "necessarily same: ..." -> "necessarily same".
func reasonClass(d decision) string {
	if i := strings.Index(d.Reason, ":"); i > 0 {
		return d.Reason[:i]
	}
	return d.Reason
}

func checkAll(c *client, dir string, anchors []Anchor, concurrency int) (map[string]checkItem, error) {
	byTopic := map[string][]int{}
	for i, a := range anchors {
		byTopic[a.Topic] = append(byTopic[a.Topic], i)
	}
	results := map[string]checkItem{}
	var (
		mu     sync.Mutex
		wg     sync.WaitGroup
		failed []string
	)
	sem := make(chan struct{}, concurrency)
	for _, topic := range sortedKeys(byTopic) {
		wg.Add(1)
		sem <- struct{}{}
		go func(topic string) {
			defer wg.Done()
			defer func() { <-sem }()
			var list strings.Builder
			for _, i := range byTopic[topic] {
				a := anchors[i]
				fmt.Fprintf(&list, "- id %s\n  A: %s\n", a.ID, a.Text)
				for j, p := range a.Paraphrases {
					fmt.Fprintf(&list, "  p%d: %s\n", j, p)
				}
				for _, h := range a.HardNegatives {
					fmt.Fprintf(&list, "  %s: %s\n", h.Category, h.Text)
				}
			}
			cache := filepath.Join(dir, "check_cache", checkVersion, topicID(topic)+".json")
			var items []checkItem
			raw, err := os.ReadFile(cache)
			if err == nil {
				items, err = parseCheck(raw)
			} else {
				for attempt := 0; attempt < 3; attempt++ {
					if raw, err = c.chat(fmt.Sprintf(checkPrompt, list.String())); err != nil {
						continue
					}
					if items, err = parseCheck(raw); err == nil {
						_ = os.MkdirAll(filepath.Dir(cache), 0o755)
						err = os.WriteFile(cache, raw, 0o644)
						break
					}
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failed = append(failed, topic+": "+err.Error())
				return
			}
			for _, it := range items {
				results[it.ID] = it
			}
		}(topic)
	}
	wg.Wait()
	if len(failed) > 0 {
		return nil, fmt.Errorf("%d failed requests: %s", len(failed), strings.Join(failed, "; "))
	}
	return results, nil
}

func parseCheck(raw []byte) ([]checkItem, error) {
	var parsed struct {
		Items []checkItem `json:"items"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	if len(parsed.Items) == 0 {
		return nil, fmt.Errorf("no items")
	}
	return parsed.Items, nil
}

func countPairs(anchors []Anchor) map[string]map[string]int {
	m := map[string]map[string]int{"tune": {}, "test": {}}
	for _, a := range anchors {
		m[a.Split]["paraphrase"] += len(a.Paraphrases)
		for _, h := range a.HardNegatives {
			m[a.Split][h.Category]++
		}
	}
	return m
}

func writeFilterReport(path string, r FilterReport) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Dataset filter report\n\n- Generated: %s\n", time.Now().UTC().Format(time.RFC3339))
	b.WriteString("- Labels follow one rule (DESIGN.md §16.10): a hard negative is removed only if B's answer is *necessarily* the same as A's " +
		"(the changed element cannot affect the answer by the nature of the question). A changed object (entity, product, version, year, place) is kept even when the facts happen to coincide.\n")
	b.WriteString("- Step 2 is an LLM judgment (deepseek-flash, `checkPrompt` in `tools/semeval/gen/filter.go`); it only removes ill-formed questions and never judges labels. " +
		"Its accuracy was checked on a blind sample (`check_audit.md`).\n")
	fmt.Fprintf(&b, "- API usage: %d requests, %d prompt tokens (%d cache hits), %d completion tokens (0 when replayed from the cache)\n\n",
		r.Usage.Requests, r.Usage.PromptTokens, r.Usage.CacheHitTokens, r.Usage.CompletionTokens)
	cats := append([]string{"paraphrase"}, sortedKeys(Categories)...)
	b.WriteString("## Removed\n\n| Step | " + strings.Join(cats, " | ") + " | anchors |\n|---|" + strings.Repeat("---|", len(cats)+1) + "\n")
	for _, s := range r.Steps {
		fmt.Fprintf(&b, "| %s |", s.Name)
		for _, cat := range cats {
			fmt.Fprintf(&b, " %s |", fmtCounts(s.Pairs[cat]))
		}
		fmt.Fprintf(&b, " %s |\n", fmtCounts(s.Anchors))
	}
	fmt.Fprintf(&b, "\nAnchors: %d before, %d after.\n\n", r.AnchorsBefore, r.AnchorsAfter)
	unsure := 0
	for _, st := range r.Steps {
		for _, reasons := range st.Pairs {
			unsure += reasons["unsure"]
		}
	}
	if unsure > 0 {
		fmt.Fprintf(&b, "Removing the %d pairs the review could not decide (`unsure`) may make the test set slightly easier; the effect is limited.\n\n", unsure)
	}
	b.WriteString("## Pairs by split\n\n| Category | tune before | tune after | test before | test after |\n|---|---:|---:|---:|---:|\n")
	tb, ta, sb, sa := 0, 0, 0, 0
	for _, cat := range cats {
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d |\n", cat, r.Before["tune"][cat], r.After["tune"][cat], r.Before["test"][cat], r.After["test"][cat])
		if cat != "paraphrase" {
			tb, ta, sb, sa = tb+r.Before["tune"][cat], ta+r.After["tune"][cat], sb+r.Before["test"][cat], sa+r.After["test"][cat]
		}
	}
	fmt.Fprintf(&b, "| **hard negatives total** | **%d** | **%d** | **%d** | **%d** |\n", tb, ta, sb, sa)
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
