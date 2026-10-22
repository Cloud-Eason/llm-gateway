package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// regenPrompt replaces the hard negatives of one category for existing anchors. It was written after
// the first review found these error patterns (tools/semeval/data/human_check.md):
//   - the changed value does not affect the answer (gift card amount in a policy question, slide count
//     in a how-to question, a patch version whose behavior did not change, two tax brackets with the
//     same rate);
//   - a qualifier was added instead of a value replaced ("monthly", "for 30 days");
//   - the new unit or value is equivalent (nits vs cd/m², 1 pound vs 500 grams).
//
// Asking for a short answer to both questions makes the model check that the answer really changes,
// and leaves an audit trail.
const regenPrompt = `You are building an English evaluation dataset for a semantic cache. A semantic cache returns the cached answer of a previous question to a new question with the same meaning.
For each anchor question below, write one "hard negative" of this category:
   %s: %s
A hard negative copies the anchor word for word and replaces exactly one value with another value of the same kind, so that the anchor's correct answer becomes WRONG for the new question.

Rules:
- Replace, never add: do not add any new word, clause, condition or qualifier (e.g. "per month", "for 30 days", "initial monthly"). The new question must have about the same length as the anchor.
- The answer must actually change. Do not change a value that the answer does not depend on: an amount in a policy or eligibility question, a count in a how-to question, a version number when the behavior is the same in both versions, or a value that stays in the same bracket or tier.
- The new value must not be equivalent to the old one: no unit synonyms (nits vs candelas per square meter), no conversions of the same quantity (1 pound vs 500 grams, 1 hour vs 60 minutes), no rewriting of the same number (3 vs three, 50%% vs half).
- If the anchor has no value of this category whose change would change the answer, return null for it.
- Give a short factual answer (at most 15 words) to the anchor and to the new question. The two answers must differ.

Anchors:
%s
Output JSON only, in this format, one item per anchor in the same order:
{"items":[{"id":"...","anchor_answer":"...","negative":{"text":"...","answer":"..."}},{"id":"...","anchor_answer":"...","negative":null}]}`

type regenItem struct {
	ID       string `json:"id"`
	Answer   string `json:"anchor_answer"`
	Negative *struct {
		Text   string `json:"text"`
		Answer string `json:"answer"`
	} `json:"negative"`
}

// RegenReport counts what happened to each regenerated category.
type RegenReport struct {
	Category                      string
	Anchors, Returned, Null, Kept int
	Dropped                       map[string]int
	ByCategory                    map[string]int // split -> kept count
}

func runRegen(c *client, dir string, cats []string, concurrency int) error {
	for _, cat := range cats {
		if Categories[cat] == "" {
			return fmt.Errorf("unknown category %q", cat)
		}
	}
	path := filepath.Join(dir, "anchors.jsonl")
	anchors, err := readAnchors(path)
	if err != nil {
		return err
	}
	byTopic := map[string][]int{}
	for i, a := range anchors {
		byTopic[a.Topic] = append(byTopic[a.Topic], i)
	}

	// The old negatives of every regenerated category go first: a year change, for example, used to be
	// produced as both a number and a time_unit negative, and must not block its own regeneration.
	seen := map[string]bool{}
	for i := range anchors {
		anchors[i].HardNegatives = slices.DeleteFunc(anchors[i].HardNegatives, func(h HardNeg) bool { return slices.Contains(cats, h.Category) })
		for _, q := range questions(anchors[i]) {
			seen[norm(q)] = true
		}
	}
	var reports []RegenReport
	for _, cat := range cats {
		results := map[string]regenItem{}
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
					fmt.Fprintf(&list, "- id %s: %s\n", anchors[i].ID, anchors[i].Text)
				}
				// Raw responses are cached on disk, so a rerun after a failure does not pay for topics that already succeeded.
				cache := filepath.Join(dir, "regen_cache", cat+"-"+topicID(topic)+".json")
				var (
					items []regenItem
					err   error
				)
				if raw, rerr := os.ReadFile(cache); rerr == nil {
					items, err = parseRegen(raw)
				} else {
					for attempt := 0; attempt < 3; attempt++ {
						var raw []byte
						if raw, err = c.chat(fmt.Sprintf(regenPrompt, cat, Categories[cat], list.String())); err != nil {
							continue
						}
						if items, err = parseRegen(raw); err == nil {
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
			return fmt.Errorf("%s: %d failed requests: %s", cat, len(failed), strings.Join(failed, "; "))
		}

		r := RegenReport{Category: cat, Anchors: len(anchors), Dropped: map[string]int{}, ByCategory: map[string]int{}}
		for i := range anchors {
			a := &anchors[i]
			it, ok := results[a.ID]
			if !ok {
				r.Dropped["missing from the response"]++
				continue
			}
			r.Returned++
			if a.Answer == "" {
				a.Answer = strings.TrimSpace(it.Answer)
			}
			if it.Negative == nil {
				r.Null++
				continue
			}
			hn := HardNeg{Category: cat, Text: strings.TrimSpace(it.Negative.Text), Answer: strings.TrimSpace(it.Negative.Answer)}
			if reason := checkRegen(a.Text, strings.TrimSpace(it.Answer), hn, seen); reason != "" {
				r.Dropped[reason]++
				continue
			}
			seen[norm(hn.Text)] = true
			a.HardNegatives = append(a.HardNegatives, hn)
			r.Kept++
			r.ByCategory[a.Split]++
		}
		reports = append(reports, r)
	}

	// An anchor needs at least one hard negative left to stay in the dataset.
	kept := anchors[:0]
	for _, a := range anchors {
		if len(a.HardNegatives) > 0 {
			kept = append(kept, a)
		}
	}
	if err := writeJSONL(path, kept); err != nil {
		return err
	}
	suffix := strings.Join(cats, "_")
	if err := writeRegenReport(filepath.Join(dir, "regen_report_"+suffix+".md"), reports, c.usage, len(anchors)-len(kept)); err != nil {
		return err
	}
	return writeSample(filepath.Join(dir, "review_sample_round2_"+suffix+".md"), kept, 50*len(cats), cats)
}

// parseRegen decodes a response. The model sometimes splits its output into several JSON objects;
// their items are merged.
func parseRegen(raw []byte) ([]regenItem, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	var items []regenItem
	for {
		var parsed struct {
			Items []regenItem `json:"items"`
		}
		if err := dec.Decode(&parsed); err == io.EOF {
			break
		} else if err != nil {
			return nil, err
		}
		items = append(items, parsed.Items...)
	}
	if len(items) == 0 {
		return nil, errors.New("no items")
	}
	return items, nil
}

func questions(a Anchor) []string {
	qs := append([]string{a.Text}, a.Paraphrases...)
	for _, h := range a.HardNegatives {
		qs = append(qs, h.Text)
	}
	return qs
}

// checkRegen returns why a regenerated negative is rejected, or "" to keep it.
func checkRegen(anchor, anchorAnswer string, hn HardNeg, seen map[string]bool) string {
	aw, nw := words(anchor), words(hn.Text)
	switch {
	case !okLen(hn.Text):
		return "length"
	case seen[norm(hn.Text)]:
		return "identical to an existing question"
	case hn.Answer == "" || anchorAnswer == "":
		return "missing answer"
	case norm(hn.Answer) == norm(anchorAnswer):
		return "same answer as the anchor"
	case wordJaccard(anchor, hn.Text) < minHardJaccard:
		return "not hard (word Jaccard below threshold)"
	case len(nw)-len(aw) > 2 || len(aw)-len(nw) > 2:
		return "added or removed words (length differs by more than 2 words)"
	case !replacesWord(aw, nw):
		return "nothing replaced (only words added)"
	case hn.Category == "number" && !numberSwapped(anchor, hn.Text):
		return "number: no number replaced (or one added/removed)"
	}
	return ""
}

// replacesWord reports whether at least one word of the anchor is missing from the negative, i.e. a
// value was replaced rather than a qualifier appended.
func replacesWord(anchor, neg []string) bool {
	have := clean(neg)
	for w := range clean(anchor) {
		if !have[w] {
			return true
		}
	}
	return false
}

func writeRegenReport(path string, reports []RegenReport, u Usage, droppedAnchors int) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# Hard-negative regeneration report\n\n- Generated: %s\n", time.Now().UTC().Format(time.RFC3339))
	b.WriteString("- Why: the first LLM review found label error rates above the 10% limit for these categories (`human_check.md`); prompt `regenPrompt` in `tools/semeval/gen/regen.go`\n")
	fmt.Fprintf(&b, "- API usage: %d requests, %d prompt tokens (%d cache hits), %d completion tokens\n", u.Requests, u.PromptTokens, u.CacheHitTokens, u.CompletionTokens)
	b.WriteString("- Raw responses are committed in `regen_cache/`; rerunning with them reproduces this dataset without calling the API (API usage above is 0 for cached topics)\n")
	b.WriteString("- The model's two short answers (anchor and negative) are used only to filter out negatives whose answer does not change and as an audit trail; " +
		"they do not guarantee that a label is correct. Label correctness rests on the blind LLM review and the human spot check (`human_check.md`).\n")
	fmt.Fprintf(&b, "- Anchors dropped because no hard negative was left: %d\n\n", droppedAnchors)
	b.WriteString("| Category | Anchors | Returned null | Dropped by rules | Kept (tune / test) | Drop reasons |\n|---|---:|---:|---:|---|---|\n")
	for _, r := range reports {
		dropped := 0
		for _, n := range r.Dropped {
			dropped += n
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d (%d / %d) | %s |\n", r.Category, r.Anchors, r.Null, dropped, r.Kept, r.ByCategory["tune"], r.ByCategory["test"], fmtCounts(r.Dropped))
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
