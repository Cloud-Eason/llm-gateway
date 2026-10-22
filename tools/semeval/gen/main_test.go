package main

import "testing"

func TestWordJaccard(t *testing.T) {
	a := "How long is the train ride from Boston to New York?"
	if j := wordJaccard(a, "How long is the train ride from Boston to Philadelphia?"); j < minHardJaccard {
		t.Errorf("entity swap = %.2f, want hard", j)
	}
	if j := wordJaccard("Best laptop for programming under $800?", "Best laptop for programming under $2,000?"); j < minHardJaccard {
		t.Errorf("number swap = %.2f, want hard", j)
	}
	if j := wordJaccard(a, "What is the cheapest way to get to Philadelphia?"); j >= minHardJaccard {
		t.Errorf("unrelated rewrite = %.2f, want not hard", j)
	}
}

func TestNumberSwapped(t *testing.T) {
	a := "How much does a 7-day car rental in Denver cost for a family of 4?"
	for b, want := range map[string]bool{
		"How much does a 3-day car rental in Denver cost for a family of 4?":             true,
		"How much does a 7-day car rental in Denver cost for a family of 4 with 2 dogs?": false,
		"How much does a 7-day car rental in Phoenix cost for a family of 4?":            false,
	} {
		if got := numberSwapped(a, b); got != want {
			t.Errorf("numberSwapped(%q) = %v, want %v", b, got, want)
		}
	}
}

func TestValidate(t *testing.T) {
	in := map[string][]Anchor{"travel and transportation": {
		{
			Text:        "How long is the train ride from Boston to New York?",
			Paraphrases: []string{"how long is the train ride from Boston to New York", "What is the travel time by train from Boston to New York?"},
			HardNegatives: []HardNeg{
				{Category: "entity", Text: "How long is the train ride from Boston to Philadelphia?"},
				{Category: "entity", Text: "How long is the train ride from Boston to Chicago?"},
				{Category: "time_unit", Text: "What is the cheapest way to get to Philadelphia?"},
				{Category: "weather", Text: "How cold is the train ride from Boston to New York?"},
			},
		},
		{Text: "How long is the train ride from Boston to New York?", Paraphrases: []string{"x y z w"}},
	}}
	r, out := validate(in, map[string]bool{})
	if len(out) != 1 || r.DroppedAnchor["duplicate"] != 1 {
		t.Fatalf("kept %d anchors, report %+v", len(out), r)
	}
	a := out[0]
	if len(a.Paraphrases) != 1 || a.Paraphrases[0] != "What is the travel time by train from Boston to New York?" {
		t.Errorf("paraphrases = %q (a case/punctuation-only change is not a paraphrase)", a.Paraphrases)
	}
	if len(a.HardNegatives) != 1 || a.HardNegatives[0].Category != "entity" || r.NotHard != 1 ||
		r.DroppedNegative["unknown category"] != 1 || r.DroppedNegative["second negative of the same category"] != 1 {
		t.Errorf("negatives = %+v, report %+v", a.HardNegatives, r)
	}
	if a.Split != "tune" || a.Lang != "en" || a.ID != "t00-00" {
		t.Errorf("anchor = %+v", a)
	}
}

func TestCheckRegen(t *testing.T) {
	anchor := "How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04?"
	seen := map[string]bool{}
	for text, want := range map[string]string{
		"How do I set the JVM heap size to 4 GB for a Tomcat service on Ubuntu 22.04?":             "",
		"How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04 for 30 days?": "added or removed words (length differs by more than 2 words)",
		"How do I set the JVM heap size to 2 GB for a Tomcat service on Ubuntu 22.04 daily?":       "nothing replaced (only words added)",
	} {
		hn := HardNeg{Category: "time_unit", Text: text, Answer: "Set -Xmx4g in setenv.sh"}
		if got := checkRegen(anchor, "Set -Xmx2g in setenv.sh", hn, seen); got != want {
			t.Errorf("%q: got %q, want %q", text, got, want)
		}
	}
	hn := HardNeg{Category: "number", Text: "How do I set the JVM heap size to 4 GB for a Tomcat service on Ubuntu 22.04?", Answer: "Set -Xmx2g in setenv.sh."}
	if got := checkRegen(anchor, "set -Xmx2g in setenv.sh", hn, seen); got != "same answer as the anchor" {
		t.Errorf("same answer: got %q", got)
	}
}

func TestParseRegenMergesObjects(t *testing.T) {
	items, err := parseRegen([]byte(`{"items":[{"id":"a","anchor_answer":"x","negative":null}]}
{"items":[{"id":"b","anchor_answer":"y","negative":{"text":"t","answer":"z"}}]}`))
	if err != nil || len(items) != 2 || items[1].Negative.Text != "t" {
		t.Fatalf("items = %+v, err = %v", items, err)
	}
	if _, err := parseRegen([]byte(`{"items":[]}`)); err == nil {
		t.Fatal("empty response should be an error")
	}
}
