package metering

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func validEvent() Event {
	return Event{SchemaVersion: SchemaVersion, EventID: NewEventID(), TS: time.Date(2026, 10, 22, 23, 59, 59, 0, time.UTC),
		TenantID: NewEventID(), APIKeyID: NewEventID(), Model: "chat", Status: 200,
		Usage: Usage{Prompt: 1000, CachedPrompt: 400, Completion: 500, Source: UsageReported},
		Price: Price{InputCacheHit: 0.07, InputCacheMiss: 0.28, Output: 1.1}}
}

func TestEventIDsAreUniqueUUIDs(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 1000; i++ {
		id := NewEventID()
		if !validUUID(id) || id[14] != '4' || seen[id] {
			t.Fatalf("bad or repeated id %q", id)
		}
		seen[id] = true
	}
}

func TestCostAndDay(t *testing.T) {
	e := validEvent()
	// 400 × 0.07 + 600 × 0.28 + 500 × 1.1 = 746 per million tokens
	if c := Cost(e.Usage, e.Price); math.Abs(c-0.000746) > 1e-12 {
		t.Errorf("cost = %v, want 0.000746", c)
	}
	// The day is the UTC date, whatever the time zone the timestamp was written in (§17.2, same as daily quotas).
	e.TS = time.Date(2026, 10, 23, 7, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	if d := e.Day(); !d.Equal(time.Date(2026, 10, 22, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("day = %v, want 2026-10-22 UTC", d)
	}
}

func TestValidate(t *testing.T) {
	for name, mutate := range map[string]func(*Event){
		"schema":      func(e *Event) { e.SchemaVersion = 2 },
		"event id":    func(e *Event) { e.EventID = "req-1" },
		"ts":          func(e *Event) { e.TS = time.Time{} },
		"key":         func(e *Event) { e.APIKeyID = "" },
		"model":       func(e *Event) { e.Model = "" },
		"negative":    func(e *Event) { e.Usage.Completion = -1 },
		"cached>all":  func(e *Event) { e.Usage.CachedPrompt = 2000 },
		"attempt neg": func(e *Event) { e.Attempts = []Attempt{{Usage: Usage{Prompt: -5}}} },
	} {
		e := validEvent()
		mutate(&e)
		if e.Validate() == nil {
			t.Errorf("%s: invalid event accepted", name)
		}
	}
	if e := validEvent(); e.Validate() != nil {
		t.Errorf("valid event rejected: %v", e.Validate())
	}
}

func TestDecodeRejectsWhatCannotBeCounted(t *testing.T) {
	today := time.Date(2026, 10, 22, 0, 0, 0, 0, time.UTC)
	oldest, latest := today.AddDate(0, 0, -6), today.AddDate(0, 0, 3)
	enc := func(e Event) []byte { b, _ := json.Marshal(e); return b }

	e := validEvent()
	e.Cache, e.Status = CacheSemantic, 200
	m, reason := decode(enc(e), oldest, latest)
	if reason != "" || !m.CacheHit || m.Failed || m.Usage.Prompt != 1000 || m.Price.Output != 1.1 {
		t.Fatalf("decode = %+v, %q", m, reason)
	}
	old := validEvent()
	old.TS = oldest.Add(-time.Second)
	late := validEvent()
	late.TS = latest.Add(24*time.Hour + time.Second)
	for name, b := range map[string][]byte{
		"undecodable":          []byte("{"),
		"invalid":              enc(Event{SchemaVersion: SchemaVersion}),
		"outside_dedup_window": enc(old),
		"too far ahead":        enc(late),
	} {
		if _, reason := decode(b, oldest, latest); reason == "" {
			t.Errorf("%s: record accepted", name)
		}
	}
}

func TestCheckRetention(t *testing.T) {
	day := 24 * time.Hour
	if err := CheckRetention(3*day, 3*day, 7*day); err != nil {
		t.Errorf("3 + 3 < 7 must pass: %v", err)
	}
	for _, r := range []time.Duration{4 * day, 7 * day, -1} { // -1: unlimited retention
		if CheckRetention(r, 3*day, 7*day) == nil {
			t.Errorf("retention %s + 3 days with a 7-day dedup window must be refused", r)
		}
	}
}

func TestSpool(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenSpool(dir, 1000, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSpool(dir, 1000, 100); err == nil {
		t.Fatal("a second process must not open the same spool directory")
	}
	var written []string
	for i := 0; ; i++ {
		rec := fmt.Sprintf(`{"n":%02d,"pad":"%s"}`, i, strings.Repeat("x", 20))
		err := s.Append([]byte(rec))
		if errors.Is(err, ErrSpoolFull) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		written = append(written, rec)
	}
	if s.Bytes() > 1000 || len(written) < 20 {
		t.Fatalf("spool holds %d bytes in %d records, cap 1000", s.Bytes(), len(written))
	}
	segs, err := s.Sealed()
	if err != nil || len(segs) < 2 {
		t.Fatalf("segments %v (%v): small segments must rotate", segs, err)
	}
	var read []string
	for _, seg := range segs {
		if err := s.Read(seg, func(b []byte) error { read = append(read, string(b)); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(read, "\n") != strings.Join(written, "\n") {
		t.Fatal("records must replay in the order they were written")
	}
	if err := s.Remove(segs[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Append([]byte(`{"n":"after"}`)); err != nil {
		t.Fatalf("removing a replayed segment must free space: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopening (a restarted gateway) finds what is left.
	s2, err := OpenSpool(dir, 1000, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.Bytes() == 0 {
		t.Fatal("a reopened spool must see the segments left by the previous process")
	}
}
