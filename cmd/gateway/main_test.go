package main

import (
	"testing"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/config"
)

// The metering publisher shares the shutdown timeout that began at the signal (DESIGN.md §17.3).
func TestShutdownDeadline(t *testing.T) {
	sc := config.ServerConfig{ShutdownTimeout: 10 * time.Second, DrainDelay: 2 * time.Second}
	sig := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		signaled *time.Time
		now      time.Time
		want     time.Time
	}{
		{"what is left after the HTTP shutdown", &sig, sig.Add(5 * time.Second), sig.Add(12 * time.Second)},
		{"HTTP used it all: still time to spool", &sig, sig.Add(12 * time.Second), sig.Add(13500 * time.Millisecond)},
		{"no signal (server failed): a full timeout", nil, sig, sig.Add(10 * time.Second)},
	} {
		if got := shutdownDeadline(tc.signaled, sc, tc.now); !got.Equal(tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
