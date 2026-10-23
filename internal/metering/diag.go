package metering

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// diagRing keeps the client's recent events — franz-go's info-level log lines, broker connects and disconnects, produce
// and metadata round trips — so that a stall can be logged with what led up to it (DESIGN.md §12 item 16). Nothing is
// logged until then.
type diagRing struct {
	mu   sync.Mutex
	buf  [64]string
	next int
	full bool
}

func (r *diagRing) add(format string, args ...any) {
	line := time.Now().UTC().Format("15:04:05.000 ") + fmt.Sprintf(format, args...)
	r.mu.Lock()
	r.buf[r.next] = line
	r.next = (r.next + 1) % len(r.buf)
	r.full = r.full || r.next == 0
	r.mu.Unlock()
}

// snapshot returns the events oldest first.
func (r *diagRing) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.full {
		return append([]string(nil), r.buf[:r.next]...)
	}
	return append(append([]string(nil), r.buf[r.next:]...), r.buf[:r.next]...)
}

// diagLogger receives franz-go's log lines at info level and above.
type diagLogger struct{ r *diagRing }

func (l diagLogger) Level() kgo.LogLevel { return kgo.LogLevelInfo }

func (l diagLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	var b strings.Builder
	b.WriteString(level.String() + " " + msg)
	for i := 0; i+1 < len(keyvals); i += 2 {
		fmt.Fprintf(&b, " %v=%v", keyvals[i], keyvals[i+1])
	}
	l.r.add("%s", b.String())
}

// diagHooks records broker connections and the produce (key 0) and metadata (key 3) round trips.
type diagHooks struct{ r *diagRing }

var (
	_ kgo.HookBrokerConnect    = diagHooks{}
	_ kgo.HookBrokerDisconnect = diagHooks{}
	_ kgo.HookBrokerE2E        = diagHooks{}
)

func (h diagHooks) OnBrokerConnect(meta kgo.BrokerMetadata, dial time.Duration, _ net.Conn, err error) {
	h.r.add("connect broker=%d dial=%v err=%v", meta.NodeID, dial.Round(time.Microsecond), err)
}

func (h diagHooks) OnBrokerDisconnect(meta kgo.BrokerMetadata, _ net.Conn) {
	h.r.add("disconnect broker=%d", meta.NodeID)
}

func (h diagHooks) OnBrokerE2E(meta kgo.BrokerMetadata, key int16, e kgo.BrokerE2E) {
	if key != 0 && key != 3 && e.Err() == nil {
		return
	}
	h.r.add("request key=%d broker=%d write_wait=%v e2e=%v err=%v", key, meta.NodeID, e.WriteWait.Round(time.Microsecond),
		e.DurationE2E().Round(time.Microsecond), e.Err())
}
