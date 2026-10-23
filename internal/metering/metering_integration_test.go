//go:build integration

package metering_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Cloud-Eason/llm-gateway/internal/metering"
	"github.com/Cloud-Eason/llm-gateway/internal/observability"
	"github.com/Cloud-Eason/llm-gateway/internal/store"
	"github.com/Cloud-Eason/llm-gateway/internal/testinfra"
)

var (
	env   *testinfra.Env
	kafka *testinfra.Kafka
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	k, err := testinfra.StartKafka(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "testinfra: start kafka:", err)
		k.Close()
		os.Exit(1)
	}
	kafka = k
	code := testinfra.Main(m, &env)
	k.Close()
	os.Exit(code)
}

// fastFail makes a paused broker show up as failed deliveries within seconds instead of the production 30s.
var fastFail = []kgo.Opt{kgo.RecordDeliveryTimeout(3 * time.Second), kgo.ProduceRequestTimeout(2 * time.Second), kgo.RequestTimeoutOverhead(2 * time.Second)}

type pipeline struct {
	t      *testing.T
	st     *store.Store
	topic  string
	group  string
	tenant string
	keys   []string
	logger *slog.Logger // the publisher's; nil for the default
}

// logBuf collects log output from several goroutines.
type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()
	st := env.NewStore(t)
	ctx := context.Background()
	tenant, err := st.CreateTenant(ctx, store.Actor{Name: "test"}, "acme")
	if err != nil {
		t.Fatal(err)
	}
	p := &pipeline{t: t, st: st, tenant: tenant.ID, topic: "usage-" + metering.NewEventID()[:8], group: "metering-" + metering.NewEventID()[:8]}
	for i := 0; i < 3; i++ {
		k, err := st.CreateKey(ctx, store.Actor{Name: "test"}, store.NewKey{TenantID: tenant.ID, Name: fmt.Sprint("k", i),
			Hash: []byte(strings.Repeat(strconv.Itoa(i), 32)), Prefix: "sk-gw-test", AllowedModels: []string{"*"}, RPMLimit: 60, TPMLimit: 1000})
		if err != nil {
			t.Fatal(err)
		}
		p.keys = append(p.keys, k.ID)
	}
	// Create the topic first, as cmd/metering does at startup; a gateway publishing to a missing topic spools its events.
	c, err := metering.NewConsumer(metering.ConsumerOptions{Brokers: kafka.Brokers, Topic: p.topic, Group: p.group, Partitions: 3, Ledger: st})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.EnsureTopic(ctx); err != nil {
		t.Fatal(err)
	}
	return p
}

// event i: 10 prompt and 5 completion tokens, spread over three keys.
func (p *pipeline) event(i int) metering.Event {
	return metering.Event{SchemaVersion: metering.SchemaVersion, EventID: metering.NewEventID(), TS: time.Now().UTC(),
		TenantID: p.tenant, APIKeyID: p.keys[i%len(p.keys)], Model: "chat", Status: 200, Provider: "deepseek", UpstreamModel: "deepseek-chat",
		Usage: metering.Usage{Prompt: 10, Completion: 5, Source: metering.UsageReported},
		Price: metering.Price{InputCacheMiss: 0.28, Output: 1.1},
		Attempts: []metering.Attempt{{Provider: "deepseek", UpstreamModel: "deepseek-chat", KeyID: "k0", Outcome: "ok",
			Usage: metering.Usage{Prompt: 10, Completion: 5, Source: metering.UsageReported}, Price: metering.Price{InputCacheMiss: 0.28, Output: 1.1}}}}
}

func (p *pipeline) publisher(spoolDir string, m *observability.Metrics, extra ...kgo.Opt) *metering.KafkaPublisher {
	p.t.Helper()
	pub, err := metering.NewKafkaPublisher(metering.KafkaOptions{Brokers: kafka.Brokers, Topic: p.topic, SpoolDir: spoolDir,
		ReplayEvery: 300 * time.Millisecond, StallTimeout: 2 * time.Second, Metrics: m, Logger: p.logger, ExtraOpts: extra})
	if err != nil {
		p.t.Fatal(err)
	}
	return pub
}

func (p *pipeline) consumer(m *metering.ConsumerMetrics, afterApply func() error) *metering.Consumer {
	p.t.Helper()
	c, err := metering.NewConsumer(metering.ConsumerOptions{Brokers: kafka.Brokers, Topic: p.topic, Group: p.group,
		Partitions: 3, Ledger: p.st, Metrics: m, AfterApply: afterApply})
	if err != nil {
		p.t.Fatal(err)
	}
	if err := c.EnsureTopic(context.Background()); err != nil {
		p.t.Fatal(err)
	}
	return c
}

// run consumes in the background until stopped; it returns Run's error.
func run(c *metering.Consumer) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	return func() error {
		cancel()
		err := <-done
		c.Close()
		return err
	}
}

type totals struct{ requests, prompt, completion, processed int64 }

func (p *pipeline) totals() totals {
	p.t.Helper()
	var t totals
	err := p.st.Pool().QueryRow(context.Background(), `
		SELECT coalesce(sum(request_count), 0), coalesce(sum(prompt_tokens), 0), coalesce(sum(completion_tokens), 0),
		       (SELECT count(*) FROM processed_events) FROM usage_daily`).Scan(&t.requests, &t.prompt, &t.completion, &t.processed)
	if err != nil {
		p.t.Fatal(err)
	}
	return t
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (p *pipeline) wantCounted(n int64) {
	p.t.Helper()
	want := totals{requests: n, prompt: 10 * n, completion: 5 * n, processed: n}
	waitFor(p.t, 30*time.Second, fmt.Sprintf("%d events in usage_daily", n), func() bool { return p.totals().requests >= n })
	time.Sleep(time.Second) // anything counted twice would show up now
	if got := p.totals(); got != want {
		p.t.Fatalf("ledger totals %+v, want %+v", got, want)
	}
}

// Kafka becomes unreachable while the gateway keeps publishing: events go to the spool and are replayed once Kafka is
// back. Nothing is lost and nothing is counted twice, also when a spooled segment is sent a second time (§17.8).
func TestKafkaOutageAndRecovery(t *testing.T) {
	p := newPipeline(t)
	m := observability.NewMetrics()
	var logs logBuf
	p.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	pub := p.publisher(t.TempDir(), m, fastFail...)
	defer pub.Close(context.Background())
	stop := run(p.consumer(nil, nil))
	defer stop()

	for i := 0; i < 50; i++ {
		pub.Publish(p.event(i))
	}
	waitFor(t, 20*time.Second, "50 events sent", func() bool { return testutil.ToFloat64(m.MeteringEvents.WithLabelValues("sent")) == 50 })

	ctx := context.Background()
	if err := kafka.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	paused := true
	defer func() {
		if paused {
			_ = kafka.Unpause(ctx)
		}
	}()
	var outage []metering.Event
	for i := 0; i < 300; i++ {
		e := p.event(i)
		outage = append(outage, e)
		pub.Publish(e)
	}
	// A paused broker accepts connections but never answers: the stall watchdog must move the events to disk.
	waitFor(t, 30*time.Second, "300 events spooled", func() bool { return testutil.ToFloat64(m.MeteringEvents.WithLabelValues("spooled")) == 300 })
	if testutil.ToFloat64(m.MeteringSpoolBytes) == 0 {
		t.Fatal("spool size gauge is 0 while events are spooled")
	}
	if testutil.ToFloat64(m.MeteringStalls) < 1 {
		t.Fatal("the stall watchdog moved the events but gateway_metering_stalls_total did not count it")
	}
	// The stall log tells a hung broker from a false alarm (§12 item 16): the records waited the whole stall timeout.
	var stall struct {
		Msg          string   `json:"msg"`
		LastProgress string   `json:"last_progress"`
		Waiting      int      `json:"waiting"`
		OldestWait   int64    `json:"oldest_wait"`
		Recent       []string `json:"recent"`
	}
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "has not acknowledged") {
			if err := json.Unmarshal([]byte(line), &stall); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if stall.Msg == "" || stall.LastProgress == "" || stall.Waiting == 0 || time.Duration(stall.OldestWait) < 2*time.Second || len(stall.Recent) == 0 {
		t.Fatalf("stall log lacks its diagnostics: %+v", stall)
	}

	if err := kafka.Unpause(ctx); err != nil {
		t.Fatal(err)
	}
	paused = false
	waitFor(t, 60*time.Second, "spool replayed", func() bool {
		return testutil.ToFloat64(m.MeteringEvents.WithLabelValues("replayed")) == 300 && testutil.ToFloat64(m.MeteringSpoolBytes) == 0
	})
	p.wantCounted(350)

	// A replayer that crashed mid-segment sends acknowledged records again: the ledger must not change.
	cl, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.DefaultProduceTopic(p.topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var again []*kgo.Record
	for _, e := range outage[:100] {
		b, _ := json.Marshal(e)
		again = append(again, &kgo.Record{Key: []byte(e.EventID), Value: b})
	}
	if err := cl.ProduceSync(ctx, again...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	p.wantCounted(350)
	if n := testutil.ToFloat64(m.MeteringEvents.WithLabelValues("dropped_spool_full")) + testutil.ToFloat64(m.MeteringEvents.WithLabelValues("dropped_buffer_full")); n != 0 {
		t.Fatalf("%v events dropped", n)
	}
}

// The consumer dies after its transaction commits but before the offsets do; a new consumer in the group gets the same
// batch again and must add nothing (§17.4, §17.8).
func TestConsumerRestartBeforeOffsetCommit(t *testing.T) {
	p := newPipeline(t)
	pub := p.publisher(t.TempDir(), nil)
	for i := 0; i < 120; i++ {
		pub.Publish(p.event(i))
	}
	if err := pub.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	crashed := metering.NewConsumerMetrics(nil)
	first := p.consumer(crashed, func() error { return errors.New("killed after the transaction") })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := first.Run(ctx); err == nil {
		t.Fatal("the crashing consumer must stop with an error")
	}
	first.Close()
	counted := testutil.ToFloat64(crashed.Events.WithLabelValues("new"))
	if counted == 0 {
		t.Fatal("the first consumer counted nothing before crashing")
	}

	restarted := metering.NewConsumerMetrics(nil)
	stop := run(p.consumer(restarted, nil))
	defer stop()
	p.wantCounted(120)
	if dup := testutil.ToFloat64(restarted.Events.WithLabelValues("duplicate")); dup != counted {
		t.Fatalf("redelivered duplicates = %v, want the %v events the crashed consumer had counted", dup, counted)
	}
}

// Shutdown with events still queued and Kafka unreachable: Close returns within its deadline, every event is in the
// spool, and a restarted gateway (a new publisher on the same directory) delivers them once (§17.3).
func TestShutdownSpoolsQueuedEvents(t *testing.T) {
	p := newPipeline(t)
	dir := t.TempDir()
	ctx := context.Background()
	pub := p.publisher(dir, nil, fastFail...)
	if err := kafka.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		pub.Publish(p.event(i))
	}
	start := time.Now()
	closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := pub.Close(closeCtx)
	cancel()
	took := time.Since(start)
	if uerr := kafka.Unpause(ctx); uerr != nil {
		t.Fatal(uerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if took > 4*time.Second {
		t.Fatalf("Close took %s with a 3s deadline", took)
	}
	if n := spooledRecords(t, dir); n != 1000 {
		t.Fatalf("spool holds %d events after shutdown, want 1000", n)
	}

	m := observability.NewMetrics()
	restarted := p.publisher(dir, m)
	defer restarted.Close(ctx)
	stop := run(p.consumer(nil, nil))
	defer stop()
	waitFor(t, 60*time.Second, "spool replayed", func() bool { return testutil.ToFloat64(m.MeteringEvents.WithLabelValues("replayed")) == 1000 })
	p.wantCounted(1000)
}

// With Kafka up, Close delivers everything still queued.
func TestShutdownFlushesQueuedEvents(t *testing.T) {
	p := newPipeline(t)
	m := observability.NewMetrics()
	pub := p.publisher(t.TempDir(), m)
	for i := 0; i < 1000; i++ {
		pub.Publish(p.event(i))
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second) // generous: Kafka may still be catching up after the outage tests
	defer cancel()
	if err := pub.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	if sent := testutil.ToFloat64(m.MeteringEvents.WithLabelValues("sent")); sent != 1000 {
		t.Fatalf("sent %v of 1000 queued events", sent)
	}
	stop := run(p.consumer(nil, nil))
	defer stop()
	p.wantCounted(1000)
}

func spooledRecords(t *testing.T, dir string) int {
	t.Helper()
	segs, _ := filepath.Glob(filepath.Join(dir, "seg-*.jsonl"))
	n := 0
	for _, s := range segs {
		f, err := os.Open(s)
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if len(sc.Bytes()) > 0 {
				n++
			}
		}
		f.Close()
	}
	return n
}

// Records that cannot be counted are kept in metering_rejected and do not block the partition (§17.4).
func TestRejectedRecords(t *testing.T) {
	p := newPipeline(t)
	stop := run(p.consumer(nil, nil))
	defer stop()
	old := p.event(0)
	old.TS = time.Now().AddDate(0, 0, -10)
	b, _ := json.Marshal(old)
	good := p.event(1)
	gb, _ := json.Marshal(good)
	cl, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...), kgo.DefaultProduceTopic(p.topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(context.Background(), &kgo.Record{Value: []byte("not json")}, &kgo.Record{Value: b}, &kgo.Record{Value: gb}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	p.wantCounted(1)
	var reasons []string
	rows, err := p.st.Pool().Query(context.Background(), `SELECT split_part(reason, ':', 1) FROM metering_rejected ORDER BY reason`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var r string
		_ = rows.Scan(&r)
		reasons = append(reasons, r)
	}
	if strings.Join(reasons, ",") != "outside_dedup_window,undecodable" {
		t.Fatalf("rejected reasons %v", reasons)
	}
}

// A topic whose retention breaks §17.6 stops the consumer at startup.
func TestStartupRefusesUnsafeRetention(t *testing.T) {
	p := newPipeline(t)
	p.topic += "-week"
	cl, err := kgo.NewClient(kgo.SeedBrokers(kafka.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	week := strconv.FormatInt((7 * 24 * time.Hour).Milliseconds(), 10)
	if _, err := kadm.NewClient(cl).CreateTopic(context.Background(), 1, -1, map[string]*string{"retention.ms": &week}, p.topic); err != nil {
		t.Fatal(err)
	}
	c, err := metering.NewConsumer(metering.ConsumerOptions{Brokers: kafka.Brokers, Topic: p.topic, Group: p.group, Ledger: p.st})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var re *metering.RetentionError
	if err := c.EnsureTopic(context.Background()); !errors.As(err, &re) {
		t.Fatalf("EnsureTopic = %v, want a RetentionError", err)
	}
}

// Idle periods longer than the stall timeout are not stalls: the first events after them must not make the watchdog
// replace the client (a false trigger found in the Phase 8 wiring run).
func TestNoStallAfterIdle(t *testing.T) {
	p := newPipeline(t)
	m := observability.NewMetrics()
	// StallTimeout 2s; a 1.5s linger keeps each burst buffered long enough for the once-a-second watchdog to see it.
	pub := p.publisher(t.TempDir(), m, kgo.ProducerLinger(1500*time.Millisecond))
	defer pub.Close(context.Background())
	for round := 0; round < 3; round++ {
		for i := 0; i < 5; i++ {
			pub.Publish(p.event(i))
		}
		time.Sleep(4 * time.Second) // idle for twice the stall timeout
	}
	if n := testutil.ToFloat64(m.MeteringStalls); n != 0 {
		t.Fatalf("the watchdog fired %v times on a healthy Kafka after idle periods", n)
	}
	if sent := testutil.ToFloat64(m.MeteringEvents.WithLabelValues("sent")); sent != 15 {
		t.Fatalf("sent %v of 15 events", sent)
	}
}

// The same after idle periods long enough for the client to close its idle broker connections (ConnIdleTimeout, 20s by
// default): the first records after each one wait for a reconnect.
func TestNoStallAfterIdleReconnect(t *testing.T) {
	p := newPipeline(t)
	m := observability.NewMetrics()
	pub := p.publisher(t.TempDir(), m, kgo.ProducerLinger(1500*time.Millisecond), kgo.ConnIdleTimeout(500*time.Millisecond))
	defer pub.Close(context.Background())
	for round := 0; round < 3; round++ {
		for i := 0; i < 5; i++ {
			pub.Publish(p.event(round*5 + i))
		}
		time.Sleep(4 * time.Second)
	}
	if n := testutil.ToFloat64(m.MeteringStalls); n != 0 {
		t.Fatalf("the watchdog fired %v times on a healthy Kafka after idle reconnects", n)
	}
	if sent := testutil.ToFloat64(m.MeteringEvents.WithLabelValues("sent")); sent != 15 {
		t.Fatalf("sent %v of 15 events", sent)
	}
}
