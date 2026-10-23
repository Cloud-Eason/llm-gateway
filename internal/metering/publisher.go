package metering

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Cloud-Eason/llm-gateway/internal/observability"
)

// Publisher sends usage events without ever blocking the request (DESIGN.md §17.3).
type Publisher interface {
	Publish(e Event)
	// Close flushes queued events to Kafka, or to the spool when Kafka cannot take them before ctx's deadline.
	Close(ctx context.Context) error
}

// Nop discards events: metering is disabled when no brokers are configured.
type Nop struct{}

func (Nop) Publish(Event)               {}
func (Nop) Close(context.Context) error { return nil }

// Results of gateway_metering_events_total.
const (
	resultSent              = "sent"
	resultSpooled           = "spooled"
	resultReplayed          = "replayed"
	resultDroppedBufferFull = "dropped_buffer_full"
	resultDroppedSpoolFull  = "dropped_spool_full"
	resultDroppedTooOld     = "dropped_too_old"
)

// spoolReserve is kept out of the flush time on shutdown, for writing what Kafka did not take to the spool.
const spoolReserve = time.Second

type KafkaOptions struct {
	Brokers       []string
	Topic         string
	QueueSize     int           // in-memory queue, events (default 10,000)
	SpoolDir      string        // must be on a volume, one directory per gateway instance
	SpoolMaxBytes int64         // default 1 GiB
	SpoolMaxAge   time.Duration // spooled events older than this are not replayed (default 3 days, §17.6)
	ReplayEvery   time.Duration // how often to try replaying the spool (default 5s)
	// StallTimeout: when records are buffered but Kafka has acknowledged nothing for this long, they are moved to the
	// spool (default 15s). See watchStall.
	StallTimeout time.Duration
	Metrics      *observability.Metrics
	Logger       *slog.Logger
	// ExtraOpts are appended to the client options (tests shorten timeouts).
	ExtraOpts []kgo.Opt
}

// KafkaPublisher queues events in memory, produces them with franz-go's idempotent producer (acks=all), and spools
// what Kafka cannot take to disk.
type KafkaPublisher struct {
	opts   KafkaOptions
	kopts  []kgo.Opt
	client atomic.Pointer[kgo.Client] // replaced when Kafka stalls (watchStall)
	spool  *Spool
	m      *observability.Metrics
	log    *slog.Logger

	mu     sync.RWMutex // guards closed against Publish
	closed bool
	queue  chan []byte

	lastAck    atomic.Int64           // unix nanos when waiting for Kafka last made progress: an acknowledgement, a client replacement, or records buffered after the buffer was empty
	lastAckWhy atomic.Pointer[string] // which of those it was, for the stall log
	retiring   sync.WaitGroup         // stalled clients being closed; their records are still being spooled

	// Diagnostics for the stall log (DESIGN.md §12 item 16): when each record handed to the producer started waiting,
	// and the client's recent events.
	waitMu  sync.Mutex
	waiting map[*kgo.Record]time.Time
	diag    *diagRing

	loopDone   chan struct{}
	stopReplay context.CancelFunc
	replayDone chan struct{}
	stallDone  chan struct{}
}

func NewKafkaPublisher(o KafkaOptions) (*KafkaPublisher, error) {
	if len(o.Brokers) == 0 || o.Topic == "" || o.SpoolDir == "" {
		return nil, errors.New("metering: brokers, topic and spool_dir are required")
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 10_000
	}
	if o.SpoolMaxBytes <= 0 {
		o.SpoolMaxBytes = 1 << 30
	}
	if o.SpoolMaxAge <= 0 {
		o.SpoolMaxAge = 72 * time.Hour
	}
	if o.ReplayEvery <= 0 {
		o.ReplayEvery = 5 * time.Second
	}
	if o.StallTimeout <= 0 {
		o.StallTimeout = 15 * time.Second
	}
	if o.Metrics == nil {
		o.Metrics = observability.NewMetrics()
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	spool, err := OpenSpool(o.SpoolDir, o.SpoolMaxBytes, 16<<20)
	if err != nil {
		return nil, err
	}
	// Idempotent producer (franz-go's default, kept explicit) with acks=all: retries cannot duplicate or reorder a record
	// within a partition. Records are keyed by event_id, so they spread evenly; metering needs no ordering (§17.3).
	diag := &diagRing{}
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.DefaultProduceTopic(o.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(50 * time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.MaxBufferedRecords(10_000),
		kgo.RecordDeliveryTimeout(30 * time.Second),
		kgo.WithLogger(diagLogger{diag}),
		kgo.WithHooks(diagHooks{diag}),
	}, o.ExtraOpts...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		_ = spool.Close()
		return nil, err
	}
	p := &KafkaPublisher{opts: o, kopts: opts, spool: spool, m: o.Metrics, log: o.Logger,
		queue: make(chan []byte, o.QueueSize), loopDone: make(chan struct{}), replayDone: make(chan struct{}), stallDone: make(chan struct{}),
		waiting: make(map[*kgo.Record]time.Time), diag: diag}
	p.client.Store(client)
	p.progress("start")
	p.m.MeteringSpoolBytes.Set(float64(spool.Bytes()))
	p.m.MeteringSpoolLimit.Set(float64(o.SpoolMaxBytes))
	var ctx context.Context
	ctx, p.stopReplay = context.WithCancel(context.Background())
	go p.loop()
	go p.replayLoop(ctx)
	go p.watchStall(ctx)
	return p, nil
}

// Publish never blocks: a full queue drops the event and counts it (§17.3).
func (p *KafkaPublisher) Publish(e Event) {
	b, err := json.Marshal(e)
	if err != nil {
		p.log.Error("metering: cannot encode usage event", slog.String("event_id", e.EventID), slog.Any("err", err))
		return
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		p.dropped(resultDroppedBufferFull, e.EventID)
		return
	}
	select {
	case p.queue <- b:
		p.m.MeteringQueue.Set(float64(len(p.queue)))
	default:
		p.dropped(resultDroppedBufferFull, e.EventID)
	}
}

func (p *KafkaPublisher) dropped(result, eventID string) {
	p.m.MeteringEvents.WithLabelValues(result).Inc()
	p.log.Error("metering: usage event dropped", slog.String("reason", result), slog.String("event_id", eventID))
}

// loop hands queued events to the producer without blocking; what the producer cannot take goes to the spool.
func (p *KafkaPublisher) loop() {
	defer close(p.loopDone)
	for b := range p.queue {
		p.m.MeteringQueue.Set(float64(len(p.queue)))
		cl := p.client.Load()
		if cl.BufferedProduceRecords() == 0 {
			// Nothing was waiting: the wait for an acknowledgement starts now. Without this, the first records after an
			// idle period longer than stall_timeout would look stalled the moment they were buffered.
			p.progress("buffered after empty")
		}
		r := recordOf(b)
		p.waitMu.Lock()
		p.waiting[r] = time.Now()
		p.waitMu.Unlock()
		cl.TryProduce(context.Background(), r, p.onProduced)
	}
}

// progress records that waiting for Kafka made progress, and why.
func (p *KafkaPublisher) progress(why string) {
	p.lastAck.Store(time.Now().UnixNano())
	p.lastAckWhy.Store(&why)
}

// logStall logs a client replacement with what is needed to tell a hung broker from a false alarm: how long since the
// last progress and what it was, how many records are buffered, since when the oldest of them has been waiting, and the
// client's recent events (connections, round trips, franz-go's own log lines).
func (p *KafkaPublisher) logStall(cur *kgo.Client) {
	now := time.Now()
	p.waitMu.Lock()
	n, oldest := len(p.waiting), now
	for _, t := range p.waiting {
		if t.Before(oldest) {
			oldest = t
		}
	}
	p.waitMu.Unlock()
	why := ""
	if w := p.lastAckWhy.Load(); w != nil {
		why = *w
	}
	p.log.Warn("metering: Kafka has not acknowledged events; moving the buffered ones to the spool",
		slog.Duration("since_progress", now.Sub(time.Unix(0, p.lastAck.Load()))), slog.String("last_progress", why),
		slog.Int64("buffered", cur.BufferedProduceRecords()), slog.Int("waiting", n),
		slog.Time("oldest_waiting_since", oldest), slog.Duration("oldest_wait", now.Sub(oldest)),
		slog.Any("recent", p.diag.snapshot()))
}

func recordOf(b []byte) *kgo.Record {
	var key struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(b, &key)
	return &kgo.Record{Key: []byte(key.EventID), Value: b}
}

// onProduced runs when a record is acknowledged or has failed: buffer full (ErrMaxBuffered), delivery timeout after
// retries, or aborted on shutdown. A failed record goes to the spool.
func (p *KafkaPublisher) onProduced(r *kgo.Record, err error) {
	p.waitMu.Lock()
	delete(p.waiting, r)
	p.waitMu.Unlock()
	if err == nil {
		p.progress("ack")
		p.m.MeteringEvents.WithLabelValues(resultSent).Inc()
		return
	}
	p.toSpool(r.Value, err)
}

// watchStall moves buffered records to the spool when Kafka stops acknowledging without refusing connections (a hung
// broker, a network partition). The idempotent producer never fails a record that is in flight without a response — it
// cannot know whether the broker wrote it, so it keeps retrying with the same sequence number — and neither the delivery
// timeout nor AbortBufferedRecords (which waits for a safe point) releases such records while the broker hangs. So the
// stalled client is replaced by a new one (a new producer session) and closed, which fails every record it holds; their
// callbacks write them to the spool. A record the broker did write is then sent twice and deduplicated by event_id (§17.3).
func (p *KafkaPublisher) watchStall(ctx context.Context) {
	defer close(p.stallDone)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		cur := p.client.Load()
		if cur.BufferedProduceRecords() == 0 || time.Since(time.Unix(0, p.lastAck.Load())) < p.opts.StallTimeout {
			continue
		}
		next, err := kgo.NewClient(p.kopts...)
		if err != nil {
			p.log.Error("metering: cannot create a new Kafka client", slog.Any("err", err))
			continue
		}
		p.logStall(cur)
		p.client.Store(next)
		p.m.MeteringStalls.Inc()
		p.progress("client replaced") // the next replacement waits another StallTimeout
		p.retiring.Add(1)
		go func() {
			defer p.retiring.Done()
			cur.Close()
		}()
	}
}

func (p *KafkaPublisher) toSpool(b []byte, cause error) {
	if err := p.spool.Append(b); err != nil {
		p.dropped(resultDroppedSpoolFull, string(recordOf(b).Key))
		if !errors.Is(err, ErrSpoolFull) {
			p.log.Error("metering: spool write failed", slog.Any("err", err))
		}
		return
	}
	p.m.MeteringEvents.WithLabelValues(resultSpooled).Inc()
	p.m.MeteringSpoolBytes.Set(float64(p.spool.Bytes()))
	p.log.Debug("metering: event spooled", slog.Any("cause", cause))
}

// replayLoop periodically sends spooled events back to Kafka, oldest segment first.
func (p *KafkaPublisher) replayLoop(ctx context.Context) {
	defer close(p.replayDone)
	t := time.NewTicker(p.opts.ReplayEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if p.spool.Bytes() == 0 {
				continue
			}
			if err := p.replay(ctx); err != nil && ctx.Err() == nil {
				p.log.Warn("metering: spool replay paused, Kafka still unavailable", slog.Any("err", err))
			}
		}
	}
}

// replay sends every sealed segment; a segment is deleted only after all its records are acknowledged. A crash midway
// re-sends records that were already acknowledged; the consumer drops them by event_id (§17.4).
func (p *KafkaPublisher) replay(ctx context.Context) error {
	segs, err := p.spool.Sealed()
	if err != nil {
		return err
	}
	for _, seg := range segs {
		var batch []*kgo.Record
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			if err := p.client.Load().ProduceSync(ctx, batch...).FirstErr(); err != nil {
				return err
			}
			p.m.MeteringEvents.WithLabelValues(resultReplayed).Add(float64(len(batch)))
			batch = batch[:0]
			return nil
		}
		err := p.spool.Read(seg, func(b []byte) error {
			if day, old := p.tooOld(b); old {
				p.m.MeteringEvents.WithLabelValues(resultDroppedTooOld).Inc()
				return p.spool.Reject(b, day)
			}
			batch = append(batch, recordOf(b))
			if len(batch) == 500 {
				return flush()
			}
			return nil
		})
		if err == nil {
			err = flush()
		}
		if err != nil {
			return err
		}
		if err := p.spool.Remove(seg); err != nil {
			return err
		}
		p.m.MeteringSpoolBytes.Set(float64(p.spool.Bytes()))
	}
	return nil
}

// tooOld reports whether a spooled event is past spool_max_age: replaying it could double count once its dedup
// partition is gone (§17.6). Undecodable records are passed on; the consumer rejects them visibly.
func (p *KafkaPublisher) tooOld(b []byte) (time.Time, bool) {
	var e struct {
		TS time.Time `json:"ts"`
	}
	if json.Unmarshal(b, &e) != nil || e.TS.IsZero() {
		return time.Time{}, false
	}
	return e.TS.UTC(), time.Since(e.TS) > p.opts.SpoolMaxAge
}

// Close stops accepting events, sends the queue to Kafka and waits for acknowledgements until ctx's deadline minus a
// one-second reserve; whatever is still unacknowledged is written to the spool (§17.3).
func (p *KafkaPublisher) Close(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.queue)
	p.mu.Unlock()

	p.stopReplay()
	<-p.replayDone
	<-p.stallDone
	<-p.loopDone // every queued event is now in the producer or the spool

	flushCtx := ctx
	if dl, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		flushCtx, cancel = context.WithDeadline(ctx, dl.Add(-spoolReserve))
		defer cancel()
	}
	client := p.client.Load()
	if err := client.Flush(flushCtx); err != nil {
		p.log.Warn("metering: Kafka did not acknowledge every event before shutdown; spooling the rest",
			slog.Int64("buffered", client.BufferedProduceRecords()))
	}
	// Closing fails whatever is still buffered or in flight; each failed record's callback writes it to the spool. A record
	// that reached Kafka but whose acknowledgement was lost is then sent twice, and deduplicated by event_id.
	client.Close()
	p.retiring.Wait()
	p.m.MeteringSpoolBytes.Set(float64(p.spool.Bytes()))
	return p.spool.Close()
}
