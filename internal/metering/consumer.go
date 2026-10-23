package metering

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Cloud-Eason/llm-gateway/internal/store"
)

// Ledger is the PostgreSQL side of the consumer (implemented by *store.Store).
type Ledger interface {
	ApplyUsage(ctx context.Context, events []store.MeteredEvent, rejected []store.RejectedRecord) (int, error)
	EnsureDedupPartitions(ctx context.Context, from, to time.Time) error
	DropDedupPartitionsBefore(ctx context.Context, day time.Time) ([]string, error)
}

type ConsumerOptions struct {
	Brokers []string
	Topic   string
	Group   string
	// Partitions and Retention are used when the topic has to be created (defaults 6 and 3 days).
	Partitions int32
	Retention  time.Duration
	// DedupRetention is how many days of processed_events are kept (default 7); SpoolMaxAge is the gateways' setting
	// (default 3 days). Startup fails unless the topic's retention + SpoolMaxAge < DedupRetention (§17.6).
	DedupRetention time.Duration
	SpoolMaxAge    time.Duration
	BatchSize      int // records per transaction, at most (default 500)
	Ledger         Ledger
	Metrics        *ConsumerMetrics
	Logger         *slog.Logger
	ExtraOpts      []kgo.Opt
	// AfterApply runs after a batch's transaction has committed and before its offsets are committed (tests inject crashes).
	AfterApply func() error
}

// aheadDays: partitions are created this many days ahead; events dated later than that are rejected (clock skew).
const aheadDays = 3

// ConsumerMetrics are exposed by cmd/metering on its own port.
type ConsumerMetrics struct {
	Events     *prometheus.CounterVec // metering_events_total{result=new|duplicate|rejected}
	Batch      prometheus.Histogram   // metering_batch_seconds
	Lag        prometheus.Gauge       // metering_consumer_lag
	LastCommit prometheus.Gauge       // metering_last_commit_timestamp_seconds
}

func NewConsumerMetrics(reg prometheus.Registerer) *ConsumerMetrics {
	m := &ConsumerMetrics{
		Events: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "metering_events_total",
			Help: "Consumed usage events by result: new (counted), duplicate (already counted), rejected (stored in metering_rejected)."}, []string{"result"}),
		Batch: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "metering_batch_seconds",
			Help: "Time to apply one batch to the ledger, transaction included.", Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}}),
		Lag: prometheus.NewGauge(prometheus.GaugeOpts{Name: "metering_consumer_lag",
			Help: "Records in the usage topic not yet committed by the metering group."}),
		LastCommit: prometheus.NewGauge(prometheus.GaugeOpts{Name: "metering_last_commit_timestamp_seconds",
			Help: "Unix time of the last offset commit."}),
	}
	if reg != nil {
		reg.MustRegister(m.Events, m.Batch, m.Lag, m.LastCommit)
	}
	return m
}

// Consumer adds usage events to the ledger: one PostgreSQL transaction per batch, offsets committed after it (DESIGN.md §17.4).
type Consumer struct {
	o      ConsumerOptions
	client *kgo.Client
	admin  *kadm.Client
	log    *slog.Logger
	m      *ConsumerMetrics
}

func NewConsumer(o ConsumerOptions) (*Consumer, error) {
	if len(o.Brokers) == 0 || o.Topic == "" || o.Group == "" || o.Ledger == nil {
		return nil, errors.New("metering: brokers, topic, group and ledger are required")
	}
	if o.Partitions <= 0 {
		o.Partitions = 6
	}
	if o.Retention <= 0 {
		o.Retention = 72 * time.Hour
	}
	if o.DedupRetention <= 0 {
		o.DedupRetention = 7 * 24 * time.Hour
	}
	if o.SpoolMaxAge <= 0 {
		o.SpoolMaxAge = 72 * time.Hour
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 500
	}
	if o.Metrics == nil {
		o.Metrics = NewConsumerMetrics(nil)
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topic),
		kgo.DisableAutoCommit(),
		// Rebalances happen only between batches (AllowRebalance after each commit), so a batch is never split
		// across owners; redelivery after a crash is still safe because of the dedup table.
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}, o.ExtraOpts...)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &Consumer{o: o, client: client, admin: kadm.NewClient(client), log: o.Logger, m: o.Metrics}, nil
}

func (c *Consumer) Close() { c.client.Close() }

// EnsureTopic creates the usage topic if it is missing and checks the retention constraint of §17.6: a copy of an event
// can arrive up to retention + spool max age after its ts, and must still find its dedup record.
func (c *Consumer) EnsureTopic(ctx context.Context) error {
	retentionMs := strconv.FormatInt(c.o.Retention.Milliseconds(), 10)
	resp, err := c.admin.CreateTopic(ctx, c.o.Partitions, -1, map[string]*string{"retention.ms": &retentionMs}, c.o.Topic)
	if err == nil {
		err = resp.Err
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", c.o.Topic, err)
	}
	// A topic created a moment ago may not be in the metadata yet: retry briefly.
	var rc kadm.ResourceConfig
	for attempt := 0; ; attempt++ {
		configs, err := c.admin.DescribeTopicConfigs(ctx, c.o.Topic)
		if err == nil {
			rc, err = configs.On(c.o.Topic, nil)
		}
		if err == nil {
			err = rc.Err
		}
		if err == nil {
			break
		}
		if !errors.Is(err, kerr.UnknownTopicOrPartition) || attempt == 20 {
			return fmt.Errorf("describe topic %s: %w", c.o.Topic, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	retention := time.Duration(-1)
	for _, cfg := range rc.Configs {
		if cfg.Key == "retention.ms" && cfg.Value != nil {
			ms, err := strconv.ParseInt(*cfg.Value, 10, 64)
			if err != nil {
				return fmt.Errorf("topic %s: retention.ms %q: %w", c.o.Topic, *cfg.Value, err)
			}
			retention = time.Duration(ms) * time.Millisecond
		}
	}
	return CheckRetention(retention, c.o.SpoolMaxAge, c.o.DedupRetention)
}

// RetentionError means the topic's retention breaks §17.6; retrying cannot fix it.
type RetentionError struct{ Retention, SpoolMaxAge, DedupRetention time.Duration }

func (e *RetentionError) Error() string {
	return fmt.Sprintf("the usage topic's retention (%s) plus the gateways' spool_max_age (%s) must be shorter than the "+
		"dedup retention (%s), or an event could be counted twice (DESIGN.md §17.6)", e.Retention, e.SpoolMaxAge, e.DedupRetention)
}

// CheckRetention enforces §17.6: retention < 0 (unlimited) or retention + spoolMaxAge >= dedupRetention could let a
// duplicate arrive after its dedup partition has been dropped, and be counted twice.
func CheckRetention(retention, spoolMaxAge, dedupRetention time.Duration) error {
	if retention < 0 || retention+spoolMaxAge >= dedupRetention {
		return &RetentionError{retention, spoolMaxAge, dedupRetention}
	}
	return nil
}

// Maintain creates dedup partitions for the whole window and drops the ones that fell out of it (§17.6).
func (c *Consumer) Maintain(ctx context.Context, now time.Time) error {
	oldest, latest := c.window(now)
	if err := c.o.Ledger.EnsureDedupPartitions(ctx, oldest, latest); err != nil {
		return err
	}
	dropped, err := c.o.Ledger.DropDedupPartitionsBefore(ctx, oldest)
	if len(dropped) > 0 {
		c.log.Info("dropped old dedup partitions", slog.Any("partitions", dropped))
	}
	return err
}

// window is the range of event days the consumer can deduplicate: the kept partitions plus the ones created ahead.
func (c *Consumer) window(now time.Time) (oldest, latest time.Time) {
	today := now.UTC().Truncate(24 * time.Hour)
	days := int(c.o.DedupRetention / (24 * time.Hour))
	return today.AddDate(0, 0, -(days - 1)), today.AddDate(0, 0, aheadDays)
}

// Run consumes until ctx is canceled. A batch that cannot be written is retried until it succeeds (its offsets are not
// committed meanwhile); on shutdown an uncommitted batch is simply delivered again later.
func (c *Consumer) Run(ctx context.Context) error {
	if err := c.Maintain(ctx, time.Now()); err != nil {
		return err
	}
	go c.watchLag(ctx)
	lastMaintain := time.Now()
	for {
		fetches := c.client.PollRecords(ctx, c.o.BatchSize)
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			c.log.Warn("metering: fetch error", slog.String("topic", topic), slog.Int("partition", int(p)), slog.Any("err", err))
		})
		records := fetches.Records()
		if len(records) > 0 {
			if err := c.processWithRetry(ctx, records); err != nil {
				c.client.AllowRebalance()
				return err
			}
		}
		c.client.AllowRebalance()
		if time.Since(lastMaintain) > time.Hour {
			if err := c.Maintain(ctx, time.Now()); err != nil {
				c.log.Error("metering: partition maintenance failed", slog.Any("err", err))
			} else {
				lastMaintain = time.Now()
			}
		}
	}
}

func (c *Consumer) processWithRetry(ctx context.Context, records []*kgo.Record) error {
	backoff := 500 * time.Millisecond
	for {
		err := c.Process(ctx, records)
		if err == nil || ctx.Err() != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if errors.Is(err, errCrash) {
			return err
		}
		c.log.Error("metering: batch failed, retrying", slog.Int("records", len(records)), slog.Any("err", err))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 10*time.Second)
	}
}

// errCrash marks an AfterApply failure: the consumer stops as if it had crashed (tests).
var errCrash = errors.New("metering: simulated crash")

// Process applies one batch: decode, reject what cannot be counted, write the rest in one transaction, then commit offsets.
func (c *Consumer) Process(ctx context.Context, records []*kgo.Record) error {
	start := time.Now()
	oldest, latest := c.window(start)
	var events []store.MeteredEvent
	var rejected []store.RejectedRecord
	for _, r := range records {
		e, reason := decode(r.Value, oldest, latest)
		if reason != "" {
			rejected = append(rejected, store.RejectedRecord{Reason: reason, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Record: r.Value})
			continue
		}
		events = append(events, e)
	}
	fresh, err := c.o.Ledger.ApplyUsage(ctx, events, rejected)
	if err != nil {
		return err
	}
	c.m.Batch.Observe(time.Since(start).Seconds())
	c.m.Events.WithLabelValues("new").Add(float64(fresh))
	c.m.Events.WithLabelValues("duplicate").Add(float64(len(events) - fresh))
	c.m.Events.WithLabelValues("rejected").Add(float64(len(rejected)))
	if len(rejected) > 0 {
		c.log.Warn("metering: records rejected", slog.Int("count", len(rejected)), slog.String("first_reason", rejected[0].Reason))
	}
	if c.o.AfterApply != nil {
		if err := c.o.AfterApply(); err != nil {
			return fmt.Errorf("%w: %v", errCrash, err)
		}
	}
	if err := c.client.CommitRecords(ctx, records...); err != nil {
		// The ledger already has this batch; redelivery is deduplicated, so a failed commit costs only rework.
		return fmt.Errorf("commit offsets: %w", err)
	}
	c.m.LastCommit.SetToCurrentTime()
	return nil
}

// decode turns a record into a ledger event, or returns why it cannot be counted.
func decode(b []byte, oldest, latest time.Time) (store.MeteredEvent, string) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return store.MeteredEvent{}, "undecodable: " + err.Error()
	}
	if err := e.Validate(); err != nil {
		return store.MeteredEvent{}, "invalid: " + err.Error()
	}
	day := e.Day()
	if day.Before(oldest) || day.After(latest) {
		return store.MeteredEvent{}, "outside_dedup_window: " + day.Format(time.DateOnly)
	}
	m := store.MeteredEvent{
		EventID: strings.ToLower(e.EventID), Day: day, TS: e.TS, TenantID: e.TenantID, APIKeyID: e.APIKeyID,
		Model: e.Model, Provider: e.Provider, UpstreamModel: e.UpstreamModel,
		Failed: e.Status >= 400, CacheHit: e.Cache != "", Fallback: e.Fallback,
		Usage: usageOf(e.Usage), Estimated: e.Usage.Source == UsageEstimated, Price: priceOf(e.Price), CostSavedUSD: e.CostSavedUSD,
	}
	for _, a := range e.Attempts {
		m.Attempts = append(m.Attempts, store.MeteredAttempt{Provider: a.Provider, UpstreamModel: a.UpstreamModel,
			KeyID: a.KeyID, Outcome: a.Outcome, Usage: usageOf(a.Usage), Price: priceOf(a.Price)})
	}
	return m, ""
}

func usageOf(u Usage) store.MeteredUsage {
	return store.MeteredUsage{Prompt: int64(u.Prompt), CachedPrompt: int64(u.CachedPrompt), Completion: int64(u.Completion)}
}

func priceOf(p Price) store.Price {
	return store.Price{InputCacheHit: p.InputCacheHit, InputCacheMiss: p.InputCacheMiss, Output: p.Output}
}

// watchLag updates metering_consumer_lag from the group's committed offsets every 15 seconds.
func (c *Consumer) watchLag(ctx context.Context) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		lags, err := c.admin.Lag(ctx, c.o.Group)
		if err == nil {
			if l, ok := lags[c.o.Group]; ok && l.Error() == nil {
				c.m.Lag.Set(float64(l.Lag.Total()))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
