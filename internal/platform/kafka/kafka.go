// Package kafka creates broker clients and runs consumer groups with
// retries and a dead-letter topic.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// NewProducer returns an idempotent producer that waits for all in-sync
// replicas to acknowledge each record.
func NewProducer(brokers string, clientID string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(splitBrokers(brokers)...),
		kgo.ClientID(clientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(2*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordRetries(10),
	)
}

func splitBrokers(s string) []string {
	var out []string
	for _, b := range strings.Split(s, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// Handler processes one record. Returning an error retries the record with
// backoff; after MaxAttempts it goes to the dead-letter topic.
// A handler must be idempotent: the same record can arrive more than once.
type Handler func(ctx context.Context, env events.Envelope, rec *kgo.Record) error

// ErrPermanent marks an error that retrying cannot fix (for example, a
// payload that does not parse). Such records go to the DLQ at once.
var ErrPermanent = errors.New("permanent failure")

var (
	consumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "consumer_events_total",
		Help: "Events handled by consumers, by group, event type and outcome (ok, retry, dlq).",
	}, []string{"group", "event_type", "outcome"})
	handleDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "consumer_handle_duration_seconds",
		Help:    "Time to handle one event.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
	}, []string{"group"})
	eventAge = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "consumer_event_age_seconds",
		Help:    "Time from an event occurring to a consumer finishing it (end-to-end propagation delay).",
		Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60},
	}, []string{"group"})
)

// BatchHandler optionally processes all records fetched for one partition at
// once (for example, to coalesce updates to the same key). It must be
// idempotent like Handler. If it returns an error, the records are processed
// one by one with Handler, which owns retries and dead-lettering.
type BatchHandler func(ctx context.Context, recs []*kgo.Record) error

// Consumer runs a consumer group over one or more topics.
type Consumer struct {
	Brokers      string
	Group        string
	Topics       []string
	Handler      Handler
	BatchHandler BatchHandler
	MaxAttempts  int
	// Transient reports errors caused by an unavailable dependency (the
	// database is down, a connection was refused or reset, a timeout).
	// Those are retried until the dependency is back instead of being
	// dead-lettered: the DLQ is for events that cannot be processed, not for
	// an outage that would fail every event the same way. Optional; without
	// it every error counts towards MaxAttempts.
	Transient func(error) bool
	// Producer publishes dead letters. Required.
	Producer *kgo.Client
	// ReplayUntil marks a replay of history (a read model rebuilt from
	// offset 0): events that occurred before it are old by design, so they
	// are not counted as propagation delay. Events that are late because of
	// a backlog (the broker or the consumer was down) still count. Zero
	// means no replay.
	ReplayUntil time.Time
}

// observeAge records how long an event took from occurring to being
// handled, unless it is history being replayed.
func (c *Consumer) observeAge(occurred time.Time) {
	if occurred.IsZero() || !occurred.After(c.ReplayUntil) {
		return
	}
	eventAge.WithLabelValues(c.Group).Observe(time.Since(occurred).Seconds())
}

// maxBackoff caps the wait between retries of one record.
const maxBackoff = 5 * time.Second

// retryPlan decides, after attempt number attempt failed with err, whether
// to retry the record and how long to wait first. A permanent error never
// retries; a transient one always does (with capped backoff); any other
// error retries until MaxAttempts.
func (c *Consumer) retryPlan(err error, attempt int) (retry bool, wait time.Duration) {
	if errors.Is(err, ErrPermanent) {
		return false, 0
	}
	transient := c.Transient != nil && c.Transient(err)
	if !transient && attempt >= c.MaxAttempts {
		return false, 0
	}
	wait = 100 * time.Millisecond << uint(min(attempt-1, 6))
	return true, min(wait, maxBackoff)
}

// Run consumes until ctx is cancelled. Offsets are committed only after the
// handler finished each record (or it went to the DLQ), so a crash replays
// unfinished records instead of skipping them.
func (c *Consumer) Run(ctx context.Context) error {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(splitBrokers(c.Brokers)...),
		kgo.ConsumerGroup(c.Group),
		kgo.ConsumeTopics(c.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		// A member that dies without leaving (kill -9, OOM, power loss) keeps
		// its partitions until its session times out; the client default of
		// 45 s meant a crashed projector's replacement sat idle that long
		// (measured: the read model converged 39 s after the restart). 10 s
		// with a heartbeat every second bounds that gap; a false eviction
		// (a 10 s stall) only costs a rebalance, because handlers are
		// idempotent and offsets are committed after processing.
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	log := logx.L().With("component", "consumer", "group", c.Group)
	log.Info("consumer started", "topics", c.Topics)

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			client.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			log.Error("fetch error", "topic", topic, "partition", partition, "error", err.Error())
		})
		// Partitions are handled one at a time, records in offset order, so
		// events for one product (one key, one partition) apply in order.
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if c.BatchHandler != nil && len(p.Records) > 1 {
				start := time.Now()
				if err := c.BatchHandler(ctx, p.Records); err == nil {
					consumed.WithLabelValues(c.Group, "batch", "ok").Add(float64(len(p.Records)))
					handleDuration.WithLabelValues(c.Group).Observe(time.Since(start).Seconds())
					if env, err := Decode(p.Records[len(p.Records)-1]); err == nil {
						c.observeAge(env.OccurredAt)
					}
					return
				} else if ctx.Err() == nil {
					log.Warn("batch failed; processing records one by one", "partition", p.Partition, "records", len(p.Records), "error", err.Error())
				}
			}
			for _, rec := range p.Records {
				if ctx.Err() != nil {
					return
				}
				c.handle(ctx, rec)
			}
		})
		if ctx.Err() == nil {
			if err := client.CommitUncommittedOffsets(ctx); err != nil {
				log.Error("commit failed", "error", err.Error())
			}
		}
		client.AllowRebalance()
	}
}

func (c *Consumer) handle(ctx context.Context, rec *kgo.Record) {
	start := time.Now()
	defer func() { handleDuration.WithLabelValues(c.Group).Observe(time.Since(start).Seconds()) }()

	env, perr := Decode(rec)
	rctx := reqctx.WithCorrelationID(ctx, env.CorrelationID)
	log := logx.From(rctx).With("group", c.Group, "event_type", env.EventType, "event_id", env.EventID,
		"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
	if perr != nil {
		c.deadLetter(ctx, rec, perr, 1)
		consumed.WithLabelValues(c.Group, "unparseable", "dlq").Inc()
		log.Error("unparseable event sent to DLQ", "error", perr.Error())
		return
	}

	var err error
	attempt := 0
	for {
		attempt++
		err = c.Handler(rctx, env, rec)
		if err == nil {
			consumed.WithLabelValues(c.Group, env.EventType, "ok").Inc()
			c.observeAge(env.OccurredAt)
			return
		}
		if ctx.Err() != nil {
			return // shutting down: the record is not committed and will be redelivered
		}
		retry, wait := c.retryPlan(err, attempt)
		if !retry {
			break
		}
		consumed.WithLabelValues(c.Group, env.EventType, "retry").Inc()
		// A long outage retries every few seconds; log the first attempts
		// and then every tenth, so the logs show the outage without a flood.
		if attempt <= 3 || attempt%10 == 0 {
			log.Warn("handler failed, retrying", "attempt", attempt, "in", wait.String(), "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
	c.deadLetter(ctx, rec, err, attempt)
	consumed.WithLabelValues(c.Group, env.EventType, "dlq").Inc()
	log.Error("event sent to DLQ after retries", "error", err.Error())
}

func (c *Consumer) deadLetter(ctx context.Context, rec *kgo.Record, cause error, attempts int) {
	headers := append([]kgo.RecordHeader{}, rec.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(rec.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(int(rec.Partition)))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.consumer_group", Value: []byte(c.Group)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(truncate(fmt.Sprint(cause), 1000))},
		kgo.RecordHeader{Key: "dlq.attempts", Value: []byte(strconv.Itoa(attempts))},
		kgo.RecordHeader{Key: "dlq.failed_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	dl := &kgo.Record{Topic: events.DLQ(rec.Topic), Key: rec.Key, Value: rec.Value, Headers: headers}
	// Keep trying: losing a dead letter would lose the event.
	for {
		if err := c.Producer.ProduceSync(ctx, dl).FirstErr(); err == nil || ctx.Err() != nil {
			return
		}
		time.Sleep(time.Second)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
