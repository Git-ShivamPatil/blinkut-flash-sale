// Package outbox implements the transactional outbox.
//
// A service never publishes to the broker while it changes its database
// (a "dual write" that can lose events or publish events for rolled-back
// changes). Instead it inserts the event into its own outbox table inside
// the same transaction as the change. The Relay then reads committed rows in
// id order, publishes them, and marks them published. If the relay crashes
// between publishing and marking, the row is published again; consumers are
// idempotent, so the duplicate has no effect.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

// Schema is the outbox table. Services include it in their migrations.
const Schema = `
CREATE TABLE IF NOT EXISTS outbox (
    id           bigserial PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL,
    msg_key      text        NOT NULL,
    event_type   text        NOT NULL,
    envelope     jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
`

// notifyChannel wakes the relay as soon as a transaction with events commits.
const notifyChannel = "outbox_new"

// Insert adds events to the outbox inside tx. They become visible to the
// relay only if tx commits.
func Insert(ctx context.Context, tx pgx.Tx, evs ...events.Event) error {
	if len(evs) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, e := range evs {
		env, err := json.Marshal(e.Envelope)
		if err != nil {
			return err
		}
		batch.Queue(`INSERT INTO outbox (event_id, topic, msg_key, event_type, envelope) VALUES ($1, $2, $3, $4, $5)`,
			e.Envelope.EventID, e.Topic, e.Key, e.Envelope.EventType, env)
	}
	// NOTIFY is transactional too: it is delivered only on commit.
	batch.Queue(`SELECT pg_notify($1, '')`, notifyChannel)
	return tx.SendBatch(ctx, batch).Close()
}

var (
	published = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "outbox_published_total",
		Help: "Events published from the outbox, by service and event type.",
	}, []string{"service", "event_type"})
	publishLag = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "outbox_publish_lag_seconds",
		Help:    "Time from commit of an outbox row to its publish.",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	}, []string{"service"})
	pending = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "outbox_pending",
		Help: "Outbox rows not yet published.",
	}, []string{"service"})
	relayErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "outbox_relay_errors_total",
		Help: "Relay iterations that failed.",
	}, []string{"service"})
)

// Relay publishes committed outbox rows to the broker.
type Relay struct {
	Service string
	Pool    *pgxpool.Pool
	Client  *kgo.Client
	// MinBatch and MaxBatch bound the batch size. The relay starts small for
	// low latency and doubles the batch while full batches keep coming (a
	// backlog after a broker outage), so a backlog of millions of rows
	// drains in large, efficient produce calls.
	MinBatch, MaxBatch int
	// Poll is the fallback interval when no NOTIFY arrives.
	Poll time.Duration

	batch int
}

// relayLockBase + a hash of the service name is the advisory lock that makes
// one replica the only active relay. A single relay publishes rows in id
// order, which keeps events for the same key in commit order.
const relayLockBase = 9_120_000_000

// Run publishes until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	if r.MinBatch <= 0 {
		r.MinBatch = 500
	}
	if r.MaxBatch < r.MinBatch {
		r.MaxBatch = 5000
	}
	r.batch = r.MinBatch
	if r.Poll <= 0 {
		r.Poll = 250 * time.Millisecond
	}
	log := logx.L().With("component", "outbox-relay")
	for ctx.Err() == nil {
		if err := r.leadAndPublish(ctx); err != nil && ctx.Err() == nil {
			relayErrors.WithLabelValues(r.Service).Inc()
			log.Error("outbox relay stopped, restarting", "error", err.Error())
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

func (r *Relay) leadAndPublish(ctx context.Context) error {
	conn, err := r.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	lockID := relayLockBase + int64(fnv32(r.Service))
	var leader bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&leader); err != nil {
		return err
	}
	if !leader {
		// Another replica is relaying. Check again shortly in case it dies.
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
		return nil
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockID) //nolint:errcheck

	backlogCtx, stopBacklog := context.WithCancel(ctx)
	defer stopBacklog()
	go r.trackBacklog(backlogCtx)

	if _, err := conn.Exec(ctx, "LISTEN "+notifyChannel); err != nil {
		return err
	}
	for ctx.Err() == nil {
		n, err := r.publishBatch(ctx)
		if err != nil {
			r.batch = r.MinBatch
			return err
		}
		if n == r.batch {
			r.batch = min(r.MaxBatch, r.batch*2) // a backlog: take bigger bites
			continue
		}
		r.batch = r.MinBatch
		// Sleep until a commit notifies us or the poll interval passes.
		waitCtx, cancel := context.WithTimeout(ctx, r.Poll)
		_, werr := conn.Conn().WaitForNotification(waitCtx)
		cancel()
		if werr != nil && !errors.Is(werr, context.DeadlineExceeded) && ctx.Err() == nil {
			return werr
		}
	}
	return nil
}

type row struct {
	id        int64
	topic     string
	key       string
	eventType string
	envelope  []byte
	createdAt time.Time
}

func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	rows, err := r.Pool.Query(ctx, `
		SELECT id, topic, msg_key, event_type, envelope, created_at
		FROM outbox WHERE published_at IS NULL
		ORDER BY id LIMIT $1`, r.batch)
	if err != nil {
		return 0, err
	}
	var batch []row
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.id, &x.topic, &x.key, &x.eventType, &x.envelope, &x.createdAt); err != nil {
			rows.Close()
			return 0, err
		}
		batch = append(batch, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(batch) == 0 {
		return 0, nil
	}

	records := make([]*kgo.Record, len(batch))
	for i, x := range batch {
		var env events.Envelope
		if err := json.Unmarshal(x.envelope, &env); err != nil {
			return 0, fmt.Errorf("outbox row %d: %w", x.id, err)
		}
		records[i] = &kgo.Record{
			Topic: x.topic,
			Key:   []byte(x.key),
			Value: x.envelope,
			Headers: []kgo.RecordHeader{
				{Key: "event_id", Value: []byte(env.EventID)},
				{Key: "event_type", Value: []byte(env.EventType)},
				{Key: "correlation_id", Value: []byte(env.CorrelationID)},
			},
		}
	}
	// ProduceSync waits for broker acks (acks=all, idempotent producer), and
	// records with the same key keep their order within the call.
	if err := r.Client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, fmt.Errorf("produce: %w", err)
	}

	ids := make([]int64, len(batch))
	for i, x := range batch {
		ids[i] = x.id
	}
	if _, err := r.Pool.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	now := time.Now()
	for _, x := range batch {
		published.WithLabelValues(r.Service, x.eventType).Inc()
		publishLag.WithLabelValues(r.Service).Observe(now.Sub(x.createdAt).Seconds())
	}
	return len(batch), nil
}

// trackBacklog refreshes the backlog gauge every second while this replica
// leads. It runs beside the publishing loop, not inside it: when the broker
// is unreachable, a produce call blocks for the whole outage, and a gauge
// updated from the publish path would freeze at its last value during
// exactly the outage it exists to show (a drill caught it reading 3 while
// about 290 events were waiting).
//
// The backlog is estimated as (newest id) - (oldest unpublished id) + 1:
// both ends are single index lookups (the primary key and the partial
// outbox_unpublished index), where an exact count(*) over millions of
// waiting rows every second would itself become load.
func (r *Relay) trackBacklog(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		var newest, oldest int64
		err := r.Pool.QueryRow(ctx, `SELECT coalesce(max(id), 0),
			coalesce((SELECT min(id) FROM outbox WHERE published_at IS NULL), 0) FROM outbox`).Scan(&newest, &oldest)
		if err == nil {
			backlog := int64(0)
			if oldest > 0 {
				backlog = newest - oldest + 1
			}
			pending.WithLabelValues(r.Service).Set(float64(backlog))
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func fnv32(s string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= 16777619
	}
	return h
}
