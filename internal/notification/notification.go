// Package notification tells customers about their orders. It consumes order
// events and sends at most one message per order and kind, even when events
// are delivered more than once.
package notification

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Migrations holds the schema files.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Group is the consumer group name.
const Group = "notification-worker"

var sent = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "notifications_total",
	Help: "Notifications by kind and result (sent, duplicate_skipped, failed).",
}, []string{"kind", "result"})

// Worker sends notifications.
type Worker struct {
	pool *pgxpool.Pool
	// FailRate makes a share of sends fail, for chaos and DLQ demos.
	FailRate func() float64
}

// NewWorker returns a worker.
func NewWorker(pool *pgxpool.Pool) *Worker { return &Worker{pool: pool} }

type orderPayload struct {
	OrderID      string `json:"order_id"`
	UserID       string `json:"user_id"`
	StoreID      string `json:"store_id"`
	ProductID    string `json:"product_id"`
	Qty          int    `json:"qty"`
	Amount       int64  `json:"amount"`
	Currency     string `json:"currency"`
	CancelReason string `json:"cancel_reason"`
}

var kinds = map[string]string{
	events.OrderConfirmed:  "order_confirmed",
	events.OrderCancelled:  "order_cancelled",
	events.RefundRequested: "refund_started",
}

// Handle records the notification (unique per order and kind) and sends it
// unless it was already sent. A crash between the insert and the send leaves
// the row PENDING; the redelivered event or the resend loop sends it then.
func (w *Worker) Handle(ctx context.Context, env events.Envelope, _ *kgo.Record) error {
	kind, ok := kinds[env.EventType]
	if !ok {
		return nil
	}
	var p orderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil || p.OrderID == "" {
		return fmt.Errorf("%w: bad %s payload", kafka.ErrPermanent, env.EventType)
	}
	msg := message(kind, p)
	if _, err := w.pool.Exec(ctx, `
		INSERT INTO notifications (order_id, kind, user_id, event_id, correlation_id, message, status)
		VALUES ($1, $2, $3, $4, $5, $6, 'PENDING')
		ON CONFLICT (order_id, kind) DO NOTHING`,
		p.OrderID, kind, p.UserID, env.EventID, env.CorrelationID, msg); err != nil {
		return err
	}
	var status string
	if err := w.pool.QueryRow(ctx, `SELECT status FROM notifications WHERE order_id = $1 AND kind = $2`,
		p.OrderID, kind).Scan(&status); err != nil {
		return err
	}
	if status == "SENT" {
		sent.WithLabelValues(kind, "duplicate_skipped").Inc()
		return nil
	}
	// A failed send returns an error, so the consumer retries it and, after
	// its retries, parks the event in the dead-letter topic.
	return w.send(ctx, p.OrderID, kind, p.UserID, msg)
}

func (w *Worker) send(ctx context.Context, orderID, kind, userID, msg string) error {
	if w.FailRate != nil && chaosFail(w.FailRate()) {
		sent.WithLabelValues(kind, "failed").Inc()
		return fmt.Errorf("notification provider unavailable (injected)")
	}
	// The "provider" is a structured log line; a real one would be SMS or push.
	logx.From(ctx).Info("notification sent", "channel", "push", "order_id", orderID, "kind", kind, "user_id", userID, "text", msg)
	if _, err := w.pool.Exec(ctx, `UPDATE notifications SET status = 'SENT', sent_at = now() WHERE order_id = $1 AND kind = $2`,
		orderID, kind); err != nil {
		return err
	}
	sent.WithLabelValues(kind, "sent").Inc()
	return nil
}

// RunResends retries notifications stuck in PENDING (send failed or crashed).
func (w *Worker) RunResends(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		rows, err := w.pool.Query(ctx, `SELECT order_id, kind, user_id, message, coalesce(correlation_id, '')
			FROM notifications WHERE status = 'PENDING' AND created_at < now() - interval '30 seconds' LIMIT 100`)
		if err != nil {
			continue
		}
		type pending struct{ order, kind, user, msg, corr string }
		var list []pending
		for rows.Next() {
			var p pending
			if rows.Scan(&p.order, &p.kind, &p.user, &p.msg, &p.corr) == nil {
				list = append(list, p)
			}
		}
		rows.Close()
		for _, p := range list {
			_ = w.send(reqctx.WithCorrelationID(ctx, p.corr), p.order, p.kind, p.user, p.msg)
		}
	}
}

func message(kind string, p orderPayload) string {
	amount := fmt.Sprintf("%s %.2f", p.Currency, float64(p.Amount)/100)
	switch kind {
	case "order_confirmed":
		return fmt.Sprintf("Order %s confirmed: %d x %s, paid %s.", short(p.OrderID), p.Qty, p.ProductID, amount)
	case "order_cancelled":
		return fmt.Sprintf("Order %s was cancelled (%s). Your items went back on the shelf.", short(p.OrderID), p.CancelReason)
	default:
		return fmt.Sprintf("Payment for order %s arrived after it was cancelled; %s is being refunded.", short(p.OrderID), amount)
	}
}

func short(id string) string {
	if len(id) > 8 {
		return id[len(id)-8:]
	}
	return id
}
