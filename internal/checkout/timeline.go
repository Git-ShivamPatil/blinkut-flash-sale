package checkout

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// TimelineStep is one moment in an order's life, from the service that
// recorded it.
type TimelineStep struct {
	At      time.Time `json:"at"`
	Service string    `json:"service"`
	Step    string    `json:"step"`
	Detail  string    `json:"detail,omitempty"`
}

// Timeline is an order's story across services, assembled from what each
// one recorded: inventory's reservation and the moments it applied the
// order's events, checkout's order, its outbox (when each event was written
// and when the relay published it) and its webhook inbox. Every step shares
// the order's correlation id.
type Timeline struct {
	OrderID       string         `json:"order_id"`
	ReservationID string         `json:"reservation_id"`
	Status        string         `json:"status"`
	CorrelationID string         `json:"correlation_id"`
	Steps         []TimelineStep `json:"steps"`
	Partial       bool           `json:"partial,omitempty"` // inventory's part was unavailable
}

type outboxRow struct {
	eventID, eventType   string
	createdAt            time.Time
	publishedAt          *time.Time
	cancelReason, refund string
}

// Timeline builds an order's timeline. With a user id, the user must own the
// order.
func (s *Service) Timeline(ctx context.Context, orderID, userID string) (Timeline, error) {
	o, err := s.GetOrder(ctx, orderID, userID)
	if err != nil {
		return Timeline{}, err
	}
	t := Timeline{OrderID: o.ID, ReservationID: o.ReservationID, Status: o.Status, CorrelationID: o.CorrelationID}
	add := func(at time.Time, service, step, detail string) {
		t.Steps = append(t.Steps, TimelineStep{At: at, Service: service, Step: step, Detail: detail})
	}
	add(o.CreatedAt, "checkout", "order created", fmt.Sprintf("PENDING_PAYMENT, %s %.2f, reservation held", o.Currency, float64(o.Amount)/100))

	// Webhook deliveries (the inbox). Added before the order's events: a
	// webhook and the transition it causes share one transaction timestamp,
	// and the stable sort below keeps cause before effect.
	wrows, err := s.store.pool.Query(ctx, `SELECT received_at, outcome, applied, dedupe_key
		FROM payment_events WHERE order_id = $1 ORDER BY received_at`, o.ID)
	if err != nil {
		return t, err
	}
	for wrows.Next() {
		var at time.Time
		var outcome, applied, key string
		if err := wrows.Scan(&at, &outcome, &applied, &key); err != nil {
			wrows.Close()
			return t, err
		}
		step, detail := "signed webhook received", fmt.Sprintf("payment %s → %s (HMAC verified, recorded in the inbox)", outcome, applied)
		if strings.HasPrefix(key, "reconcile:") {
			step, detail = "payment status recovered", fmt.Sprintf("the webhook never came; asked the provider: %s → %s", outcome, applied)
		}
		add(at, "checkout", step, detail)
	}
	wrows.Close()
	if err := wrows.Err(); err != nil {
		return t, err
	}

	// The order's events, from the outbox (kept a day after publishing).
	rows, err := s.store.pool.Query(ctx, `
		SELECT event_id::text, event_type, created_at, published_at,
		       coalesce(envelope->'payload'->>'cancel_reason', ''), coalesce(envelope->'payload'->>'refund_reason', '')
		  FROM outbox WHERE envelope->>'aggregate_id' = $1 ORDER BY id`, o.ID)
	if err != nil {
		return t, err
	}
	var evs []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.eventID, &r.eventType, &r.createdAt, &r.publishedAt, &r.cancelReason, &r.refund); err != nil {
			rows.Close()
			return t, err
		}
		evs = append(evs, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return t, err
	}
	var outcomeEvents []string
	for _, e := range evs {
		switch e.eventType {
		case events.OrderConfirmed:
			add(e.createdAt, "checkout", "order CONFIRMED", "compare-and-set PENDING_PAYMENT → CONFIRMED, event written in the same transaction")
			outcomeEvents = append(outcomeEvents, e.eventID)
		case events.OrderCancelled:
			add(e.createdAt, "checkout", "order CANCELLED", strings.TrimSpace("reason "+e.cancelReason))
			outcomeEvents = append(outcomeEvents, e.eventID)
		case events.RefundRequested:
			add(e.createdAt, "checkout", "refund requested", e.refund)
		}
		if e.publishedAt != nil {
			add(*e.publishedAt, "outbox relay", "published "+e.eventType+" to Redpanda",
				fmt.Sprintf("%d ms after the commit", e.publishedAt.Sub(e.createdAt).Milliseconds()))
		}
	}

	// Inventory's part. Missing it is not fatal: the timeline says so.
	tr, err := s.inv.Trace(ctx, o.ReservationID, outcomeEvents)
	if err != nil {
		t.Partial = true
		logx.From(ctx).Warn("order timeline without inventory's part", "order_id", o.ID, "error", err.Error())
	} else {
		add(tr.ReservedAt, "inventory", "units reserved", fmt.Sprintf("%d × %s at %s, one conditional UPDATE", tr.Qty, tr.ProductID, tr.StoreID))
		if tr.HeldAt != nil {
			add(*tr.HeldAt, "inventory", "held for checkout", "CHECKOUT_PENDING: the TTL can no longer expire it")
		}
		for _, a := range tr.Applied {
			step, detail := "order outcome applied", ""
			switch tr.Status {
			case "CONFIRMED":
				step, detail = "units sold", "consumed order.confirmed: reserved → sold, event id recorded in processed_events"
			case "RELEASED", "VOIDED":
				step, detail = "units returned", "consumed order.cancelled: reserved → available ("+strings.ToLower(tr.ReleaseReason)+")"
			}
			add(a.AppliedAt, "inventory", step, detail)
		}
	}

	sort.SliceStable(t.Steps, func(i, j int) bool { return t.Steps[i].At.Before(t.Steps[j].At) })
	return t, nil
}

func (s *Service) handleTimeline(w http.ResponseWriter, r *http.Request) {
	t, err := s.Timeline(r.Context(), r.PathValue("id"), reqctx.UserID(r.Context()))
	switch {
	case errors.Is(err, ErrNotFound):
		httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "order not found")
	case errors.Is(err, ErrForbidden):
		httpx.Err(w, r, http.StatusForbidden, "FORBIDDEN", "this order belongs to another user")
	case err != nil:
		logx.From(r.Context()).Error("order timeline failed", "error", err.Error())
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: "try again", RetryAfterSeconds: 1})
	default:
		httpx.WriteJSON(w, http.StatusOK, t)
	}
}

// reservationTrace is inventory's part of the timeline.
type reservationTrace struct {
	ReservationID string     `json:"reservation_id"`
	StoreID       string     `json:"store_id"`
	ProductID     string     `json:"product_id"`
	Qty           int        `json:"qty"`
	Status        string     `json:"status"`
	ReleaseReason string     `json:"release_reason"`
	ReservedAt    time.Time  `json:"reserved_at"`
	HeldAt        *time.Time `json:"held_at"`
	Applied       []struct {
		EventID   string    `json:"event_id"`
		AppliedAt time.Time `json:"applied_at"`
	} `json:"applied_events"`
}

// Trace reads a reservation's timeline from inventory.
func (i *InventoryClient) Trace(ctx context.Context, reservationID string, eventIDs []string) (reservationTrace, error) {
	var out reservationTrace
	q := url.Values{}
	for _, id := range eventIDs {
		q.Add("event", id)
	}
	path := "/internal/reservations/" + url.PathEscape(reservationID) + "/trace"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	_, err := i.c.call(ctx, http.MethodGet, path, "", nil, &out)
	return out, err
}
