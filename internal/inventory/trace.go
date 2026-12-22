package inventory

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// ReservationTrace is inventory's part of an order's timeline: when the
// units were reserved, when checkout held them, and when inventory applied
// the order's outcome events (from processed_events, so the time is exactly
// when the consumer committed the change).
type ReservationTrace struct {
	ReservationID string         `json:"reservation_id"`
	StoreID       string         `json:"store_id"`
	ProductID     string         `json:"product_id"`
	Qty           int            `json:"qty"`
	Status        string         `json:"status"`
	ReleaseReason string         `json:"release_reason,omitempty"`
	ReservedAt    time.Time      `json:"reserved_at"`
	HeldAt        *time.Time     `json:"held_at,omitempty"`
	Applied       []AppliedEvent `json:"applied_events"`
}

// AppliedEvent is one order event inventory applied, and when.
type AppliedEvent struct {
	EventID   string    `json:"event_id"`
	AppliedAt time.Time `json:"applied_at"`
}

// Trace returns a reservation's timeline. eventIDs are the order events
// whose application times the caller wants (unknown or malformed ids are
// skipped).
func (s *Service) Trace(ctx context.Context, reservationID string, eventIDs []string) (ReservationTrace, error) {
	r, err := s.store.Get(ctx, reservationID)
	if err != nil {
		return ReservationTrace{}, err
	}
	t := ReservationTrace{ReservationID: r.ID, StoreID: r.StoreID, ProductID: r.ProductID, Qty: r.Qty,
		Status: r.Status, ReleaseReason: r.ReleaseReason, ReservedAt: r.CreatedAt, Applied: []AppliedEvent{}}
	if r.HoldUntil != nil {
		// hold_until is set to now() + HoldFor at the moment of the hold.
		held := r.HoldUntil.Add(-s.cfg.HoldFor)
		t.HeldAt = &held
	}
	var ids []string
	for _, id := range eventIDs {
		if validUUID(id) && len(ids) < 20 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return t, nil
	}
	rows, err := s.store.pool.Query(ctx, `SELECT event_id::text, processed_at FROM processed_events
		WHERE consumer = $1 AND event_id = ANY($2::uuid[]) ORDER BY processed_at`, OrderSyncGroup, ids)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	for rows.Next() {
		var a AppliedEvent
		if err := rows.Scan(&a.EventID, &a.AppliedAt); err != nil {
			return t, err
		}
		t.Applied = append(t.Applied, a)
	}
	if err := rows.Err(); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return t, err
	}
	return t, nil
}

func (s *Service) handleTrace(w http.ResponseWriter, r *http.Request) {
	t, err := s.Trace(r.Context(), r.PathValue("id"), r.URL.Query()["event"])
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, t)
}
