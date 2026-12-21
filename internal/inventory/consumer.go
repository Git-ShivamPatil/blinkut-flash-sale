package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
)

// OrderSyncGroup is the consumer group that applies order outcomes to stock.
const OrderSyncGroup = "inventory-order-sync"

// orderPayload holds the order event fields inventory needs.
type orderPayload struct {
	OrderID       string `json:"order_id"`
	ReservationID string `json:"reservation_id"`
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	CancelReason  string `json:"cancel_reason"`
}

// HandleOrderEvent applies an order's outcome to its reservation:
// confirmed orders turn reserved units into sold units, cancelled orders give
// the units back (the saga's compensation). The event id is recorded in the
// same transaction, so a redelivered event changes nothing.
func (s *Service) HandleOrderEvent(ctx context.Context, env events.Envelope, _ *kgo.Record) error {
	if env.EventType != events.OrderConfirmed && env.EventType != events.OrderCancelled {
		return nil // other order events do not affect stock
	}
	var p orderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil || p.ReservationID == "" {
		return fmt.Errorf("%w: bad %s payload", kafka.ErrPermanent, env.EventType)
	}

	var res Reservation
	err := pg.InTx(ctx, s.store.pool, func(tx pgx.Tx) error {
		fresh, err := MarkProcessed(ctx, tx, OrderSyncGroup, env.EventID)
		if err != nil || !fresh {
			return err
		}
		if env.EventType == events.OrderConfirmed {
			res, err = s.store.Confirm(ctx, tx, p.ReservationID, p.OrderID)
			return err
		}
		reason := ReasonPaymentFailed
		if p.CancelReason == "PAYMENT_TIMEOUT" {
			reason = ReasonPaymentTimeout
		}
		res, err = s.store.Release(ctx, tx, p.ReservationID, "", reason, false)
		return err
	})
	switch {
	case errors.Is(err, ErrNotFound):
		// Nothing to change (for example, a reservation from a wiped test run).
		logx.From(ctx).Warn("order event for unknown reservation", "reservation_id", p.ReservationID)
		return nil
	case errors.Is(err, errConfirmAfterRelease):
		return fmt.Errorf("%w: %v", kafka.ErrPermanent, err)
	case err != nil:
		return err
	}
	if res.ID == "" {
		return nil // duplicate delivery
	}
	switch res.Status {
	case StatusConfirmed:
		unitsMoved.WithLabelValues("confirmed", "").Add(float64(res.Qty))
	case StatusReleased:
		unitsMoved.WithLabelValues("released", res.ReleaseReason).Add(float64(res.Qty))
		s.unitsReturned(res.StoreID, res.ProductID)
	}
	return nil
}
