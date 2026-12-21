package inventory

import (
	"context"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
)

const producer = "inventory-service"

// Payloads published on inventory.events.v1. See docs/events/asyncapi.yaml.

type stockSeededPayload struct {
	StoreID            string      `json:"store_id"`
	ProductID          string      `json:"product_id"`
	Product            ProductInfo `json:"product"`
	VoidedReservations int64       `json:"voided_reservations"`
	Stock              Snapshot    `json:"stock"`
}

type stockReservedPayload struct {
	ReservationID string    `json:"reservation_id"`
	UserID        string    `json:"user_id"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int       `json:"qty"`
	ExpiresAt     time.Time `json:"expires_at"`
	Stock         Snapshot  `json:"stock"`
}

type reservationChangedPayload struct {
	ReservationID string   `json:"reservation_id"`
	OrderID       string   `json:"order_id,omitempty"`
	StoreID       string   `json:"store_id"`
	ProductID     string   `json:"product_id"`
	Qty           int      `json:"qty"`
	Reason        string   `json:"reason,omitempty"`
	Stock         Snapshot `json:"stock"`
}

func newStockEvent(ctx context.Context, eventType, storeID, productID string, snap Snapshot, payload any) (events.Event, error) {
	key := events.ProductKey(storeID, productID)
	return events.New(ctx, producer, events.TopicInventory, key, eventType, key, snap.Version, payload)
}

func reservationEvent(ctx context.Context, eventType string, r Reservation, reason string, snap Snapshot) (events.Event, error) {
	return newStockEvent(ctx, eventType, r.StoreID, r.ProductID, snap, reservationChangedPayload{
		ReservationID: r.ID,
		OrderID:       r.OrderID,
		StoreID:       r.StoreID,
		ProductID:     r.ProductID,
		Qty:           r.Qty,
		Reason:        reason,
		Stock:         snap,
	})
}
