// Package events defines the envelope every event is wrapped in and the
// topic names. The schemas are documented in docs/events/asyncapi.yaml.
package events

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Topics.
const (
	TopicInventory = "inventory.events.v1"
	TopicOrders    = "order.events.v1"
)

// DLQ returns the dead-letter topic for topic.
func DLQ(topic string) string { return topic + ".dlq" }

// Event types.
const (
	StockSeeded          = "inventory.stock_seeded"
	StockReserved        = "inventory.stock_reserved"
	ReservationHeld      = "inventory.reservation_held"
	ReservationConfirmed = "inventory.reservation_confirmed"
	ReservationReleased  = "inventory.reservation_released"

	OrderCreated    = "order.created"
	OrderConfirmed  = "order.confirmed"
	OrderCancelled  = "order.cancelled"
	RefundRequested = "order.refund_requested"
)

// Envelope wraps every event payload.
type Envelope struct {
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	EventVersion     int             `json:"event_version"`
	OccurredAt       time.Time       `json:"occurred_at"`
	Producer         string          `json:"producer"`
	AggregateID      string          `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	CorrelationID    string          `json:"correlation_id"`
	CausationID      string          `json:"causation_id,omitempty"`
	Payload          json.RawMessage `json:"payload"`
}

// Event is an event ready to be written to an outbox.
type Event struct {
	Topic    string
	Key      string
	Envelope Envelope
}

// New builds an event. The correlation id comes from ctx so the event can be
// traced back to the request that caused it.
func New(ctx context.Context, producer, topic, key, eventType, aggregateID string, aggregateVersion int64, payload any) (Event, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Event{}, err
	}
	corr := reqctx.CorrelationID(ctx)
	if corr == "" {
		corr = reqctx.NewID()
	}
	return Event{
		Topic: topic,
		Key:   key,
		Envelope: Envelope{
			EventID:          reqctx.NewID(),
			EventType:        eventType,
			EventVersion:     1,
			OccurredAt:       time.Now().UTC(),
			Producer:         producer,
			AggregateID:      aggregateID,
			AggregateVersion: aggregateVersion,
			CorrelationID:    corr,
			Payload:          raw,
		},
	}, nil
}

// ProductKey is the message key for everything about one product at one store.
func ProductKey(storeID, productID string) string { return storeID + ":" + productID }
