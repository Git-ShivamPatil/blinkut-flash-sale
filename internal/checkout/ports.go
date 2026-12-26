package checkout

import (
	"context"
	"time"
)

// The saga depends on these interfaces, not on Postgres or HTTP clients
// (dependency inversion). Each one is defined here, by the code that uses
// it, and holds only what that code calls (interface segregation). The
// production implementations are Store (Postgres), InventoryClient and
// PaymentClient (HTTP); the tests use in-memory fakes, so the saga's rules
// run in milliseconds without a database or a network.

// Inventory is what checkout needs from the inventory service.
type Inventory interface {
	// Hold moves a reservation into checkout for orderID; repeating it
	// with the same order id is safe.
	Hold(ctx context.Context, reservationID, userID, orderID string) (heldReservation, error)
	// Trace returns inventory's part of an order's timeline.
	Trace(ctx context.Context, reservationID string, eventIDs []string) (reservationTrace, error)
}

// PaymentProvider charges, inspects, cancels and refunds payments. Every
// call is keyed by order or payment id, so retries are safe. The mock
// provider implements it over HTTP; a real provider would be one more
// implementation, with no change to the saga (open for extension).
type PaymentProvider interface {
	Create(ctx context.Context, o Order) (Payment, error)
	Get(ctx context.Context, paymentID string) (Payment, error)
	Cancel(ctx context.Context, paymentID string) (Payment, error)
	Refund(ctx context.Context, paymentID string) (Payment, error)
}

// idempotencyKeys stores Idempotency-Key rows: the request's fingerprint,
// the order id fixed when the key is claimed, and the final response.
type idempotencyKeys interface {
	claimKey(ctx context.Context, r idemRow) (idemRow, bool, error)
	getKey(ctx context.Context, userID, key string) (idemRow, error)
	takeOver(ctx context.Context, userID, key string, staleAfter time.Duration) (idemRow, bool, error)
	finishKey(ctx context.Context, userID, key string, code int, body []byte) error
	markRetryable(ctx context.Context, userID, key string) error
	stuckKeys(ctx context.Context, olderThan time.Duration, limit int) ([]idemRow, error)
}

// orders reads and changes orders. Every change that other services must
// hear about writes its event to the outbox in the same transaction.
type orders interface {
	getOrder(ctx context.Context, id string) (Order, error)
	orderByReservation(ctx context.Context, reservationID string) (Order, error)
	orderByPayment(ctx context.Context, paymentID string) (Order, error)
	insertOrder(ctx context.Context, o Order, window time.Duration) (Order, bool, error)
	setPaymentID(ctx context.Context, orderID, paymentID string) error
	// applyOutcome records a payment outcome in the inbox (deduplicated by
	// key) and, for a new one, applies what decide returns for the locked
	// order: all in one transaction.
	applyOutcome(ctx context.Context, in paymentOutcome, decide func(Order) Decision) (outcomeResult, error)
	cancelForTimeout(ctx context.Context, orderID string) (bool, error)
	markRefunded(ctx context.Context, orderID string) (bool, error)
}

// orderScans finds the orders the background loops act on.
type orderScans interface {
	dueOrders(ctx context.Context, limit int) ([]Order, error)
	ordersWithoutPayment(ctx context.Context, olderThan time.Duration, limit int) ([]Order, error)
	refundsOwed(ctx context.Context, limit int) ([]Order, error)
}

// timelineSource reads what checkout recorded about one order.
type timelineSource interface {
	webhookDeliveries(ctx context.Context, orderID string) ([]webhookDelivery, error)
	orderEvents(ctx context.Context, orderID string) ([]outboxRow, error)
}

// OrderStore is everything the checkout service persists. Its methods are
// unexported, so only this package (Store, and the tests' fake) can
// implement it.
type OrderStore interface {
	idempotencyKeys
	orders
	orderScans
	timelineSource
}

var (
	_ OrderStore      = (*Store)(nil)
	_ Inventory       = (*InventoryClient)(nil)
	_ PaymentProvider = (*PaymentClient)(nil)
)

// paymentOutcome is one payment result to apply: from a webhook, or from
// asking the provider when the webhook never came.
type paymentOutcome struct {
	OrderID   string
	DedupeKey string // the same delivery twice has the same key
	PaymentID string
	Outcome   string // succeeded, failed or refunded
	Body      []byte // kept in the inbox
}

// outcomeResult is what applying an outcome did.
type outcomeResult struct {
	Order     Order
	Decision  Decision
	Duplicate bool // the same delivery was already recorded: nothing changed
}

// webhookDelivery is one row of the webhook inbox.
type webhookDelivery struct {
	ReceivedAt time.Time
	Outcome    string
	Applied    string
	DedupeKey  string
}
