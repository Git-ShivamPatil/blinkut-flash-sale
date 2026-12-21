// Package checkout runs the checkout saga: hold the reservation, create the
// order, charge through the payment provider, then confirm on a signed
// success webhook or compensate (release the stock) on failure or timeout.
package checkout

import (
	"embed"
	"errors"
	"time"
)

// Migrations holds the schema files.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// Order statuses.
const (
	StatusPendingPayment = "PENDING_PAYMENT"
	StatusConfirmed      = "CONFIRMED"
	StatusCancelled      = "CANCELLED"
)

// Payment statuses.
const (
	PaymentPending   = "PENDING"
	PaymentSucceeded = "SUCCEEDED"
	PaymentFailed    = "FAILED"
	PaymentRefunded  = "REFUNDED"
)

// Cancel reasons.
const (
	CancelPaymentFailed  = "PAYMENT_FAILED"
	CancelPaymentTimeout = "PAYMENT_TIMEOUT"
)

// Order is the API view of an order.
type Order struct {
	ID            string    `json:"id"`
	Status        string    `json:"status"`
	ReservationID string    `json:"reservation_id"`
	UserID        string    `json:"user_id"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int       `json:"qty"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	PaymentID     string    `json:"payment_id,omitempty"`
	PaymentStatus string    `json:"payment_status"`
	CancelReason  string    `json:"cancel_reason,omitempty"`
	PaymentDueAt  time.Time `json:"payment_due_at"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
	Version       int       `json:"-"`
	MockScenario  string    `json:"-"`
	CorrelationID string    `json:"-"`
}

// PublicOrder is what an anonymous status check returns.
type PublicOrder struct {
	ID        string    `json:"id"`
	Status    string    `json:"status"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Errors.
var (
	ErrNotFound  = errors.New("not found")
	ErrForbidden = errors.New("order belongs to another user")
)

// APIError is an error with the HTTP status and code to return.
type APIError struct {
	Status     int
	Code       string
	Message    string
	OrderID    string
	RetryAfter int
}

func (e *APIError) Error() string { return e.Code + ": " + e.Message }
