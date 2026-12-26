// Package inventory is the source of truth for stock: reservations with a
// TTL, holds during checkout, confirmation (sold) and release.
package inventory

import (
	"errors"
	"fmt"
	"time"
)

// Reservation statuses.
const (
	StatusReserved        = "RESERVED"
	StatusCheckoutPending = "CHECKOUT_PENDING"
	StatusConfirmed       = "CONFIRMED"
	StatusReleased        = "RELEASED"
	StatusExpired         = "EXPIRED"
	StatusVoided          = "VOIDED"
)

// Release reasons.
const (
	ReasonUser           = "USER"
	ReasonTTLExpired     = "TTL_EXPIRED"
	ReasonPaymentFailed  = "PAYMENT_FAILED"
	ReasonPaymentTimeout = "PAYMENT_TIMEOUT"
	ReasonReseeded       = "RESEEDED"
)

// Snapshot is the stock row after a change. Events carry it so read models
// can replace their copy instead of replaying arithmetic.
type Snapshot struct {
	Epoch     int64 `json:"epoch"`
	Version   int64 `json:"version"`
	Total     int64 `json:"total"`
	Available int64 `json:"available"`
	Reserved  int64 `json:"reserved"`
	Sold      int64 `json:"sold"`
}

// Reservation is one user's hold on units of one product at one store.
type Reservation struct {
	ID            string     `json:"reservation_id"`
	StoreID       string     `json:"store_id"`
	ProductID     string     `json:"product_id"`
	UserID        string     `json:"user_id,omitempty"`
	Qty           int        `json:"qty"`
	Status        string     `json:"status"`
	OrderID       string     `json:"order_id,omitempty"`
	ReleaseReason string     `json:"release_reason,omitempty"`
	ExpiresAt     time.Time  `json:"expires_at"`
	HoldUntil     *time.Time `json:"hold_until,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	Epoch         int64      `json:"-"`
}

// HeldReservation is what checkout needs to create an order.
type HeldReservation struct {
	Reservation
	UnitPrice int64  `json:"unit_price"`
	Currency  string `json:"currency"`
}

// ProductInfo describes a product when it is first created by a seed.
type ProductInfo struct {
	Name     string `json:"name"`
	Price    int64  `json:"price"`
	Currency string `json:"currency"`
	IsFlash  bool   `json:"is_flash"`
}

// StoreLocation places a store on the map, for "reserve at the nearest
// store with stock". Seeding only fills a missing location; it never moves
// an existing store.
type StoreLocation struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

func (l *StoreLocation) valid() bool {
	return l == nil || (l.Lat >= -90 && l.Lat <= 90 && l.Lng >= -180 && l.Lng <= 180)
}

// Errors returned to the API layer.
var (
	ErrNotFound   = errors.New("not found")
	ErrForbidden  = errors.New("reservation belongs to another user")
	ErrSoldOut    = errors.New("sold out")
	ErrOverloaded = errors.New("inventory is overloaded")
)

// InsufficientError means fewer units are left than were asked for.
type InsufficientError struct{ Available int64 }

func (e *InsufficientError) Error() string {
	if e.Available == 1 {
		return "only 1 unit left"
	}
	return fmt.Sprintf("only %d units left", e.Available)
}

// ConflictError means the reservation is in a state that does not allow the
// requested change. Code is one of the API error codes.
type ConflictError struct {
	Code    string
	Message string
	OrderID string
}

func (e *ConflictError) Error() string { return e.Code + ": " + e.Message }

// Conflict codes.
const (
	CodeExpired           = "RESERVATION_EXPIRED"
	CodeReleased          = "RESERVATION_RELEASED"
	CodeAlreadyCheckedOut = "ALREADY_CHECKED_OUT"
	CodeInCheckout        = "RESERVATION_IN_CHECKOUT"
)
