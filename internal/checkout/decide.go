package checkout

import "github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"

// Applied values: what a payment outcome did to its order.
const (
	AppliedConfirmed       = "confirmed"
	AppliedCancelled       = "cancelled"
	AppliedRefundRequested = "refund_requested"
	AppliedRefunded        = "refunded"
	AppliedIgnored         = "ignored"
	AppliedDuplicate       = "duplicate"
)

// Decision is what a payment outcome does to an order: the new statuses
// and the event that tells the other services. An empty field means "no
// change".
type Decision struct {
	Applied       string
	Status        string // new order status, applied as a compare-and-set
	PaymentStatus string
	CancelReason  string
	Event         string // event type to write to the outbox
	RefundReason  string
}

// Changes reports whether the decision changes the order.
func (d Decision) Changes() bool { return d.Status != "" || d.PaymentStatus != "" }

// decide is the saga's state machine for payment outcomes. It looks only at
// the order's current state and the outcome, so it is a pure function: the
// rules are tested on their own, and the store applies the result inside
// the transaction that holds the order's row lock.
//
//	succeeded + PENDING_PAYMENT -> CONFIRMED; order.confirmed (inventory: units sold)
//	failed    + PENDING_PAYMENT -> CANCELLED; order.cancelled (inventory: units back)
//	succeeded + CANCELLED       -> refund owed; refund.requested (money came after we gave up)
//	refunded  + CANCELLED       -> payment REFUNDED
//	anything else               -> ignored (out-of-order or repeated news)
func decide(o Order, outcome string) Decision {
	switch {
	case outcome == OutcomeSucceeded && o.Status == StatusPendingPayment:
		return Decision{Applied: AppliedConfirmed, Status: StatusConfirmed, PaymentStatus: PaymentSucceeded, Event: events.OrderConfirmed}
	case outcome == OutcomeFailed && o.Status == StatusPendingPayment:
		return Decision{Applied: AppliedCancelled, Status: StatusCancelled, PaymentStatus: PaymentFailed,
			CancelReason: CancelPaymentFailed, Event: events.OrderCancelled}
	case outcome == OutcomeSucceeded && o.Status == StatusCancelled &&
		o.PaymentStatus != PaymentRefunded && o.PaymentStatus != PaymentSucceeded:
		return Decision{Applied: AppliedRefundRequested, PaymentStatus: PaymentSucceeded,
			Event: events.RefundRequested, RefundReason: "LATE_SUCCESS_AFTER_CANCEL"}
	case outcome == OutcomeRefunded && o.Status == StatusCancelled && o.PaymentStatus == PaymentSucceeded:
		return Decision{Applied: AppliedRefunded, PaymentStatus: PaymentRefunded}
	}
	return Decision{Applied: AppliedIgnored}
}

// decideFor binds an outcome to decide, in the shape the store calls.
func decideFor(outcome string) func(Order) Decision {
	return func(o Order) Decision { return decide(o, outcome) }
}
