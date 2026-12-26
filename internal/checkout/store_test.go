package checkout

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pgtest"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// The saga tests use an in-memory fake of OrderStore. These run the same
// steps against the real Postgres store (when TEST_PG_ADMIN_URL is set), so
// the fake cannot drift from what production does: same answers, same
// events, everything in one transaction.

func newTestStore(t *testing.T) *Store {
	t.Helper()
	return NewStore(pgtest.NewDB(t, Migrations, "migrations", 10))
}

func newPendingOrder(t *testing.T, st *Store) Order {
	t.Helper()
	o, inserted, err := st.insertOrder(context.Background(), Order{
		ID: reqctx.NewID(), ReservationID: reqctx.NewID(), UserID: "u1", StoreID: "s1", ProductID: "p1",
		Qty: 2, Amount: 29800, Currency: "INR",
	}, 2*time.Minute)
	if err != nil || !inserted || o.Status != StatusPendingPayment {
		t.Fatalf("insert: %+v inserted=%v %v", o, inserted, err)
	}
	return o
}

func outboxTypes(t *testing.T, st *Store, orderID string) []string {
	t.Helper()
	rows, err := st.orderEvents(context.Background(), orderID)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range rows {
		out = append(out, r.eventType)
	}
	return out
}

func TestStoreAppliesAnOutcomeOnceWithItsEvent(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	o := newPendingOrder(t, st)
	in := paymentOutcome{OrderID: o.ID, DedupeKey: "evt:1", PaymentID: "pay_1", Outcome: OutcomeSucceeded, Body: []byte(`{}`)}

	r, err := st.applyOutcome(ctx, in, decideFor(OutcomeSucceeded))
	if err != nil || r.Duplicate || r.Decision.Applied != AppliedConfirmed || r.Order.Status != StatusConfirmed || r.Order.PaymentID != "pay_1" {
		t.Fatalf("first: %+v %v", r, err)
	}
	r, err = st.applyOutcome(ctx, in, decideFor(OutcomeSucceeded))
	if err != nil || !r.Duplicate || r.Order.Status != StatusConfirmed {
		t.Fatalf("same delivery again: %+v %v", r, err)
	}
	late := paymentOutcome{OrderID: o.ID, DedupeKey: "evt:2", Outcome: OutcomeFailed, Body: []byte(`{}`)}
	if r, err = st.applyOutcome(ctx, late, decideFor(OutcomeFailed)); err != nil || r.Decision.Applied != AppliedIgnored || r.Order.Status != StatusConfirmed {
		t.Fatalf("late failure: %+v %v", r, err)
	}
	if got := outboxTypes(t, st, o.ID); fmt.Sprint(got) != fmt.Sprint([]string{events.OrderCreated, events.OrderConfirmed}) {
		t.Fatalf("outbox = %v, want created then confirmed", got)
	}
	inbox, err := st.webhookDeliveries(ctx, o.ID)
	if err != nil || len(inbox) != 2 || inbox[0].Applied != AppliedConfirmed || inbox[1].Applied != AppliedIgnored {
		t.Fatalf("inbox = %+v %v", inbox, err)
	}
}

func TestStoreTimeoutThenLateSuccessThenRefund(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()
	o := newPendingOrder(t, st)
	if ok, err := st.cancelForTimeout(ctx, o.ID); err != nil || !ok {
		t.Fatalf("timeout cancel: %v %v", ok, err)
	}
	if ok, err := st.cancelForTimeout(ctx, o.ID); err != nil || ok {
		t.Fatalf("a second timeout cancel must do nothing: %v %v", ok, err)
	}
	in := paymentOutcome{OrderID: o.ID, DedupeKey: "evt:late", PaymentID: "pay_1", Outcome: OutcomeSucceeded, Body: []byte(`{}`)}
	r, err := st.applyOutcome(ctx, in, decideFor(OutcomeSucceeded))
	if err != nil || r.Decision.Applied != AppliedRefundRequested || r.Order.Status != StatusCancelled || r.Order.PaymentStatus != PaymentSucceeded {
		t.Fatalf("late success: %+v %v", r, err)
	}
	owed, err := st.refundsOwed(ctx, 10)
	if err != nil || len(owed) != 1 || owed[0].ID != o.ID {
		t.Fatalf("refunds owed = %+v %v", owed, err)
	}
	if ok, err := st.markRefunded(ctx, o.ID); err != nil || !ok {
		t.Fatalf("mark refunded: %v %v", ok, err)
	}
	if ok, _ := st.markRefunded(ctx, o.ID); ok {
		t.Fatal("marking twice must do nothing")
	}
	if got := outboxTypes(t, st, o.ID); fmt.Sprint(got) != fmt.Sprint([]string{events.OrderCreated, events.OrderCancelled, events.RefundRequested}) {
		t.Fatalf("outbox = %v", got)
	}
}
