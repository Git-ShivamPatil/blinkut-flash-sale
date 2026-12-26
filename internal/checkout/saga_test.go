package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/webhook"
)

// These tests run the saga against in-memory fakes of its three ports, so
// they need no database or network and finish in milliseconds. The SQL
// behind the real store is covered by the conformance and drill suites
// against the running stack.

// ---------------------------------------------------------------- decide

func TestDecideCoversEveryStateAndOutcome(t *testing.T) {
	pending := Order{Status: StatusPendingPayment, PaymentStatus: PaymentPending}
	confirmed := Order{Status: StatusConfirmed, PaymentStatus: PaymentSucceeded}
	timedOut := Order{Status: StatusCancelled, PaymentStatus: PaymentFailed, CancelReason: CancelPaymentTimeout}
	refundOwed := Order{Status: StatusCancelled, PaymentStatus: PaymentSucceeded}
	refunded := Order{Status: StatusCancelled, PaymentStatus: PaymentRefunded}

	cases := []struct {
		name    string
		order   Order
		outcome string
		want    Decision
	}{
		{"success confirms a pending order", pending, OutcomeSucceeded,
			Decision{Applied: AppliedConfirmed, Status: StatusConfirmed, PaymentStatus: PaymentSucceeded, Event: events.OrderConfirmed}},
		{"failure cancels a pending order and releases stock", pending, OutcomeFailed,
			Decision{Applied: AppliedCancelled, Status: StatusCancelled, PaymentStatus: PaymentFailed, CancelReason: CancelPaymentFailed, Event: events.OrderCancelled}},
		{"refund news for a pending order is ignored", pending, OutcomeRefunded, Decision{Applied: AppliedIgnored}},
		{"a late failure cannot un-confirm", confirmed, OutcomeFailed, Decision{Applied: AppliedIgnored}},
		{"a repeated success on a confirmed order is ignored", confirmed, OutcomeSucceeded, Decision{Applied: AppliedIgnored}},
		{"success after a timeout asks for a refund", timedOut, OutcomeSucceeded,
			Decision{Applied: AppliedRefundRequested, PaymentStatus: PaymentSucceeded, Event: events.RefundRequested, RefundReason: "LATE_SUCCESS_AFTER_CANCEL"}},
		{"a second late success does not ask twice", refundOwed, OutcomeSucceeded, Decision{Applied: AppliedIgnored}},
		{"refund news completes the refund", refundOwed, OutcomeRefunded, Decision{Applied: AppliedRefunded, PaymentStatus: PaymentRefunded}},
		{"success after a refund is ignored", refunded, OutcomeSucceeded, Decision{Applied: AppliedIgnored}},
		{"failure after a timeout is ignored", timedOut, OutcomeFailed, Decision{Applied: AppliedIgnored}},
		{"an unknown outcome is ignored", pending, "chargeback", Decision{Applied: AppliedIgnored}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := decide(c.order, c.outcome); got != c.want {
				t.Fatalf("decide = %+v, want %+v", got, c.want)
			}
		})
	}
}

// ---------------------------------------------------------------- fakes

type fakeStore struct {
	mu       sync.Mutex
	keys     map[string]idemRow
	orders   map[string]Order
	inbox    map[string]webhookDelivery
	events   []string // "<event type> <order id>", in write order
	now      func() time.Time
	failNext error // the next call fails with this error
}

func newFakeStore() *fakeStore {
	return &fakeStore{keys: map[string]idemRow{}, orders: map[string]Order{}, inbox: map[string]webhookDelivery{}, now: time.Now}
}

func (f *fakeStore) fail() error {
	err := f.failNext
	f.failNext = nil
	return err
}

func (f *fakeStore) claimKey(_ context.Context, r idemRow) (idemRow, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail(); err != nil {
		return idemRow{}, false, err
	}
	k := r.UserID + "|" + r.Key
	if got, ok := f.keys[k]; ok {
		return got, false, nil
	}
	r.State, r.UpdatedAt = "IN_PROGRESS", f.now()
	f.keys[k] = r
	return r, true, nil
}

func (f *fakeStore) getKey(_ context.Context, userID, key string) (idemRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.keys[userID+"|"+key]
	if !ok {
		return idemRow{}, ErrNotFound
	}
	return r, nil
}

func (f *fakeStore) takeOver(_ context.Context, userID, key string, staleAfter time.Duration) (idemRow, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := userID + "|" + key
	r, ok := f.keys[k]
	if !ok || !(r.State == "RETRYABLE" || (r.State == "IN_PROGRESS" && f.now().Sub(r.UpdatedAt) > staleAfter)) {
		return idemRow{}, false, nil
	}
	r.State, r.UpdatedAt = "IN_PROGRESS", f.now()
	f.keys[k] = r
	return r, true, nil
}

func (f *fakeStore) finishKey(_ context.Context, userID, key string, code int, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := userID + "|" + key
	r := f.keys[k]
	r.State, r.ResponseCode, r.ResponseBody, r.UpdatedAt = "DONE", code, body, f.now()
	f.keys[k] = r
	return nil
}

func (f *fakeStore) markRetryable(_ context.Context, userID, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := userID + "|" + key
	if r := f.keys[k]; r.State == "IN_PROGRESS" {
		r.State, r.UpdatedAt = "RETRYABLE", f.now()
		f.keys[k] = r
	}
	return nil
}

func (f *fakeStore) stuckKeys(_ context.Context, olderThan time.Duration, _ int) ([]idemRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []idemRow
	for _, r := range f.keys {
		if r.State != "DONE" && f.now().Sub(r.UpdatedAt) > olderThan {
			out = append(out, r)
		}
	}
	return out, nil
}

func (f *fakeStore) getOrder(_ context.Context, id string) (Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return o, nil
}

func (f *fakeStore) find(match func(Order) bool) (Order, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, o := range f.orders {
		if match(o) {
			return o, nil
		}
	}
	return Order{}, ErrNotFound
}

func (f *fakeStore) orderByReservation(_ context.Context, id string) (Order, error) {
	return f.find(func(o Order) bool { return o.ReservationID == id })
}

func (f *fakeStore) orderByPayment(_ context.Context, id string) (Order, error) {
	return f.find(func(o Order) bool { return id != "" && o.PaymentID == id })
}

func (f *fakeStore) insertOrder(_ context.Context, o Order, window time.Duration) (Order, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail(); err != nil {
		return Order{}, false, err
	}
	if got, ok := f.orders[o.ID]; ok {
		return got, false, nil
	}
	now := f.now()
	o.Status, o.PaymentStatus, o.PaymentDueAt, o.CreatedAt, o.UpdatedAt, o.Version = StatusPendingPayment, PaymentPending, now.Add(window), now, now, 1
	f.orders[o.ID] = o
	f.events = append(f.events, events.OrderCreated+" "+o.ID)
	return o, true, nil
}

func (f *fakeStore) setPaymentID(_ context.Context, orderID, paymentID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if o, ok := f.orders[orderID]; ok && o.PaymentID == "" {
		o.PaymentID = paymentID
		f.orders[orderID] = o
	}
	return nil
}

// applyOutcome mirrors Store.applyOutcome: dedupe, decide on the current
// order, apply, write the event; the mutex stands in for the row lock.
func (f *fakeStore) applyOutcome(_ context.Context, in paymentOutcome, decide func(Order) Decision) (outcomeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail(); err != nil {
		return outcomeResult{}, err
	}
	o, ok := f.orders[in.OrderID]
	if !ok {
		return outcomeResult{}, ErrNotFound
	}
	if _, seen := f.inbox[in.DedupeKey]; seen {
		return outcomeResult{Order: o, Decision: Decision{Applied: AppliedDuplicate}, Duplicate: true}, nil
	}
	d := decide(o)
	if d.Status != "" {
		o.Status, o.CancelReason = d.Status, d.CancelReason
	}
	if d.PaymentStatus != "" {
		o.PaymentStatus = d.PaymentStatus
	}
	if o.PaymentID == "" {
		o.PaymentID = in.PaymentID
	}
	if d.Changes() {
		o.Version++
		f.orders[o.ID] = o
	}
	if d.Event != "" {
		f.events = append(f.events, d.Event+" "+o.ID)
	}
	f.inbox[in.DedupeKey] = webhookDelivery{ReceivedAt: f.now(), Outcome: in.Outcome, Applied: d.Applied, DedupeKey: in.DedupeKey}
	return outcomeResult{Order: o, Decision: d}, nil
}

func (f *fakeStore) cancelForTimeout(_ context.Context, orderID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.orders[orderID]
	if !ok || o.Status != StatusPendingPayment {
		return false, nil
	}
	o.Status, o.PaymentStatus, o.CancelReason = StatusCancelled, PaymentFailed, CancelPaymentTimeout
	f.orders[orderID] = o
	f.events = append(f.events, events.OrderCancelled+" "+orderID)
	return true, nil
}

func (f *fakeStore) markRefunded(_ context.Context, orderID string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o, ok := f.orders[orderID]
	if !ok || o.PaymentStatus != PaymentSucceeded {
		return false, nil
	}
	o.PaymentStatus = PaymentRefunded
	f.orders[orderID] = o
	return true, nil
}

func (f *fakeStore) list(match func(Order) bool) []Order {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Order
	for _, o := range f.orders {
		if match(o) {
			out = append(out, o)
		}
	}
	return out
}

func (f *fakeStore) dueOrders(_ context.Context, _ int) ([]Order, error) {
	now := f.now()
	return f.list(func(o Order) bool { return o.Status == StatusPendingPayment && !o.PaymentDueAt.After(now) }), nil
}

func (f *fakeStore) ordersWithoutPayment(_ context.Context, _ time.Duration, _ int) ([]Order, error) {
	return f.list(func(o Order) bool { return o.Status == StatusPendingPayment && o.PaymentID == "" }), nil
}

func (f *fakeStore) refundsOwed(_ context.Context, _ int) ([]Order, error) {
	return f.list(func(o Order) bool {
		return o.Status == StatusCancelled && o.PaymentStatus == PaymentSucceeded && o.PaymentID != ""
	}), nil
}

func (f *fakeStore) webhookDeliveries(_ context.Context, _ string) ([]webhookDelivery, error) {
	return nil, nil
}

func (f *fakeStore) orderEvents(_ context.Context, _ string) ([]outboxRow, error) { return nil, nil }

func (f *fakeStore) eventsOf(orderID string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, e := range f.events {
		var typ, id string
		fmt.Sscan(e, &typ, &id)
		if id == orderID {
			out = append(out, typ)
		}
	}
	return out
}

type fakeInventory struct {
	mu    sync.Mutex
	err   error // returned by Hold when set
	holds map[string]string
}

func (f *fakeInventory) Hold(_ context.Context, reservationID, userID, orderID string) (heldReservation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return heldReservation{}, f.err
	}
	if f.holds == nil {
		f.holds = map[string]string{}
	}
	if prev, ok := f.holds[reservationID]; ok && prev != orderID {
		return heldReservation{}, &APIError{Status: http.StatusConflict, Code: "ALREADY_CHECKED_OUT", OrderID: prev}
	}
	f.holds[reservationID] = orderID
	return heldReservation{ReservationID: reservationID, StoreID: "s1", ProductID: "p1", UserID: userID, Qty: 2,
		Status: "CHECKOUT_PENDING", OrderID: orderID, UnitPrice: 14900, Currency: "INR"}, nil
}

func (f *fakeInventory) Trace(context.Context, string, []string) (reservationTrace, error) {
	return reservationTrace{}, errors.New("not used")
}

type fakePayments struct {
	mu        sync.Mutex
	createErr error
	getErr    error
	status    string // what Get reports
	created   int
	cancelled int
	refunded  int
}

func (f *fakePayments) Create(_ context.Context, o Order) (Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return Payment{}, f.createErr
	}
	f.created++
	return Payment{PaymentID: "pay_" + o.ID, OrderID: o.ID, Status: "pending"}, nil
}

func (f *fakePayments) Get(_ context.Context, id string) (Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return Payment{}, f.getErr
	}
	return Payment{PaymentID: id, Status: f.status}, nil
}

func (f *fakePayments) Cancel(_ context.Context, id string) (Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelled++
	if f.status == "pending" {
		f.status = "cancelled"
	}
	return Payment{PaymentID: id, Status: f.status}, nil
}

func (f *fakePayments) Refund(_ context.Context, id string) (Payment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refunded++
	f.status = "refunded"
	return Payment{PaymentID: id, Status: "refunded"}, nil
}

const testSecret = "whsec_test"

func newSaga() (*Service, *fakeStore, *fakeInventory, *fakePayments) {
	st, inv, pay := newFakeStore(), &fakeInventory{}, &fakePayments{status: "pending"}
	return NewService(st, inv, pay, Config{PaymentWindow: 2 * time.Minute, WebhookSecret: testSecret}), st, inv, pay
}

func orderOf(t *testing.T, r Response) Order {
	t.Helper()
	var o Order
	if err := json.Unmarshal(r.Body, &o); err != nil || o.ID == "" {
		t.Fatalf("response %d %s is not an order (%v)", r.Status, r.Body, err)
	}
	return o
}

func signedWebhook(t *testing.T, s *Service, payload map[string]any) WebhookResult {
	t.Helper()
	body, _ := json.Marshal(payload)
	return s.HandleWebhook(context.Background(), body, webhook.Sign(testSecret, time.Now(), body))
}

// ---------------------------------------------------------------- checkout

func TestCheckoutCreatesOneOrderAndReplaysTheSameAnswer(t *testing.T) {
	s, st, _, pay := newSaga()
	ctx := context.Background()
	first := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	o := orderOf(t, first)
	if first.Status != http.StatusCreated || o.Status != StatusPendingPayment || o.Amount != 29800 {
		t.Fatalf("first: %d %+v", first.Status, o)
	}
	again := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	if !again.Replayed || string(again.Body) != string(first.Body) {
		t.Fatalf("a repeat with the same key must replay the stored answer, got replayed=%v %s", again.Replayed, again.Body)
	}
	if pay.created != 1 {
		t.Fatalf("the provider was asked to charge %d times, want 1", pay.created)
	}
	if got := st.eventsOf(o.ID); fmt.Sprint(got) != fmt.Sprint([]string{events.OrderCreated}) {
		t.Fatalf("events = %v, want one order.created", got)
	}
}

func TestCheckoutRefusesAKeyReusedForAnotherReservation(t *testing.T) {
	s, _, _, _ := newSaga()
	ctx := context.Background()
	s.Checkout(ctx, "u1", "key-1", "res-1", "")
	r := s.Checkout(ctx, "u1", "key-1", "res-2", "")
	if r.Status != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d %s, want 422", r.Status, r.Body)
	}
}

func TestCheckoutRejectedByInventoryIsFinalAndReplayed(t *testing.T) {
	s, _, inv, _ := newSaga()
	ctx := context.Background()
	inv.err = &APIError{Status: http.StatusConflict, Code: "RESERVATION_EXPIRED", Message: "the hold ran out"}
	r := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	if r.Status != http.StatusConflict || !json.Valid(r.Body) {
		t.Fatalf("status = %d %s, want 409", r.Status, r.Body)
	}
	inv.err = nil // even if inventory would now say yes, the answer for this key is settled
	again := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	if again.Status != http.StatusConflict || !again.Replayed {
		t.Fatalf("replay: %d replayed=%v, want the stored 409", again.Status, again.Replayed)
	}
}

// A failure that is not an answer (inventory unreachable) is retryable, and
// the retry continues the same saga: the order id was fixed when the key
// was claimed, so no second order can appear.
func TestCheckoutRetriedAfterAnOutageKeepsTheSameOrderID(t *testing.T) {
	s, st, inv, _ := newSaga()
	ctx := context.Background()
	inv.err = errors.New("dial tcp: connection refused")
	r := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	if r.Status != http.StatusServiceUnavailable || r.RetryAfter == 0 {
		t.Fatalf("status = %d retry-after=%d, want 503 with Retry-After", r.Status, r.RetryAfter)
	}
	claimed, _ := st.getKey(ctx, "u1", "key-1")
	inv.err = nil
	ok := s.Checkout(ctx, "u1", "key-1", "res-1", "")
	if o := orderOf(t, ok); o.ID != claimed.OrderID {
		t.Fatalf("order id = %s, want the id claimed with the key (%s)", o.ID, claimed.OrderID)
	}
}

// The provider being down must not lose the order: it is created, and the
// payment is attempted again later (or the window cancels it).
func TestCheckoutWithTheProviderDownStillCreatesTheOrder(t *testing.T) {
	s, _, _, pay := newSaga()
	pay.createErr = errors.New("provider timeout")
	r := s.Checkout(context.Background(), "u1", "key-1", "res-1", "")
	o := orderOf(t, r)
	if r.Status != http.StatusCreated || o.PaymentID != "" || o.Status != StatusPendingPayment {
		t.Fatalf("got %d %+v, want 201, pending, no payment id yet", r.Status, o)
	}
}

func TestTwoTabsCheckingOutOneReservationGetOneOrder(t *testing.T) {
	s, _, _, _ := newSaga()
	ctx := context.Background()
	first := orderOf(t, s.Checkout(ctx, "u1", "tab-1", "res-1", ""))
	second := s.Checkout(ctx, "u1", "tab-2", "res-1", "")
	var body struct {
		Error   string `json:"error"`
		OrderID string `json:"order_id"`
	}
	_ = json.Unmarshal(second.Body, &body)
	if second.Status != http.StatusConflict || body.Error != "ALREADY_CHECKED_OUT" || body.OrderID != first.ID {
		t.Fatalf("second tab: %d %s, want 409 ALREADY_CHECKED_OUT pointing at %s", second.Status, second.Body, first.ID)
	}
}

// ---------------------------------------------------------------- outcomes

func TestWebhooksConfirmOnceAndIgnoreLateNews(t *testing.T) {
	s, st, _, _ := newSaga()
	o := orderOf(t, s.Checkout(context.Background(), "u1", "key-1", "res-1", ""))
	ok := map[string]any{"event_id": "evt_1", "type": "payment.succeeded", "order_id": o.ID, "payment_id": "pay_" + o.ID, "amount": o.Amount}

	r := signedWebhook(t, s, ok)
	if r.Status != http.StatusOK || r.Applied != AppliedConfirmed || r.OrderStatus != StatusConfirmed {
		t.Fatalf("first delivery: %+v", r)
	}
	if r = signedWebhook(t, s, ok); !r.Duplicate {
		t.Fatalf("the same delivery again must be a duplicate: %+v", r)
	}
	late := map[string]any{"event_id": "evt_2", "type": "payment.failed", "order_id": o.ID, "payment_id": "pay_" + o.ID, "amount": o.Amount}
	if r = signedWebhook(t, s, late); r.Applied != AppliedIgnored || r.OrderStatus != StatusConfirmed {
		t.Fatalf("a late failure must not un-confirm: %+v", r)
	}
	if got := st.eventsOf(o.ID); fmt.Sprint(got) != fmt.Sprint([]string{events.OrderCreated, events.OrderConfirmed}) {
		t.Fatalf("events = %v, want created then confirmed, once each", got)
	}
}

func TestWebhookRejectsBadSignaturesAndWrongAmounts(t *testing.T) {
	s, _, _, _ := newSaga()
	o := orderOf(t, s.Checkout(context.Background(), "u1", "key-1", "res-1", ""))
	body, _ := json.Marshal(map[string]any{"event_id": "evt_1", "type": "payment.succeeded", "order_id": o.ID})
	if r := s.HandleWebhook(context.Background(), body, webhook.Sign("wrong-secret", time.Now(), body)); r.Status != http.StatusUnauthorized {
		t.Fatalf("bad signature: %+v", r)
	}
	if r := signedWebhook(t, s, map[string]any{"event_id": "evt_2", "type": "payment.succeeded", "order_id": o.ID, "amount": 1}); r.Status != http.StatusBadRequest {
		t.Fatalf("wrong amount: %+v", r)
	}
}

func TestDeclinedPaymentCancelsAndReleasesStock(t *testing.T) {
	s, st, _, _ := newSaga()
	o := orderOf(t, s.Checkout(context.Background(), "u1", "key-1", "res-1", ""))
	r := signedWebhook(t, s, map[string]any{"event_id": "evt_1", "type": "payment.failed", "order_id": o.ID, "amount": o.Amount})
	if r.Applied != AppliedCancelled || r.OrderStatus != StatusCancelled {
		t.Fatalf("got %+v", r)
	}
	if got := st.eventsOf(o.ID); got[len(got)-1] != events.OrderCancelled {
		t.Fatalf("events = %v, want order.cancelled last (inventory returns the units)", got)
	}
}

// ---------------------------------------------------------------- timeouts

func dueNow(st *fakeStore, id string) {
	st.mu.Lock()
	o := st.orders[id]
	o.PaymentDueAt = time.Now().Add(-time.Second)
	st.orders[id] = o
	st.mu.Unlock()
}

// At the deadline the saga asks the provider before giving up: a webhook may
// have been lost while the payment in fact went through.
func TestTimeoutAsksTheProviderFirst(t *testing.T) {
	s, st, _, pay := newSaga()
	ctx := context.Background()
	o := orderOf(t, s.Checkout(ctx, "u1", "key-1", "res-1", ""))
	dueNow(st, o.ID)
	pay.status = "succeeded"
	s.settleDue(ctx, mustOrder(t, st, o.ID))
	if got := mustOrder(t, st, o.ID); got.Status != StatusConfirmed {
		t.Fatalf("status = %s, want CONFIRMED (recovered from the provider)", got.Status)
	}
	if pay.cancelled != 0 {
		t.Fatal("a payment that succeeded must not be cancelled")
	}
}

func TestTimeoutCancelsAStillPendingPaymentAndReleasesStock(t *testing.T) {
	s, st, _, pay := newSaga()
	ctx := context.Background()
	o := orderOf(t, s.Checkout(ctx, "u1", "key-1", "res-1", ""))
	dueNow(st, o.ID)
	s.settleDue(ctx, mustOrder(t, st, o.ID))
	got := mustOrder(t, st, o.ID)
	if got.Status != StatusCancelled || got.CancelReason != CancelPaymentTimeout || pay.cancelled != 1 {
		t.Fatalf("got %+v, cancels at provider = %d; want CANCELLED/PAYMENT_TIMEOUT after cancelling at the provider", got, pay.cancelled)
	}
	if ev := st.eventsOf(o.ID); ev[len(ev)-1] != events.OrderCancelled {
		t.Fatalf("events = %v, want order.cancelled", ev)
	}
}

func TestTimeoutWithTheProviderUnreachableStillCancels(t *testing.T) {
	s, st, _, pay := newSaga()
	ctx := context.Background()
	o := orderOf(t, s.Checkout(ctx, "u1", "key-1", "res-1", ""))
	dueNow(st, o.ID)
	pay.getErr = errors.New("provider unreachable")
	s.settleDue(ctx, mustOrder(t, st, o.ID))
	if got := mustOrder(t, st, o.ID); got.Status != StatusCancelled {
		t.Fatalf("status = %s, want CANCELLED (a later success is refunded)", got.Status)
	}
}

// Money that arrives after the order was cancelled is refunded, exactly once.
func TestLateSuccessAfterTimeoutIsRefundedOnce(t *testing.T) {
	s, st, _, pay := newSaga()
	ctx := context.Background()
	o := orderOf(t, s.Checkout(ctx, "u1", "key-1", "res-1", ""))
	if ok, _ := s.cancelForTimeout(ctx, o.ID); !ok {
		t.Fatal("timeout cancel failed")
	}
	late := map[string]any{"event_id": "evt_late", "type": "payment.succeeded", "order_id": o.ID, "payment_id": "pay_" + o.ID, "amount": o.Amount}
	if r := signedWebhook(t, s, late); r.Applied != AppliedRefundRequested || r.OrderStatus != StatusCancelled {
		t.Fatalf("late success: %+v", r)
	}
	if r := signedWebhook(t, s, late); !r.Duplicate {
		t.Fatalf("the same late success again must be a duplicate: %+v", r)
	}
	owed, _ := st.refundsOwed(ctx, 10)
	if len(owed) != 1 {
		t.Fatalf("refunds owed = %d, want 1", len(owed))
	}
	for _, x := range owed { // what one pass of RunRefunds does
		if p, err := pay.Refund(ctx, x.PaymentID); err == nil && p.Status == "refunded" {
			_, _ = st.markRefunded(ctx, x.ID)
		}
	}
	if got := mustOrder(t, st, o.ID); got.PaymentStatus != PaymentRefunded || pay.refunded != 1 {
		t.Fatalf("got %+v after %d refunds, want REFUNDED once", got, pay.refunded)
	}
	if owed, _ = st.refundsOwed(ctx, 10); len(owed) != 0 {
		t.Fatalf("still owed after the refund: %v", owed)
	}
}

func mustOrder(t *testing.T, st *fakeStore, id string) Order {
	t.Helper()
	o, err := st.getOrder(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return o
}
