package checkout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/webhook"
)

var (
	sagaSteps = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "checkout_saga_total",
		Help: "Saga transitions: created, confirmed, cancelled_payment_failed, cancelled_payment_timeout, refund_requested, refunded.",
	}, []string{"transition"})
	checkoutResults = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "checkout_requests_total",
		Help: "POST /api/checkout results by outcome.",
	}, []string{"outcome"})
	webhookResults = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_webhooks_total",
		Help: "Payment webhooks by result: applied, duplicate, ignored, invalid_signature, stale_signature, unknown_order, bad_request, amount_mismatch.",
	}, []string{"result"})
	providerErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "payment_provider_errors_total",
		Help: "Failed calls to the payment provider, by operation.",
	}, []string{"op"})
)

// Config holds checkout settings.
type Config struct {
	PaymentWindow    time.Duration // how long an order waits for a payment outcome
	WebhookSecret    string
	WebhookTolerance time.Duration
	MockControls     bool // honour X-Mock-Payment (demo and test runs only)
}

// Service runs the checkout saga. It depends on interfaces (ports.go), not
// on Postgres or HTTP: the production wiring passes Store, InventoryClient
// and PaymentClient; the tests pass fakes.
type Service struct {
	store OrderStore
	inv   Inventory
	pay   PaymentProvider
	cfg   Config
}

// NewService returns a Service.
func NewService(store OrderStore, inv Inventory, pay PaymentProvider, cfg Config) *Service {
	if cfg.WebhookTolerance == 0 {
		cfg.WebhookTolerance = webhook.DefaultTolerance
	}
	return &Service{store: store, inv: inv, pay: pay, cfg: cfg}
}

// Response is a stored HTTP response, replayed for a repeated key.
type Response struct {
	Status     int
	Body       []byte
	Replayed   bool
	RetryAfter int
}

func jsonResponse(status int, v any) Response {
	b, _ := json.Marshal(v)
	return Response{Status: status, Body: b}
}

func errorResponse(ctx context.Context, status int, code, msg, orderID string) Response {
	return jsonResponse(status, map[string]any{
		"error": code, "message": msg, "order_id": orderID, "correlation_id": reqctx.CorrelationID(ctx),
	})
}

// Checkout handles POST /api/checkout.
//
// The Idempotency-Key row is written before any side effect and carries the
// order id, so every retry of the same key (or the recovery loop after a
// crash) resumes the same saga with the same ids: the inventory hold and the
// provider charge are both keyed by that order id, and so cannot happen twice.
func (s *Service) Checkout(ctx context.Context, userID, key, reservationID, scenario string) Response {
	hash := requestHash(reservationID, scenario)
	row, claimed, err := s.store.claimKey(ctx, idemRow{
		UserID: userID, Key: key, RequestHash: hash, ReservationID: reservationID, OrderID: reqctx.NewID(),
	})
	if err != nil {
		return s.unavailable(ctx, err)
	}
	if !claimed {
		if row.RequestHash != hash {
			checkoutResults.WithLabelValues("key_reused").Inc()
			return errorResponse(ctx, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED",
				"this Idempotency-Key was used with a different request", "")
		}
		if row.State == "DONE" {
			checkoutResults.WithLabelValues("replayed").Inc()
			return Response{Status: row.ResponseCode, Body: row.ResponseBody, Replayed: true}
		}
		took, ok, err := s.store.takeOver(ctx, userID, key, 30*time.Second)
		if err != nil {
			return s.unavailable(ctx, err)
		}
		if !ok {
			return s.waitForKey(ctx, userID, key)
		}
		row = took
	}
	return s.run(ctx, row, scenario)
}

// run executes (or resumes) the saga for a claimed key and stores the result.
func (s *Service) run(ctx context.Context, row idemRow, scenario string) Response {
	resp, final := s.saga(ctx, row, scenario)
	if final {
		if err := s.store.finishKey(ctx, row.UserID, row.Key, resp.Status, resp.Body); err != nil {
			logx.From(ctx).Error("could not store idempotent response", "error", err.Error())
		}
	} else {
		_ = s.store.markRetryable(ctx, row.UserID, row.Key)
	}
	return resp
}

// saga returns the response and whether it is final (stored for replays).
func (s *Service) saga(ctx context.Context, row idemRow, scenario string) (Response, bool) {
	order, err := s.store.getOrder(ctx, row.OrderID)
	if errors.Is(err, ErrNotFound) {
		// Step 1: hold the reservation for this order id (idempotent).
		held, err := s.inv.Hold(ctx, row.ReservationID, row.UserID, row.OrderID)
		var apiErr *APIError
		switch {
		case errors.As(err, &apiErr):
			checkoutResults.WithLabelValues("rejected_" + strings.ToLower(apiErr.Code)).Inc()
			code, msg := apiErr.Code, apiErr.Message
			if code == "" {
				code, msg = "REJECTED", "the reservation cannot be checked out"
			}
			if apiErr.Status == http.StatusNotFound {
				code, msg = "NOT_FOUND", "reservation not found"
			}
			return errorResponse(ctx, apiErr.Status, code, msg, apiErr.OrderID), true
		case err != nil:
			checkoutResults.WithLabelValues("inventory_unavailable").Inc()
			return s.unavailable(ctx, err), false
		}

		// Step 2: create the order (PENDING_PAYMENT) and its OrderCreated event.
		var inserted bool
		order, inserted, err = s.store.insertOrder(ctx, Order{
			ID: row.OrderID, ReservationID: row.ReservationID, UserID: row.UserID,
			StoreID: held.StoreID, ProductID: held.ProductID, Qty: held.Qty,
			Amount: held.UnitPrice * int64(held.Qty), Currency: held.Currency, MockScenario: scenario,
		}, s.cfg.PaymentWindow)
		if err != nil {
			return s.unavailable(ctx, err), false
		}
		if inserted {
			sagaSteps.WithLabelValues("created").Inc()
		}
	} else if err != nil {
		return s.unavailable(ctx, err), false
	}

	// Step 3: ask the provider to charge (idempotent by order id). If the
	// provider is down, the order still exists; the retry loop charges it
	// later, and the payment window cancels it if that never works.
	if order.PaymentID == "" && order.Status == StatusPendingPayment {
		if p, err := s.pay.Create(ctx, order); err == nil && p.PaymentID != "" {
			if err := s.store.setPaymentID(ctx, order.ID, p.PaymentID); err == nil {
				order.PaymentID = p.PaymentID
			}
		} else {
			providerErrors.WithLabelValues("create").Inc()
			logx.From(ctx).Warn("payment creation failed; will retry", "order_id", order.ID, "error", errString(err))
		}
	}
	checkoutResults.WithLabelValues("created").Inc()
	return jsonResponse(http.StatusCreated, order), true
}

func (s *Service) waitForKey(ctx context.Context, userID, key string) Response {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return errorResponse(ctx, http.StatusServiceUnavailable, "CANCELLED", "request cancelled", "")
		case <-time.After(50 * time.Millisecond):
		}
		row, err := s.store.getKey(ctx, userID, key)
		if err == nil && row.State == "DONE" {
			checkoutResults.WithLabelValues("replayed").Inc()
			return Response{Status: row.ResponseCode, Body: row.ResponseBody, Replayed: true}
		}
	}
	checkoutResults.WithLabelValues("in_progress").Inc()
	r := errorResponse(ctx, http.StatusConflict, "IDEMPOTENCY_IN_PROGRESS", "a request with this Idempotency-Key is still running", "")
	r.RetryAfter = 1
	return r
}

func (s *Service) unavailable(ctx context.Context, err error) Response {
	logx.From(ctx).Error("checkout step failed", "error", errString(err))
	r := errorResponse(ctx, http.StatusServiceUnavailable, "UNAVAILABLE", "checkout is temporarily unavailable, retry with the same Idempotency-Key", "")
	r.RetryAfter = 1
	return r
}

func requestHash(reservationID, scenario string) string {
	h := sha256.Sum256([]byte("POST /api/checkout\n" + reservationID + "\n" + scenario))
	return hex.EncodeToString(h[:])
}

// GetOrder returns an order. With a user id, the user must own it.
func (s *Service) GetOrder(ctx context.Context, id, userID string) (Order, error) {
	o, err := s.store.getOrder(ctx, id)
	if err != nil {
		return Order{}, err
	}
	if userID != "" && o.UserID != userID {
		return Order{}, ErrForbidden
	}
	return o, nil
}

// WebhookResult is the outcome of one webhook delivery.
type WebhookResult struct {
	Status      int    `json:"-"`
	Received    bool   `json:"received"`
	Duplicate   bool   `json:"duplicate"`
	OrderID     string `json:"order_id,omitempty"`
	OrderStatus string `json:"order_status,omitempty"`
	Applied     string `json:"applied,omitempty"`
	Error       string `json:"error,omitempty"`
	Message     string `json:"message,omitempty"`
}

// HandleWebhook verifies and applies a payment webhook.
func (s *Service) HandleWebhook(ctx context.Context, body []byte, signature string) WebhookResult {
	if err := webhook.Verify(s.cfg.WebhookSecret, signature, body, time.Now(), s.cfg.WebhookTolerance); err != nil {
		result := "invalid_signature"
		if errors.Is(err, webhook.ErrStale) {
			result = "stale_signature"
		}
		webhookResults.WithLabelValues(result).Inc()
		logx.From(ctx).Warn("webhook rejected", "reason", err.Error())
		return WebhookResult{Status: http.StatusUnauthorized, Error: "INVALID_SIGNATURE", Message: err.Error()}
	}
	ev, ok := parseWebhook(body)
	if !ok {
		webhookResults.WithLabelValues("bad_request").Inc()
		return WebhookResult{Status: http.StatusBadRequest, Error: "INVALID_REQUEST", Message: "body is not a JSON object"}
	}
	order, err := s.findOrder(ctx, ev)
	if errors.Is(err, ErrNotFound) {
		webhookResults.WithLabelValues("unknown_order").Inc()
		return WebhookResult{Status: http.StatusNotFound, Error: "ORDER_NOT_FOUND", Message: "no order matches this webhook"}
	}
	if err != nil {
		return WebhookResult{Status: http.StatusServiceUnavailable, Error: "UNAVAILABLE", Message: "try again"}
	}
	if ev.Amount != nil && *ev.Amount != order.Amount {
		webhookResults.WithLabelValues("amount_mismatch").Inc()
		logx.From(ctx).Warn("webhook amount mismatch", "order_id", order.ID, "webhook_amount", *ev.Amount, "order_amount", order.Amount)
		return WebhookResult{Status: http.StatusBadRequest, Error: "AMOUNT_MISMATCH", Message: "amount does not match the order"}
	}
	res, err := s.applyOutcome(ctx, order.ID, ev.DedupeKey(), ev.PaymentID, ev.Outcome, body)
	if err != nil {
		logx.From(ctx).Error("webhook apply failed", "order_id", order.ID, "error", err.Error())
		return WebhookResult{Status: http.StatusServiceUnavailable, Error: "UNAVAILABLE", Message: "try again"}
	}
	if res.Duplicate {
		webhookResults.WithLabelValues("duplicate").Inc()
	} else if res.Applied == AppliedIgnored {
		webhookResults.WithLabelValues("ignored").Inc()
	} else {
		webhookResults.WithLabelValues("applied").Inc()
	}
	res.Status = http.StatusOK
	return res
}

func (s *Service) findOrder(ctx context.Context, ev webhookEvent) (Order, error) {
	if ev.OrderID != "" {
		if o, err := s.store.getOrder(ctx, ev.OrderID); !errors.Is(err, ErrNotFound) {
			return o, err
		}
	}
	if ev.PaymentID != "" {
		if o, err := s.store.orderByPayment(ctx, ev.PaymentID); !errors.Is(err, ErrNotFound) {
			return o, err
		}
	}
	if ev.ReservationID != "" {
		return s.store.orderByReservation(ctx, ev.ReservationID)
	}
	return Order{}, ErrNotFound
}

// applyOutcome records a payment outcome and moves the order (see decide
// for the rules). The store applies the decision in one transaction with
// the inbox row and the outbox event; this method adds the metrics and the
// log line.
func (s *Service) applyOutcome(ctx context.Context, orderID, dedupeKey, paymentID, outcome string, body []byte) (WebhookResult, error) {
	r, err := s.store.applyOutcome(ctx, paymentOutcome{
		OrderID: orderID, DedupeKey: dedupeKey, PaymentID: paymentID, Outcome: outcome, Body: body,
	}, decideFor(outcome))
	if err != nil {
		return WebhookResult{}, err
	}
	res := WebhookResult{Received: true, OrderID: orderID, Duplicate: r.Duplicate, OrderStatus: r.Order.Status, Applied: r.Decision.Applied}
	if !r.Duplicate {
		switch r.Decision.Applied {
		case AppliedConfirmed:
			sagaSteps.WithLabelValues("confirmed").Inc()
		case AppliedCancelled:
			sagaSteps.WithLabelValues("cancelled_payment_failed").Inc()
		case AppliedRefundRequested:
			sagaSteps.WithLabelValues("refund_requested").Inc()
		case AppliedRefunded:
			sagaSteps.WithLabelValues("refunded").Inc()
		}
		if r.Decision.Applied != AppliedIgnored {
			logx.From(ctx).Info("payment outcome applied", "order_id", orderID, "outcome", outcome, "applied", r.Decision.Applied)
		}
	}
	return res, nil
}

// cancelForTimeout cancels an order whose payment window passed.
func (s *Service) cancelForTimeout(ctx context.Context, orderID string) (bool, error) {
	cancelled, err := s.store.cancelForTimeout(ctx, orderID)
	if cancelled {
		sagaSteps.WithLabelValues("cancelled_payment_timeout").Inc()
		logx.From(ctx).Info("order cancelled: payment window passed", "order_id", orderID)
	}
	return cancelled, err
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
