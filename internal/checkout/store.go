package checkout

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/outbox"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Store holds the checkout database operations.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool exposes the pool (tests).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// idemRow is one Idempotency-Key record.
type idemRow struct {
	UserID        string
	Key           string
	RequestHash   string
	ReservationID string
	OrderID       string
	State         string
	ResponseCode  int
	ResponseBody  []byte
	UpdatedAt     time.Time
}

const idemCols = `user_id, idem_key, request_hash, reservation_id, order_id::text, state,
	coalesce(response_code, 0), coalesce(response_body::text, ''), updated_at`

func scanIdem(row pgx.Row) (idemRow, error) {
	var r idemRow
	var body string
	err := row.Scan(&r.UserID, &r.Key, &r.RequestHash, &r.ReservationID, &r.OrderID, &r.State,
		&r.ResponseCode, &body, &r.UpdatedAt)
	r.ResponseBody = []byte(body)
	return r, err
}

// claimKey records a new Idempotency-Key. claimed is false when the key
// already existed; the existing row is returned then.
func (s *Store) claimKey(ctx context.Context, r idemRow) (idemRow, bool, error) {
	got, err := scanIdem(s.pool.QueryRow(ctx, `
		INSERT INTO idempotency_keys (user_id, idem_key, request_hash, reservation_id, order_id, state)
		VALUES ($1, $2, $3, $4, $5, 'IN_PROGRESS')
		ON CONFLICT (user_id, idem_key) DO NOTHING
		RETURNING `+idemCols, r.UserID, r.Key, r.RequestHash, r.ReservationID, r.OrderID))
	if err == nil {
		return got, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return idemRow{}, false, err
	}
	got, err = s.getKey(ctx, r.UserID, r.Key)
	return got, false, err
}

func (s *Store) getKey(ctx context.Context, userID, key string) (idemRow, error) {
	return scanIdem(s.pool.QueryRow(ctx, `SELECT `+idemCols+` FROM idempotency_keys WHERE user_id = $1 AND idem_key = $2`, userID, key))
}

// takeOver claims a key whose previous attempt failed transiently or went
// silent (a crashed process). Only one caller can win.
func (s *Store) takeOver(ctx context.Context, userID, key string, staleAfter time.Duration) (idemRow, bool, error) {
	r, err := scanIdem(s.pool.QueryRow(ctx, `
		UPDATE idempotency_keys SET state = 'IN_PROGRESS', updated_at = now()
		 WHERE user_id = $1 AND idem_key = $2
		   AND (state = 'RETRYABLE' OR (state = 'IN_PROGRESS' AND updated_at < now() - make_interval(secs => $3)))
		RETURNING `+idemCols, userID, key, staleAfter.Seconds()))
	if errors.Is(err, pgx.ErrNoRows) {
		return idemRow{}, false, nil
	}
	return r, err == nil, err
}

func (s *Store) finishKey(ctx context.Context, userID, key string, code int, body []byte) error {
	_, err := s.pool.Exec(ctx, `UPDATE idempotency_keys SET state = 'DONE', response_code = $3, response_body = $4, updated_at = now()
		WHERE user_id = $1 AND idem_key = $2`, userID, key, code, string(body))
	return err
}

func (s *Store) markRetryable(ctx context.Context, userID, key string) error {
	_, err := s.pool.Exec(ctx, `UPDATE idempotency_keys SET state = 'RETRYABLE', updated_at = now()
		WHERE user_id = $1 AND idem_key = $2 AND state = 'IN_PROGRESS'`, userID, key)
	return err
}

// stuckKeys returns keys whose checkout stopped half way, for the recovery loop.
func (s *Store) stuckKeys(ctx context.Context, olderThan time.Duration, limit int) ([]idemRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+idemCols+` FROM idempotency_keys
		WHERE state <> 'DONE' AND updated_at < now() - make_interval(secs => $1)
		ORDER BY updated_at LIMIT $2`, olderThan.Seconds(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []idemRow
	for rows.Next() {
		r, err := scanIdem(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

const orderCols = `order_id::text, status, reservation_id::text, user_id, store_id, product_id, qty, amount, currency,
	coalesce(payment_id, ''), payment_status, coalesce(cancel_reason, ''), payment_due_at, created_at, updated_at,
	version, coalesce(mock_scenario, ''), coalesce(correlation_id, '')`

func scanOrder(row pgx.Row) (Order, error) {
	var o Order
	err := row.Scan(&o.ID, &o.Status, &o.ReservationID, &o.UserID, &o.StoreID, &o.ProductID, &o.Qty, &o.Amount,
		&o.Currency, &o.PaymentID, &o.PaymentStatus, &o.CancelReason, &o.PaymentDueAt, &o.CreatedAt, &o.UpdatedAt,
		&o.Version, &o.MockScenario, &o.CorrelationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	return o, err
}

func (s *Store) getOrder(ctx context.Context, id string) (Order, error) {
	if !isUUID(id) {
		return Order{}, ErrNotFound
	}
	return scanOrder(s.pool.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE order_id = $1`, id))
}

func (s *Store) orderByReservation(ctx context.Context, reservationID string) (Order, error) {
	if !isUUID(reservationID) {
		return Order{}, ErrNotFound
	}
	return scanOrder(s.pool.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE reservation_id = $1`, reservationID))
}

func (s *Store) orderByPayment(ctx context.Context, paymentID string) (Order, error) {
	return scanOrder(s.pool.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE payment_id = $1`, paymentID))
}

func lockOrder(ctx context.Context, tx pgx.Tx, id string) (Order, error) {
	return scanOrder(tx.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE order_id = $1 FOR UPDATE`, id))
}

// insertOrder creates the order and its OrderCreated event in one
// transaction. inserted is false when the order already existed (a resumed
// checkout).
func (s *Store) insertOrder(ctx context.Context, o Order, window time.Duration) (Order, bool, error) {
	var out Order
	inserted := false
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		out, err = scanOrder(tx.QueryRow(ctx, `
			INSERT INTO orders (order_id, reservation_id, user_id, store_id, product_id, qty, amount, currency,
			                    status, payment_due_at, mock_scenario, correlation_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'PENDING_PAYMENT', now() + make_interval(secs => $9),
			        nullif($10, ''), nullif($11, ''))
			ON CONFLICT (order_id) DO NOTHING
			RETURNING `+orderCols,
			o.ID, o.ReservationID, o.UserID, o.StoreID, o.ProductID, o.Qty, o.Amount, o.Currency, window.Seconds(),
			o.MockScenario, reqctx.CorrelationID(ctx)))
		if errors.Is(err, ErrNotFound) { // conflict on order_id: already created
			out, err = scanOrder(tx.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE order_id = $1`, o.ID))
			return err
		}
		if err != nil {
			return err
		}
		inserted = true
		return emit(ctx, tx, events.OrderCreated, out, "")
	})
	return out, inserted, err
}

func (s *Store) setPaymentID(ctx context.Context, orderID, paymentID string) error {
	_, err := s.pool.Exec(ctx, `UPDATE orders SET payment_id = $2, updated_at = now()
		WHERE order_id = $1 AND payment_id IS NULL`, orderID, paymentID)
	return err
}

// orderEventPayload is the payload of every order event.
type orderEventPayload struct {
	OrderID       string    `json:"order_id"`
	ReservationID string    `json:"reservation_id"`
	UserID        string    `json:"user_id"`
	StoreID       string    `json:"store_id"`
	ProductID     string    `json:"product_id"`
	Qty           int       `json:"qty"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	PaymentID     string    `json:"payment_id,omitempty"`
	Status        string    `json:"status"`
	PaymentDueAt  time.Time `json:"payment_due_at"`
	CancelReason  string    `json:"cancel_reason,omitempty"`
	RefundReason  string    `json:"refund_reason,omitempty"`
}

func emit(ctx context.Context, tx pgx.Tx, eventType string, o Order, refundReason string) error {
	ev, err := events.New(ctx, "checkout-service", events.TopicOrders, events.ProductKey(o.StoreID, o.ProductID),
		eventType, o.ID, int64(o.Version), orderEventPayload{
			OrderID: o.ID, ReservationID: o.ReservationID, UserID: o.UserID, StoreID: o.StoreID, ProductID: o.ProductID,
			Qty: o.Qty, Amount: o.Amount, Currency: o.Currency, PaymentID: o.PaymentID, Status: o.Status,
			PaymentDueAt: o.PaymentDueAt, CancelReason: o.CancelReason, RefundReason: refundReason,
		})
	if err != nil {
		return err
	}
	return outbox.Insert(ctx, tx, ev)
}

// transition applies a compare-and-set status change: it only succeeds when
// the order is still in fromStatus. It returns the updated order.
func transition(ctx context.Context, tx pgx.Tx, id, fromStatus, toStatus, paymentStatus, cancelReason, paymentID string) (Order, error) {
	return scanOrder(tx.QueryRow(ctx, `
		UPDATE orders
		   SET status = $3, payment_status = $4, cancel_reason = nullif($5, ''),
		       payment_id = coalesce(payment_id, nullif($6, '')),
		       version = version + 1, updated_at = now()
		 WHERE order_id = $1 AND status = $2
		RETURNING `+orderCols, id, fromStatus, toStatus, paymentStatus, cancelReason, paymentID))
}

func setPaymentStatus(ctx context.Context, tx pgx.Tx, id, paymentStatus, paymentID string) (Order, error) {
	return scanOrder(tx.QueryRow(ctx, `
		UPDATE orders SET payment_status = $2, payment_id = coalesce(payment_id, nullif($3, '')),
		       version = version + 1, updated_at = now()
		 WHERE order_id = $1
		RETURNING `+orderCols, id, paymentStatus, paymentID))
}

// recordPaymentEvent stores a webhook in the inbox. fresh is false when the
// same delivery was already recorded.
func recordPaymentEvent(ctx context.Context, tx pgx.Tx, key, orderID, paymentID, outcome string, body []byte) (bool, error) {
	if !json.Valid(body) {
		body = []byte(`{}`)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO payment_events (dedupe_key, order_id, payment_id, outcome, applied, body)
		VALUES ($1, nullif($2, '')::uuid, nullif($3, ''), $4, 'pending', $5)
		ON CONFLICT (dedupe_key) DO NOTHING`, key, orderID, paymentID, outcome, string(body))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func setApplied(ctx context.Context, tx pgx.Tx, key, applied string) error {
	_, err := tx.Exec(ctx, `UPDATE payment_events SET applied = $2 WHERE dedupe_key = $1`, key, applied)
	return err
}

func (s *Store) dueOrders(ctx context.Context, limit int) ([]Order, error) {
	return s.listOrders(ctx, `SELECT `+orderCols+` FROM orders
		WHERE status = 'PENDING_PAYMENT' AND payment_due_at <= now() ORDER BY payment_due_at LIMIT $1`, limit)
}

func (s *Store) ordersWithoutPayment(ctx context.Context, olderThan time.Duration, limit int) ([]Order, error) {
	return s.listOrders(ctx, `SELECT `+orderCols+` FROM orders
		WHERE status = 'PENDING_PAYMENT' AND payment_id IS NULL
		  AND created_at < now() - make_interval(secs => $2) ORDER BY created_at LIMIT $1`, limit, olderThan.Seconds())
}

func (s *Store) refundsOwed(ctx context.Context, limit int) ([]Order, error) {
	return s.listOrders(ctx, `SELECT `+orderCols+` FROM orders
		WHERE status = 'CANCELLED' AND payment_status = 'SUCCEEDED' AND payment_id IS NOT NULL
		ORDER BY updated_at LIMIT $1`, limit)
}

func (s *Store) listOrders(ctx context.Context, sql string, args ...any) ([]Order, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Order
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
		}
	}
	return true
}

// applyOutcome records a payment outcome in the webhook inbox and applies
// decide's answer for the order, all in one transaction: the inbox row,
// the order's compare-and-set and the outbox event commit together or not
// at all. The order row is locked first, so two outcomes for one order
// (a webhook and the timeout loop, say) are applied one after the other.
// A delivery already in the inbox changes nothing.
func (s *Store) applyOutcome(ctx context.Context, in paymentOutcome, decide func(Order) Decision) (outcomeResult, error) {
	var res outcomeResult
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		res = outcomeResult{}
		fresh, err := recordPaymentEvent(ctx, tx, in.DedupeKey, in.OrderID, in.PaymentID, in.Outcome, in.Body)
		if err != nil {
			return err
		}
		o, err := lockOrder(ctx, tx, in.OrderID)
		if err != nil {
			return err
		}
		if !fresh {
			res = outcomeResult{Order: o, Decision: Decision{Applied: AppliedDuplicate}, Duplicate: true}
			return nil
		}
		d := decide(o)
		switch {
		case d.Status != "":
			o, err = transition(ctx, tx, o.ID, o.Status, d.Status, d.PaymentStatus, d.CancelReason, in.PaymentID)
		case d.PaymentStatus != "":
			o, err = setPaymentStatus(ctx, tx, o.ID, d.PaymentStatus, in.PaymentID)
		}
		if err != nil {
			return err
		}
		if d.Event != "" {
			if err := emit(ctx, tx, d.Event, o, d.RefundReason); err != nil {
				return err
			}
		}
		res = outcomeResult{Order: o, Decision: d}
		return setApplied(ctx, tx, in.DedupeKey, d.Applied)
	})
	return res, err
}

// cancelForTimeout cancels an order still waiting for its payment, and
// writes order.cancelled so inventory returns the units. It reports false
// when the order was already decided.
func (s *Store) cancelForTimeout(ctx context.Context, orderID string) (bool, error) {
	cancelled := false
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		cancelled = false
		o, err := transition(ctx, tx, orderID, StatusPendingPayment, StatusCancelled, PaymentFailed, CancelPaymentTimeout, "")
		if errors.Is(err, ErrNotFound) {
			return nil // already decided
		}
		if err != nil {
			return err
		}
		cancelled = true
		return emit(ctx, tx, events.OrderCancelled, o, "")
	})
	return cancelled, err
}

// markRefunded records that a late payment was refunded. It reports false
// when there was nothing to mark (already refunded, or never succeeded).
func (s *Store) markRefunded(ctx context.Context, orderID string) (bool, error) {
	marked := false
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		marked = false
		cur, err := lockOrder(ctx, tx, orderID)
		if err != nil || cur.PaymentStatus != PaymentSucceeded {
			return err
		}
		_, err = setPaymentStatus(ctx, tx, orderID, PaymentRefunded, "")
		marked = err == nil
		return err
	})
	return marked, err
}

// webhookDeliveries lists an order's webhook inbox, oldest first.
func (s *Store) webhookDeliveries(ctx context.Context, orderID string) ([]webhookDelivery, error) {
	rows, err := s.pool.Query(ctx, `SELECT received_at, outcome, applied, dedupe_key
		FROM payment_events WHERE order_id = $1 ORDER BY received_at`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []webhookDelivery
	for rows.Next() {
		var d webhookDelivery
		if err := rows.Scan(&d.ReceivedAt, &d.Outcome, &d.Applied, &d.DedupeKey); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// orderEvents lists an order's events from the outbox (kept a day after
// publishing), in the order they were written.
func (s *Store) orderEvents(ctx context.Context, orderID string) ([]outboxRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT event_id::text, event_type, created_at, published_at,
		       coalesce(envelope->'payload'->>'cancel_reason', ''), coalesce(envelope->'payload'->>'refund_reason', '')
		  FROM outbox WHERE envelope->>'aggregate_id' = $1 ORDER BY id`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.eventID, &r.eventType, &r.createdAt, &r.publishedAt, &r.cancelReason, &r.refund); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
