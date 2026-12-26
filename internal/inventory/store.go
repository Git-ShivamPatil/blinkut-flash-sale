package inventory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/outbox"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Store runs every inventory change as one Postgres transaction that also
// writes the matching event to the outbox.
//
// Lock order, to stay free of deadlocks: a transaction that touches an
// existing reservation locks the reservation row first and the stock row
// second. Reserve locks only the stock row (the reservation row is new).
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a Store on pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// ReserveInput is one reservation request.
type ReserveInput struct {
	UserID         string
	StoreID        string
	ProductID      string
	Qty            int
	TTL            time.Duration
	IdempotencyKey string
}

const reservationCols = `reservation_id::text, store_id, product_id, user_id, qty, status,
	coalesce(order_id::text, ''), coalesce(release_reason, ''), expires_at, hold_until, created_at, epoch`

func scanReservation(row pgx.Row) (Reservation, error) {
	var r Reservation
	err := row.Scan(&r.ID, &r.StoreID, &r.ProductID, &r.UserID, &r.Qty, &r.Status,
		&r.OrderID, &r.ReleaseReason, &r.ExpiresAt, &r.HoldUntil, &r.CreatedAt, &r.Epoch)
	return r, err
}

const snapshotCols = `epoch, version, total, available, reserved, sold`

func scanSnapshot(row pgx.Row) (Snapshot, error) {
	var s Snapshot
	err := row.Scan(&s.Epoch, &s.Version, &s.Total, &s.Available, &s.Reserved, &s.Sold)
	return s, err
}

// Reserve takes qty units out of available stock in one conditional UPDATE.
//
// The WHERE available >= qty clause is evaluated after Postgres has locked
// the row, on its latest committed version, so concurrent reserves for the
// same product queue on the row lock and each one sees the stock the
// previous one left. The sum of granted reservations can therefore never
// exceed the stock, and the CHECK (available >= 0) backs that up.
//
// replayed is true when the Idempotency-Key matched an earlier reservation.
func (s *Store) Reserve(ctx context.Context, in ReserveInput) (res Reservation, replayed bool, err error) {
	if in.IdempotencyKey != "" {
		if r, err := s.byIdempotencyKey(ctx, in.UserID, in.IdempotencyKey); err == nil {
			return r, true, nil
		} else if !errors.Is(err, ErrNotFound) {
			return Reservation{}, false, err
		}
	}

	err = pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		snap, err := scanSnapshot(tx.QueryRow(ctx, `
			UPDATE stock
			   SET available = available - $3,
			       reserved  = reserved + $3,
			       version   = version + 1,
			       updated_at = now()
			 WHERE store_id = $1 AND product_id = $2 AND available >= $3
			RETURNING `+snapshotCols, in.StoreID, in.ProductID, in.Qty))
		if errors.Is(err, pgx.ErrNoRows) {
			return s.whyNotReserved(ctx, tx, in)
		}
		if err != nil {
			return err
		}

		var key *string
		if in.IdempotencyKey != "" {
			key = &in.IdempotencyKey
		}
		res, err = scanReservation(tx.QueryRow(ctx, `
			INSERT INTO reservations (reservation_id, store_id, product_id, epoch, user_id, qty, status,
			                          idempotency_key, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, now() + make_interval(secs => $8))
			RETURNING `+reservationCols,
			reqctx.NewID(), in.StoreID, in.ProductID, snap.Epoch, in.UserID, in.Qty, key, in.TTL.Seconds()))
		if err != nil {
			return err
		}

		ev, err := newStockEvent(ctx, events.StockReserved, in.StoreID, in.ProductID, snap, stockReservedPayload{
			ReservationID: res.ID, UserID: in.UserID, StoreID: in.StoreID, ProductID: in.ProductID,
			Qty: in.Qty, ExpiresAt: res.ExpiresAt, Stock: snap,
		})
		if err != nil {
			return err
		}
		return outbox.Insert(ctx, tx, ev)
	})
	if pg.IsUniqueViolation(err, "reservations_idempotency") {
		// A concurrent request with the same key won the race; its
		// transaction committed, ours rolled back (stock untouched).
		r, gerr := s.byIdempotencyKey(ctx, in.UserID, in.IdempotencyKey)
		return r, true, gerr
	}
	return res, false, err
}

// whyNotReserved explains a failed conditional update: unknown product,
// sold out, or not enough units for this quantity.
func (s *Store) whyNotReserved(ctx context.Context, tx pgx.Tx, in ReserveInput) error {
	var available int64
	err := tx.QueryRow(ctx, `SELECT available FROM stock WHERE store_id = $1 AND product_id = $2`,
		in.StoreID, in.ProductID).Scan(&available)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case err != nil:
		return err
	case available <= 0:
		return ErrSoldOut
	default:
		return &InsufficientError{Available: available}
	}
}

func (s *Store) byIdempotencyKey(ctx context.Context, userID, key string) (Reservation, error) {
	r, err := scanReservation(s.pool.QueryRow(ctx, `SELECT `+reservationCols+`
		FROM reservations WHERE user_id = $1 AND idempotency_key = $2`, userID, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	return r, err
}

// Get returns a reservation.
func (s *Store) Get(ctx context.Context, id string) (Reservation, error) {
	if !validUUID(id) {
		return Reservation{}, ErrNotFound
	}
	r, err := scanReservation(s.pool.QueryRow(ctx, `SELECT `+reservationCols+`
		FROM reservations WHERE reservation_id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	return r, err
}

// lockReservation reads a reservation with a row lock, plus the current
// epoch of its stock row.
func lockReservation(ctx context.Context, tx pgx.Tx, id string) (Reservation, int64, error) {
	if !validUUID(id) {
		return Reservation{}, 0, ErrNotFound
	}
	var r Reservation
	var currentEpoch int64
	err := tx.QueryRow(ctx, `
		SELECT r.reservation_id::text, r.store_id, r.product_id, r.user_id, r.qty, r.status,
		       coalesce(r.order_id::text, ''), coalesce(r.release_reason, ''), r.expires_at, r.hold_until,
		       r.created_at, r.epoch, s.epoch
		  FROM reservations r
		  JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
		 WHERE r.reservation_id = $1
		   FOR UPDATE OF r`, id).Scan(&r.ID, &r.StoreID, &r.ProductID, &r.UserID, &r.Qty, &r.Status,
		&r.OrderID, &r.ReleaseReason, &r.ExpiresAt, &r.HoldUntil, &r.CreatedAt, &r.Epoch, &currentEpoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, 0, ErrNotFound
	}
	return r, currentEpoch, err
}

// returnUnits gives a reservation's units back to available stock and
// records the final status. Units from an older epoch are not returned:
// that stock was replaced by a re-seed.
func returnUnits(ctx context.Context, tx pgx.Tx, r *Reservation, currentEpoch int64, status, reason string) (*Snapshot, error) {
	if r.Epoch != currentEpoch {
		status, reason = StatusVoided, ReasonReseeded
	}
	if _, err := tx.Exec(ctx, `UPDATE reservations SET status = $2, release_reason = $3, updated_at = now()
		WHERE reservation_id = $1`, r.ID, status, reason); err != nil {
		return nil, err
	}
	r.Status, r.ReleaseReason = status, reason
	if status == StatusVoided {
		return nil, nil
	}
	snap, err := scanSnapshot(tx.QueryRow(ctx, `
		UPDATE stock
		   SET available = available + $3,
		       reserved  = reserved - $3,
		       version   = version + 1,
		       updated_at = now()
		 WHERE store_id = $1 AND product_id = $2 AND epoch = $4
		RETURNING `+snapshotCols, r.StoreID, r.ProductID, r.Qty, r.Epoch))
	if err != nil {
		return nil, fmt.Errorf("return units: %w", err)
	}
	return &snap, nil
}

// HoldForCheckout moves a reservation into checkout for orderID. From then
// on the TTL sweeper ignores it; only the order's outcome (confirm or
// release) ends it. This closes the race where a reservation expires while
// its payment is succeeding.
//
// Calling it again with the same order id returns the same result.
func (s *Store) HoldForCheckout(ctx context.Context, id, userID, orderID string, holdFor time.Duration) (HeldReservation, error) {
	var out HeldReservation
	var expiredNow bool
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		expiredNow = false
		r, currentEpoch, err := lockReservation(ctx, tx, id)
		if err != nil {
			return err
		}
		if r.UserID != userID {
			return ErrForbidden
		}
		switch r.Status {
		case StatusCheckoutPending, StatusConfirmed:
			if r.OrderID == orderID {
				out.Reservation = r
				return s.fillPrice(ctx, tx, &out)
			}
			return &ConflictError{Code: CodeAlreadyCheckedOut, Message: "reservation already checked out", OrderID: r.OrderID}
		case StatusReleased, StatusVoided:
			return &ConflictError{Code: CodeReleased, Message: "reservation was released"}
		case StatusExpired:
			return &ConflictError{Code: CodeExpired, Message: "reservation expired"}
		}

		// RESERVED from here on.
		if r.Epoch != currentEpoch {
			if _, err := returnUnits(ctx, tx, &r, currentEpoch, StatusReleased, ReasonReseeded); err != nil {
				return err
			}
			return &ConflictError{Code: CodeReleased, Message: "reservation was voided by a re-seed"}
		}
		var expired bool
		if err := tx.QueryRow(ctx, `SELECT $1::timestamptz <= now()`, r.ExpiresAt).Scan(&expired); err != nil {
			return err
		}
		if expired {
			// Expire it now rather than waiting for the sweeper, and commit
			// that, so the units go back to stock immediately.
			snap, err := returnUnits(ctx, tx, &r, currentEpoch, StatusExpired, ReasonTTLExpired)
			if err != nil {
				return err
			}
			if snap != nil {
				ev, err := reservationEvent(ctx, events.ReservationReleased, r, ReasonTTLExpired, *snap)
				if err != nil {
					return err
				}
				if err := outbox.Insert(ctx, tx, ev); err != nil {
					return err
				}
			}
			out.Reservation = r
			expiredNow = true
			return nil
		}

		if err := tx.QueryRow(ctx, `
			UPDATE reservations
			   SET status = 'CHECKOUT_PENDING', order_id = $2,
			       hold_until = now() + make_interval(secs => $3), updated_at = now()
			 WHERE reservation_id = $1
			RETURNING hold_until`, r.ID, orderID, holdFor.Seconds()).Scan(&r.HoldUntil); err != nil {
			return err
		}
		r.Status, r.OrderID = StatusCheckoutPending, orderID

		snap, err := scanSnapshot(tx.QueryRow(ctx, `SELECT `+snapshotCols+` FROM stock
			WHERE store_id = $1 AND product_id = $2`, r.StoreID, r.ProductID))
		if err != nil {
			return err
		}
		ev, err := reservationEvent(ctx, events.ReservationHeld, r, "", snap)
		if err != nil {
			return err
		}
		if err := outbox.Insert(ctx, tx, ev); err != nil {
			return err
		}
		out.Reservation = r
		return s.fillPrice(ctx, tx, &out)
	})
	if err != nil {
		return HeldReservation{}, err
	}
	if expiredNow {
		// out carries the expired reservation so the caller knows which
		// product got its units back.
		return out, &ConflictError{Code: CodeExpired, Message: "reservation expired"}
	}
	return out, nil
}

func (s *Store) fillPrice(ctx context.Context, tx pgx.Tx, h *HeldReservation) error {
	return tx.QueryRow(ctx, `SELECT price, currency FROM products WHERE product_id = $1`, h.ProductID).
		Scan(&h.UnitPrice, &h.Currency)
}

// Confirm turns a held reservation into sold units after its order was paid.
// It is idempotent: confirming twice changes nothing the second time.
func (s *Store) Confirm(ctx context.Context, tx pgx.Tx, id, orderID string) (Reservation, error) {
	r, currentEpoch, err := lockReservation(ctx, tx, id)
	if err != nil {
		return Reservation{}, err
	}
	switch r.Status {
	case StatusConfirmed:
		return r, nil
	case StatusReserved, StatusCheckoutPending:
		if r.Epoch != currentEpoch {
			_, err := returnUnits(ctx, tx, &r, currentEpoch, StatusVoided, ReasonReseeded)
			return r, err
		}
		snap, err := scanSnapshot(tx.QueryRow(ctx, `
			UPDATE stock
			   SET reserved = reserved - $3,
			       sold     = sold + $3,
			       version  = version + 1,
			       updated_at = now()
			 WHERE store_id = $1 AND product_id = $2 AND epoch = $4
			RETURNING `+snapshotCols, r.StoreID, r.ProductID, r.Qty, r.Epoch))
		if err != nil {
			return r, fmt.Errorf("confirm units: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE reservations SET status = 'CONFIRMED',
			order_id = coalesce(order_id, $2::uuid), updated_at = now() WHERE reservation_id = $1`,
			r.ID, nullableUUID(orderID)); err != nil {
			return r, err
		}
		r.Status = StatusConfirmed
		if r.OrderID == "" {
			r.OrderID = orderID
		}
		ev, err := reservationEvent(ctx, events.ReservationConfirmed, r, "", snap)
		if err != nil {
			return r, err
		}
		return r, outbox.Insert(ctx, tx, ev)
	default:
		// RELEASED, EXPIRED or VOIDED: the units already went back. The saga
		// is built so this cannot happen (a held reservation never expires on
		// its own), so it is reported loudly instead of silently re-selling.
		confirmConflicts.Inc()
		return r, fmt.Errorf("%w: confirm for reservation %s in status %s", errConfirmAfterRelease, r.ID, r.Status)
	}
}

var errConfirmAfterRelease = errors.New("order confirmed after its reservation ended")

// Release returns a reservation's units to stock. byUser is true when the
// customer asked (not allowed once checkout started).
func (s *Store) Release(ctx context.Context, tx pgx.Tx, id, userID, reason string, byUser bool) (Reservation, error) {
	r, currentEpoch, err := lockReservation(ctx, tx, id)
	if err != nil {
		return Reservation{}, err
	}
	if byUser && r.UserID != userID {
		return Reservation{}, ErrForbidden
	}
	switch r.Status {
	case StatusReleased, StatusExpired, StatusVoided:
		return r, nil // already released: same outcome
	case StatusConfirmed:
		return r, &ConflictError{Code: CodeAlreadyCheckedOut, Message: "reservation was sold", OrderID: r.OrderID}
	case StatusCheckoutPending:
		if byUser {
			return r, &ConflictError{Code: CodeInCheckout, Message: "reservation is in checkout", OrderID: r.OrderID}
		}
	}
	snap, err := returnUnits(ctx, tx, &r, currentEpoch, StatusReleased, reason)
	if err != nil {
		return r, err
	}
	if snap == nil {
		return r, nil
	}
	ev, err := reservationEvent(ctx, events.ReservationReleased, r, reason, *snap)
	if err != nil {
		return r, err
	}
	return r, outbox.Insert(ctx, tx, ev)
}

// ExpireDue releases up to limit reservations whose TTL passed and that
// never reached checkout. SKIP LOCKED lets several sweepers (or a sweeper
// and live traffic) work without waiting on each other.
//
// Expiry comes in storms: a flash sale's reservations share the same TTL.
// The batch is grouped by product, so each product's stock row is updated
// once per batch (by the sum of its units) instead of once per reservation;
// stock rows are locked in sorted order so concurrent sweepers cannot
// deadlock. Every reservation still gets its own released event; events of
// one product carry the same snapshot.
func (s *Store) ExpireDue(ctx context.Context, limit int) ([]Reservation, error) {
	var expired []Reservation
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		expired = expired[:0]
		rows, err := tx.Query(ctx, `
			SELECT r.reservation_id::text, r.store_id, r.product_id, r.user_id, r.qty, r.status,
			       coalesce(r.order_id::text, ''), coalesce(r.release_reason, ''), r.expires_at, r.hold_until,
			       r.created_at, r.epoch, s.epoch
			  FROM reservations r
			  JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
			 WHERE r.status = 'RESERVED' AND r.expires_at <= now()
			 ORDER BY r.expires_at
			 LIMIT $1
			   FOR UPDATE OF r SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		type group struct {
			storeID, productID string
			epoch              int64
			units              int64
			members            []Reservation
		}
		groups := map[string]*group{}
		var expiredIDs, voidedIDs []string
		for rows.Next() {
			var r Reservation
			var currentEpoch int64
			if err := rows.Scan(&r.ID, &r.StoreID, &r.ProductID, &r.UserID, &r.Qty, &r.Status,
				&r.OrderID, &r.ReleaseReason, &r.ExpiresAt, &r.HoldUntil, &r.CreatedAt, &r.Epoch, &currentEpoch); err != nil {
				rows.Close()
				return err
			}
			if r.Epoch != currentEpoch {
				// From before a re-seed: its units are not part of today's stock.
				r.Status, r.ReleaseReason = StatusVoided, ReasonReseeded
				voidedIDs = append(voidedIDs, r.ID)
				expired = append(expired, r)
				continue
			}
			r.Status, r.ReleaseReason = StatusExpired, ReasonTTLExpired
			key := r.StoreID + "\x00" + r.ProductID
			g, ok := groups[key]
			if !ok {
				g = &group{storeID: r.StoreID, productID: r.ProductID, epoch: r.Epoch}
				groups[key] = g
			}
			g.units += int64(r.Qty)
			g.members = append(g.members, r)
			expiredIDs = append(expiredIDs, r.ID)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(voidedIDs) > 0 {
			if _, err := tx.Exec(ctx, `UPDATE reservations SET status = 'VOIDED', release_reason = 'RESEEDED', updated_at = now()
				WHERE reservation_id = ANY($1::uuid[])`, voidedIDs); err != nil {
				return err
			}
		}
		if len(expiredIDs) == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE reservations SET status = 'EXPIRED', release_reason = 'TTL_EXPIRED', updated_at = now()
			WHERE reservation_id = ANY($1::uuid[])`, expiredIDs); err != nil {
			return err
		}

		keys := make([]string, 0, len(groups))
		for k := range groups {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		var evs []events.Event
		for _, k := range keys {
			g := groups[k]
			snap, err := scanSnapshot(tx.QueryRow(ctx, `
				UPDATE stock
				   SET available = available + $3,
				       reserved  = reserved - $3,
				       version   = version + 1,
				       updated_at = now()
				 WHERE store_id = $1 AND product_id = $2 AND epoch = $4
				RETURNING `+snapshotCols, g.storeID, g.productID, g.units, g.epoch))
			if errors.Is(err, pgx.ErrNoRows) {
				continue // re-seeded meanwhile: those units are gone with the old epoch
			}
			if err != nil {
				return err
			}
			for _, r := range g.members {
				ev, err := reservationEvent(ctx, events.ReservationReleased, r, ReasonTTLExpired, snap)
				if err != nil {
					return err
				}
				evs = append(evs, ev)
			}
			expired = append(expired, g.members...)
		}
		return outbox.Insert(ctx, tx, evs...)
	})
	return expired, err
}

// Seed sets a product's stock at a store to exactly units, creating the
// store and product when needed. An existing row starts a new epoch: its
// open reservations no longer count and can never add units back. A given
// location fills in a store that has none.
func (s *Store) Seed(ctx context.Context, storeID, productID string, units int64, info ProductInfo, loc *StoreLocation) (Snapshot, error) {
	var lat, lng *float64
	if loc != nil {
		lat, lng = &loc.Lat, &loc.Lng
	}
	var snap Snapshot
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO stores (store_id, name, lat, lng) VALUES ($1, $1, $2, $3)
			ON CONFLICT (store_id) DO UPDATE SET lat = EXCLUDED.lat, lng = EXCLUDED.lng
			 WHERE stores.lat IS NULL AND EXCLUDED.lat IS NOT NULL`, storeID, lat, lng); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO products (product_id, name, price, currency, is_flash) VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (product_id) DO NOTHING`,
			productID, info.Name, info.Price, info.Currency, info.IsFlash); err != nil {
			return err
		}
		var err error
		snap, err = scanSnapshot(tx.QueryRow(ctx, `
			INSERT INTO stock (store_id, product_id, epoch, version, total, available, reserved, sold)
			VALUES ($1, $2, 1, 1, $3, $3, 0, 0)
			ON CONFLICT (store_id, product_id) DO UPDATE
			   SET epoch = stock.epoch + 1,
			       version = stock.version + 1,
			       total = EXCLUDED.total,
			       available = EXCLUDED.total,
			       reserved = 0,
			       sold = 0,
			       updated_at = now()
			RETURNING `+snapshotCols, storeID, productID, units))
		if err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT name, price, currency, is_flash FROM products WHERE product_id = $1`,
			productID).Scan(&info.Name, &info.Price, &info.Currency, &info.IsFlash); err != nil {
			return err
		}
		ev, err := newStockEvent(ctx, events.StockSeeded, storeID, productID, snap, stockSeededPayload{
			StoreID: storeID, ProductID: productID, Product: info, Stock: snap,
		})
		if err != nil {
			return err
		}
		return outbox.Insert(ctx, tx, ev)
	})
	if err != nil {
		return Snapshot{}, err
	}
	// Mark reservations from older epochs as voided. This is bookkeeping
	// only: the epoch check already stops them from touching the new stock.
	// It runs after the seed, in batches, so re-seeding a product that had
	// millions of open reservations neither slows the seed nor holds long
	// locks.
	go s.voidOldEpochs(context.WithoutCancel(ctx), storeID, productID, snap.Epoch)
	return snap, nil
}

func (s *Store) voidOldEpochs(ctx context.Context, storeID, productID string, epoch int64) {
	for {
		tag, err := s.pool.Exec(ctx, `
			UPDATE reservations SET status = 'VOIDED', release_reason = 'RESEEDED', updated_at = now()
			 WHERE reservation_id IN (
			       SELECT reservation_id FROM reservations
			        WHERE store_id = $1 AND product_id = $2 AND epoch < $3
			          AND status IN ('RESERVED', 'CHECKOUT_PENDING')
			        LIMIT 5000
			          FOR UPDATE SKIP LOCKED)`, storeID, productID, epoch)
		if err != nil || tag.RowsAffected() < 5000 {
			return
		}
	}
}

// StockRow is the stock of one product at one store with its product data.
type StockRow struct {
	StoreID   string      `json:"store_id"`
	ProductID string      `json:"product_id"`
	Product   ProductInfo `json:"product"`
	Snapshot
}

// GetStock returns one stock row.
func (s *Store) GetStock(ctx context.Context, storeID, productID string) (StockRow, error) {
	var row StockRow
	err := s.pool.QueryRow(ctx, `
		SELECT s.store_id, s.product_id, p.name, p.price, p.currency, p.is_flash,
		       s.epoch, s.version, s.total, s.available, s.reserved, s.sold
		  FROM stock s JOIN products p USING (product_id)
		 WHERE s.store_id = $1 AND s.product_id = $2`, storeID, productID).Scan(
		&row.StoreID, &row.ProductID, &row.Product.Name, &row.Product.Price, &row.Product.Currency, &row.Product.IsFlash,
		&row.Epoch, &row.Version, &row.Total, &row.Available, &row.Reserved, &row.Sold)
	if errors.Is(err, pgx.ErrNoRows) {
		return StockRow{}, ErrNotFound
	}
	return row, err
}

// Audit checks, for one product at one store, that the counters match the
// reservations of the current epoch. Oversold is the number of units sold or
// held beyond the seeded total; it must always be 0.
type Audit struct {
	StockRow
	ReservedByRows int64 `json:"reserved_by_reservations"`
	SoldByRows     int64 `json:"sold_by_reservations"`
	Oversold       int64 `json:"oversold"`
	Consistent     bool  `json:"consistent"`
}

// AuditStock computes an Audit.
func (s *Store) AuditStock(ctx context.Context, storeID, productID string) (Audit, error) {
	row, err := s.GetStock(ctx, storeID, productID)
	if err != nil {
		return Audit{}, err
	}
	a := Audit{StockRow: row}
	err = s.pool.QueryRow(ctx, `
		SELECT coalesce(sum(qty) FILTER (WHERE status IN ('RESERVED', 'CHECKOUT_PENDING')), 0),
		       coalesce(sum(qty) FILTER (WHERE status = 'CONFIRMED'), 0)
		  FROM reservations WHERE store_id = $1 AND product_id = $2 AND epoch = $3`,
		storeID, productID, row.Epoch).Scan(&a.ReservedByRows, &a.SoldByRows)
	if err != nil {
		return Audit{}, err
	}
	a.Oversold = max(0, a.ReservedByRows+a.SoldByRows-a.Total)
	a.Consistent = a.ReservedByRows == a.Reserved && a.SoldByRows == a.Sold &&
		a.Available+a.Reserved+a.Sold == a.Total && a.Available >= 0
	return a, nil
}

// MarkProcessed records that consumer applied eventID inside tx. It returns
// false when the event was applied before, so the caller can skip it.
func MarkProcessed(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
		ON CONFLICT DO NOTHING`, consumer, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func nullableUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// validUUID avoids sending malformed ids to a uuid column (which would be a
// 500 instead of a 404).
func validUUID(s string) bool {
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
