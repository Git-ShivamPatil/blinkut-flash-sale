package inventory

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// BulkSeedRequest seeds the brief's festival: N products at every one of the
// first S dark stores, U units in total.
type BulkSeedRequest struct {
	Stores        int           `json:"stores"`
	Products      []ProductSpec `json:"products"`
	UnitsPerStock int64         `json:"units_per_stock"`
}

// ProductSpec is one product of a bulk seed.
type ProductSpec struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Price   int64  `json:"price"`
	IsFlash bool   `json:"is_flash"`
}

// BulkSeed sets stock for every (store, product) pair in one transaction and
// writes one stock_seeded event per pair to the outbox with a single
// INSERT ... SELECT. Seeding 10,000 stock rows and their events is one
// round trip, not 10,000; the relay and the projector then move the burst in
// batches.
func (s *Store) BulkSeed(ctx context.Context, req BulkSeedRequest) (int64, error) {
	ids := make([]string, len(req.Products))
	names := make([]string, len(req.Products))
	prices := make([]int64, len(req.Products))
	flash := make([]bool, len(req.Products))
	for i, p := range req.Products {
		ids[i], names[i], prices[i], flash[i] = p.ID, p.Name, p.Price, p.IsFlash
	}
	var seeded int64
	err := pg.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO products (product_id, name, price, currency, is_flash)
			SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], array_fill('INR'::text, ARRAY[cardinality($1::text[])]), $4::bool[])
			ON CONFLICT (product_id) DO UPDATE SET name = EXCLUDED.name, price = EXCLUDED.price, is_flash = EXCLUDED.is_flash`,
			ids, names, prices, flash); err != nil {
			return fmt.Errorf("products: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO stores (store_id, name)
			SELECT 'store-' || lpad(i::text, 3, '0'), 'Blinkut dark store ' || i FROM generate_series(1, $1) AS i
			ON CONFLICT DO NOTHING`, req.Stores); err != nil {
			return fmt.Errorf("stores: %w", err)
		}
		tag, err := tx.Exec(ctx, `
			WITH seeded AS (
			    INSERT INTO stock (store_id, product_id, epoch, version, total, available, reserved, sold)
			    SELECT st.store_id, p.product_id, 1, 1, $3, $3, 0, 0
			      FROM generate_series(1, $1) AS i
			      JOIN stores st ON st.store_id = 'store-' || lpad(i::text, 3, '0')
			      CROSS JOIN unnest($2::text[]) AS p(product_id)
			    ON CONFLICT (store_id, product_id) DO UPDATE
			       SET epoch = stock.epoch + 1, version = stock.version + 1, total = EXCLUDED.total,
			           available = EXCLUDED.total, reserved = 0, sold = 0, updated_at = now()
			    RETURNING store_id, product_id, epoch, version, total, available, reserved, sold
			)
			INSERT INTO outbox (event_id, topic, msg_key, event_type, envelope)
			SELECT s.id, 'inventory.events.v1', s.store_id || ':' || s.product_id, 'inventory.stock_seeded',
			       jsonb_build_object(
			           'event_id', s.id, 'event_type', 'inventory.stock_seeded', 'event_version', 1,
			           'occurred_at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
			           'producer', 'inventory-service',
			           'aggregate_id', s.store_id || ':' || s.product_id, 'aggregate_version', s.version,
			           'correlation_id', $4::text,
			           'payload', jsonb_build_object(
			               'store_id', s.store_id, 'product_id', s.product_id,
			               'product', jsonb_build_object('name', p.name, 'price', p.price, 'currency', p.currency, 'is_flash', p.is_flash),
			               'voided_reservations', 0,
			               'stock', jsonb_build_object('epoch', s.epoch, 'version', s.version, 'total', s.total,
			                                           'available', s.available, 'reserved', s.reserved, 'sold', s.sold)))
			  -- gen_random_uuid() in a subquery's select list runs once per row
			  -- (a LATERAL without a reference to the row would run only once).
			  FROM (SELECT gen_random_uuid() AS id, * FROM seeded) s
			  JOIN products p ON p.product_id = s.product_id`,
			req.Stores, ids, req.UnitsPerStock, reqctx.CorrelationID(ctx))
		if err != nil {
			return fmt.Errorf("stock: %w", err)
		}
		seeded = tag.RowsAffected()
		_, err = tx.Exec(ctx, `SELECT pg_notify('outbox_new', '')`)
		return err
	})
	if err != nil {
		return 0, err
	}
	go s.voidAllOldEpochs(context.WithoutCancel(ctx))
	return seeded, nil
}

// voidAllOldEpochs marks reservations of replaced epochs as voided, in batches.
func (s *Store) voidAllOldEpochs(ctx context.Context) {
	for {
		tag, err := s.pool.Exec(ctx, `
			UPDATE reservations SET status = 'VOIDED', release_reason = 'RESEEDED', updated_at = now()
			 WHERE reservation_id IN (
			       SELECT r.reservation_id FROM reservations r
			         JOIN stock s ON s.store_id = r.store_id AND s.product_id = r.product_id
			        WHERE r.epoch < s.epoch AND r.status IN ('RESERVED', 'CHECKOUT_PENDING')
			        LIMIT 5000
			          FOR UPDATE OF r SKIP LOCKED)`)
		if err != nil || tag.RowsAffected() < 5000 {
			return
		}
	}
}

// AuditSummary checks every stock row whose product id starts with prefix:
// counters against the reservations of the current epoch, and units sold or
// held beyond the seeded total.
type AuditSummary struct {
	SKUs           int64 `json:"skus"`
	Total          int64 `json:"total"`
	Available      int64 `json:"available"`
	Reserved       int64 `json:"reserved"`
	Sold           int64 `json:"sold"`
	BrokenCounters int64 `json:"broken_counters"`
	Mismatched     int64 `json:"mismatched_skus"`
	Oversold       int64 `json:"oversold_units"`
	SoldOutSKUs    int64 `json:"sold_out_skus"`
}

// Summary computes an AuditSummary in one aggregate query.
func (s *Store) Summary(ctx context.Context, productPrefix string) (AuditSummary, error) {
	var a AuditSummary
	like := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(productPrefix) + "%"
	err := s.pool.QueryRow(ctx, `
		WITH r AS (
		    SELECT store_id, product_id, epoch,
		           coalesce(sum(qty) FILTER (WHERE status IN ('RESERVED', 'CHECKOUT_PENDING')), 0) AS held,
		           coalesce(sum(qty) FILTER (WHERE status = 'CONFIRMED'), 0) AS sold
		      FROM reservations WHERE product_id LIKE $1
		     GROUP BY store_id, product_id, epoch)
		SELECT count(*), coalesce(sum(s.total), 0), coalesce(sum(s.available), 0), coalesce(sum(s.reserved), 0), coalesce(sum(s.sold), 0),
		       count(*) FILTER (WHERE s.available < 0 OR s.available + s.reserved + s.sold <> s.total),
		       count(*) FILTER (WHERE coalesce(r.held, 0) <> s.reserved OR coalesce(r.sold, 0) <> s.sold),
		       coalesce(sum(greatest(0, coalesce(r.held, 0) + coalesce(r.sold, 0) - s.total)), 0),
		       count(*) FILTER (WHERE s.available = 0)
		  FROM stock s
		  LEFT JOIN r ON r.store_id = s.store_id AND r.product_id = s.product_id AND r.epoch = s.epoch
		 WHERE s.product_id LIKE $1`, like).Scan(&a.SKUs, &a.Total, &a.Available, &a.Reserved, &a.Sold,
		&a.BrokenCounters, &a.Mismatched, &a.Oversold, &a.SoldOutSKUs)
	return a, err
}

func (s *Service) handleBulkSeed(w http.ResponseWriter, r *http.Request) {
	var req BulkSeedRequest
	if err := httpx.DecodeJSON(r, &req, 64<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if req.Stores < 1 || req.Stores > 5000 || len(req.Products) < 1 || len(req.Products) > 200 ||
		req.UnitsPerStock < 0 || req.UnitsPerStock > 1_000_000 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "stores 1-5000, products 1-200, units_per_stock 0-1,000,000")
		return
	}
	for _, p := range req.Products {
		if !validID(p.ID) || p.Price < 0 {
			httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "every product needs an id (at most 64 characters) and a price")
			return
		}
	}
	n, err := s.store.BulkSeed(r.Context(), req)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	s.mu.Lock()
	clear(s.soldOut)
	s.mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"stock_rows": n, "units": n * req.UnitsPerStock})
}

func (s *Service) handleSummary(w http.ResponseWriter, r *http.Request) {
	a, err := s.store.Summary(r.Context(), r.URL.Query().Get("product_prefix"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, a)
}
