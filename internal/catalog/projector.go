// Package catalog is the query side (CQRS) of stock: a read model built
// from inventory events, served from a two-level cache. It never calls the
// inventory service, so browsing keeps working when inventory is slow.
package catalog

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
)

// Migrations holds the schema files.
//
//go:embed migrations/*.sql
var Migrations embed.FS

// ProjectorGroup is the consumer group that builds the read model.
const ProjectorGroup = "catalog-projector"

var (
	applied = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "catalog_projection_events_total",
		Help: "Inventory events seen by the projector: applied, or skipped because a newer version was already applied.",
	}, []string{"result"})
	projectionLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "catalog_projection_lag_seconds",
		Help: "Age of the last applied inventory event when it was applied (how far the read model trails inventory).",
	})
)

type snapshot struct {
	Epoch     int64 `json:"epoch"`
	Version   int64 `json:"version"`
	Total     int64 `json:"total"`
	Available int64 `json:"available"`
	Reserved  int64 `json:"reserved"`
	Sold      int64 `json:"sold"`
}

type productInfo struct {
	Name     string `json:"name"`
	Price    int64  `json:"price"`
	Currency string `json:"currency"`
	IsFlash  bool   `json:"is_flash"`
}

type stockPayload struct {
	StoreID   string       `json:"store_id"`
	ProductID string       `json:"product_id"`
	Qty       int64        `json:"qty"`
	Product   *productInfo `json:"product"`
	Stock     snapshot     `json:"stock"`
}

// Projector applies inventory events to the read model.
type Projector struct {
	pool  *pgxpool.Pool
	cache *Cache
}

// NewProjector returns a projector.
func NewProjector(pool *pgxpool.Pool, cache *Cache) *Projector {
	return &Projector{pool: pool, cache: cache}
}

// Handle applies one event. Every inventory event carries the full stock
// snapshot and its version, so applying is "replace if newer": duplicates,
// redeliveries and replays cannot move the read model backwards.
func (p *Projector) Handle(ctx context.Context, env events.Envelope, _ *kgo.Record) error {
	switch env.EventType {
	case events.StockSeeded, events.StockReserved, events.ReservationHeld,
		events.ReservationConfirmed, events.ReservationReleased:
	default:
		return nil
	}
	var pl stockPayload
	if err := json.Unmarshal(env.Payload, &pl); err != nil || pl.StoreID == "" || pl.ProductID == "" {
		return fmt.Errorf("%w: bad %s payload", kafka.ErrPermanent, env.EventType)
	}

	var name, currency *string
	var price *int64
	isFlash := false
	if pl.Product != nil {
		name, currency, price, isFlash = &pl.Product.Name, &pl.Product.Currency, &pl.Product.Price, pl.Product.IsFlash
	}
	changed := false
	err := pg.InTx(ctx, p.pool, func(tx pgx.Tx) error {
		changed = false
		tag, err := tx.Exec(ctx, upsertSQL,
			pl.StoreID, pl.ProductID, name, price, currency, isFlash,
			pl.Stock.Epoch, pl.Stock.Version, pl.Stock.Total, pl.Stock.Available, pl.Stock.Reserved, pl.Stock.Sold,
			env.OccurredAt)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected() == 1

		if env.EventType == events.ReservationConfirmed && pl.Qty > 0 {
			return recordSale(ctx, tx, env, pl)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !changed {
		applied.WithLabelValues("skipped_older_version").Inc()
		return nil
	}
	applied.WithLabelValues("applied").Inc()
	projectionLag.Set(time.Since(env.OccurredAt).Seconds())
	p.cache.Invalidate(ctx, pl.StoreID)
	if pl.Product != nil {
		p.cache.SetFlash(ctx, pl.ProductID, pl.Product.IsFlash)
	}
	return nil
}

// recordSale adds sold units to the per-minute sales table, once per event.
func recordSale(ctx context.Context, tx pgx.Tx, env events.Envelope, pl stockPayload) error {
	tag, err := tx.Exec(ctx, `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		ProjectorGroup, env.EventID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO sales_minutes (store_id, product_id, minute, units) VALUES ($1, $2, date_trunc('minute', $3::timestamptz), $4)
		ON CONFLICT (store_id, product_id, minute) DO UPDATE SET units = sales_minutes.units + EXCLUDED.units`,
		pl.StoreID, pl.ProductID, env.OccurredAt, pl.Qty)
	return err
}

// upsertSQL replaces a product's row only with a newer stock version.
const upsertSQL = `
	INSERT INTO store_products (store_id, product_id, name, price, currency, is_flash,
	                            epoch, version, total, available, reserved, sold, as_of)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	ON CONFLICT (store_id, product_id) DO UPDATE SET
	    name      = coalesce(EXCLUDED.name, store_products.name),
	    price     = coalesce(EXCLUDED.price, store_products.price),
	    currency  = coalesce(EXCLUDED.currency, store_products.currency),
	    is_flash  = CASE WHEN EXCLUDED.name IS NULL THEN store_products.is_flash ELSE EXCLUDED.is_flash END,
	    epoch     = EXCLUDED.epoch,
	    version   = EXCLUDED.version,
	    total     = EXCLUDED.total,
	    available = EXCLUDED.available,
	    reserved  = EXCLUDED.reserved,
	    sold      = EXCLUDED.sold,
	    as_of     = EXCLUDED.as_of,
	    applied_at = now()
	WHERE store_products.version < EXCLUDED.version`

type batchItem struct {
	env events.Envelope
	pl  stockPayload
}

// HandleBatch applies a partition's records in one transaction. During a
// spike one product changes many times per poll; because each event carries
// the full snapshot, only the newest version per product needs writing, so
// a burst of N events costs one upsert per product instead of N. Sales are
// still counted once per confirmed event. Any record it cannot parse makes
// it return an error, and the consumer falls back to one-by-one handling
// (which dead-letters the bad record).
func (p *Projector) HandleBatch(ctx context.Context, recs []*kgo.Record) error {
	latest := map[string]batchItem{}
	info := map[string]*productInfo{}
	var sales []batchItem
	for _, rec := range recs {
		env, err := kafka.Decode(rec)
		if err != nil {
			return err
		}
		switch env.EventType {
		case events.StockSeeded, events.StockReserved, events.ReservationHeld,
			events.ReservationConfirmed, events.ReservationReleased:
		default:
			continue
		}
		var pl stockPayload
		if err := json.Unmarshal(env.Payload, &pl); err != nil || pl.StoreID == "" || pl.ProductID == "" {
			return fmt.Errorf("bad %s payload", env.EventType)
		}
		key := pl.StoreID + "\x00" + pl.ProductID
		if cur, ok := latest[key]; !ok || pl.Stock.Version > cur.pl.Stock.Version {
			latest[key] = batchItem{env: env, pl: pl}
		}
		if pl.Product != nil {
			info[key] = pl.Product
		}
		if env.EventType == events.ReservationConfirmed && pl.Qty > 0 {
			sales = append(sales, batchItem{env: env, pl: pl})
		}
	}
	if len(latest) == 0 {
		return nil
	}

	changedStores := map[string]bool{}
	err := pg.InTx(ctx, p.pool, func(tx pgx.Tx) error {
		clear(changedStores)
		b := &pgx.Batch{}
		keys := make([]string, 0, len(latest))
		for key, it := range latest {
			var name, currency *string
			var price *int64
			isFlash := false
			if pi := info[key]; pi != nil {
				name, currency, price, isFlash = &pi.Name, &pi.Currency, &pi.Price, pi.IsFlash
			}
			s := it.pl.Stock
			b.Queue(upsertSQL, it.pl.StoreID, it.pl.ProductID, name, price, currency, isFlash,
				s.Epoch, s.Version, s.Total, s.Available, s.Reserved, s.Sold, it.env.OccurredAt)
			keys = append(keys, key)
		}
		br := tx.SendBatch(ctx, b)
		for _, key := range keys {
			tag, err := br.Exec()
			if err != nil {
				br.Close()
				return err
			}
			if tag.RowsAffected() == 1 {
				changedStores[latest[key].pl.StoreID] = true
			}
		}
		if err := br.Close(); err != nil {
			return err
		}
		for _, it := range sales {
			if err := recordSale(ctx, tx, it.env, it.pl); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	applied.WithLabelValues("batched_events").Add(float64(len(recs)))
	applied.WithLabelValues("batched_writes").Add(float64(len(latest)))
	for store := range changedStores {
		p.cache.Invalidate(ctx, store)
	}
	for key, pi := range info {
		p.cache.SetFlash(ctx, latest[key].pl.ProductID, pi.IsFlash)
	}
	var newest time.Time
	for _, it := range latest {
		if it.env.OccurredAt.After(newest) {
			newest = it.env.OccurredAt
		}
	}
	projectionLag.Set(time.Since(newest).Seconds())
	return nil
}
