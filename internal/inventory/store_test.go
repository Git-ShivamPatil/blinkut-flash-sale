package inventory

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pgtest"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

func newTestService(t *testing.T, cfg Config) *Service {
	t.Helper()
	pool := pgtest.NewDB(t, Migrations, "migrations", 60)
	if cfg.ReservationTTL == 0 {
		cfg.ReservationTTL = 5 * time.Minute
	}
	if cfg.HoldFor == 0 {
		cfg.HoldFor = 3 * time.Minute
	}
	if cfg.ReserveTimeout == 0 {
		cfg.ReserveTimeout = 10 * time.Second
	}
	return NewService(NewStore(pool), cfg)
}

func mustSeed(t *testing.T, svc *Service, store, product string, units int64) Snapshot {
	t.Helper()
	snap, err := svc.Seed(context.Background(), store, product, units, ProductInfo{Price: 4900}, nil)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	return snap
}

func mustAudit(t *testing.T, svc *Service, store, product string) Audit {
	t.Helper()
	a, err := svc.Store().AuditStock(context.Background(), store, product)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if !a.Consistent || a.Oversold != 0 {
		t.Fatalf("stock inconsistent: %+v", a)
	}
	return a
}

// The core requirement: hammer one product at one store and never sell
// more units than exist. 2,000 concurrent requests from 500 users, each for
// 1 to 3 units, against 100 units, repeated 20 times (each round re-seeds,
// which also exercises the epoch logic).
func TestReserveNeverOversellsUnderConcurrency(t *testing.T) {
	svc := newTestService(t, Config{})
	const (
		rounds   = 20
		requests = 2000
		users    = 500
		stock    = 100
	)
	for round := 0; round < rounds; round++ {
		mustSeed(t, svc, "store-1", "sku-hot", stock)

		var granted, okCount, soldOut, insufficient, other atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < requests; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				qty := 1 + rand.IntN(3)
				_, _, err := svc.Reserve(context.Background(), ReserveInput{
					UserID: fmt.Sprintf("user-%d", i%users), StoreID: "store-1", ProductID: "sku-hot", Qty: qty,
				})
				var ins *InsufficientError
				switch {
				case err == nil:
					okCount.Add(1)
					granted.Add(int64(qty))
				case errors.Is(err, ErrSoldOut):
					soldOut.Add(1)
				case errors.As(err, &ins):
					insufficient.Add(1)
				default:
					other.Add(1)
					t.Errorf("unexpected error: %v", err)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		a := mustAudit(t, svc, "store-1", "sku-hot")
		if granted.Load() > stock {
			t.Fatalf("round %d: OVERSOLD: granted %d units of %d", round, granted.Load(), stock)
		}
		if granted.Load() != a.Reserved || a.Available+a.Reserved != stock {
			t.Fatalf("round %d: counters disagree with grants: granted=%d audit=%+v", round, granted.Load(), a)
		}
		// With 2,000 requests for 1 to 3 units, the last units always find a
		// single-unit request, so the stock must be fully used (no undersell).
		if a.Available != 0 {
			t.Fatalf("round %d: %d units left unsold", round, a.Available)
		}
		if round == 0 {
			t.Logf("round 0: %d ok, %d sold out, %d insufficient, %d units granted",
				okCount.Load(), soldOut.Load(), insufficient.Load(), granted.Load())
		}
	}
}

func TestSoldOutAndInsufficientAndUnknown(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 3)

	_, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 5})
	var ins *InsufficientError
	if !errors.As(err, &ins) || ins.Available != 3 {
		t.Fatalf("want insufficient with 3 left, got %v", err)
	}
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 3}); err != nil {
		t.Fatalf("reserve all: %v", err)
	}
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 1}); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("want sold out, got %v", err)
	}
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "nope", Qty: 1}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("want not found, got %v", err)
	}
}

func TestIdempotencyKeyReturnsSameReservationUnderConcurrency(t *testing.T) {
	svc := newTestService(t, Config{})
	mustSeed(t, svc, "s1", "p1", 10)

	ids := make([]string, 20)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, _, err := svc.Reserve(context.Background(), ReserveInput{
				UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 2, IdempotencyKey: "key-1",
			})
			if err != nil {
				t.Errorf("reserve: %v", err)
				return
			}
			ids[i] = r.ID
		}(i)
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("different reservations for one key: %v", ids)
		}
	}
	if a := mustAudit(t, svc, "s1", "p1"); a.Reserved != 2 {
		t.Fatalf("stock taken more than once: %+v", a)
	}
}

func TestTTLExpiryReturnsStock(t *testing.T) {
	// A long sold-out cache proves that returned units clear it.
	svc := newTestService(t, Config{ReservationTTL: time.Second, SoldOutCache: time.Minute})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 4)
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 4}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u2", StoreID: "s1", ProductID: "p1", Qty: 1}); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("want sold out, got %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	n, err := svc.ExpireDue(ctx, 100)
	if err != nil || n != 1 {
		t.Fatalf("expire: %v %d", err, n)
	}
	if a := mustAudit(t, svc, "s1", "p1"); a.Available != 4 || a.Reserved != 0 {
		t.Fatalf("stock not returned: %+v", a)
	}
	// The sold-out cache must not hide the returned units.
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u2", StoreID: "s1", ProductID: "p1", Qty: 1}); err != nil {
		t.Fatalf("reserve after expiry: %v", err)
	}
}

func TestHeldReservationDoesNotExpireAndConfirms(t *testing.T) {
	svc := newTestService(t, Config{ReservationTTL: time.Second})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 5)
	r, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 2})
	if err != nil {
		t.Fatal(err)
	}
	orderID := reqctx.NewID()
	held, err := svc.HoldForCheckout(ctx, r.ID, "u1", orderID)
	if err != nil || held.Status != StatusCheckoutPending || held.UnitPrice != 4900 {
		t.Fatalf("hold: %v %+v", err, held)
	}
	// Same order again: same answer (idempotent).
	if again, err := svc.HoldForCheckout(ctx, r.ID, "u1", orderID); err != nil || again.ID != r.ID {
		t.Fatalf("repeat hold: %v", err)
	}
	// Another order for the same reservation: refused with the first order id.
	_, err = svc.HoldForCheckout(ctx, r.ID, "u1", reqctx.NewID())
	var c *ConflictError
	if !errors.As(err, &c) || c.Code != CodeAlreadyCheckedOut || c.OrderID != orderID {
		t.Fatalf("want already checked out, got %v", err)
	}

	time.Sleep(1200 * time.Millisecond)
	if expired, _ := svc.Store().ExpireDue(ctx, 100); len(expired) != 0 {
		t.Fatalf("held reservation expired: %+v", expired)
	}
	confirm := func() Reservation {
		var out Reservation
		err := pg.InTx(ctx, svc.Store().pool, func(tx pgx.Tx) error {
			var err error
			out, err = svc.Store().Confirm(ctx, tx, r.ID, orderID)
			return err
		})
		if err != nil {
			t.Fatalf("confirm: %v", err)
		}
		return out
	}
	confirm()
	confirm() // twice: no double count
	if a := mustAudit(t, svc, "s1", "p1"); a.Sold != 2 || a.Reserved != 0 || a.Available != 3 {
		t.Fatalf("after confirm: %+v", a)
	}
}

func TestHoldOnExpiredReservationReturnsUnits(t *testing.T) {
	svc := newTestService(t, Config{ReservationTTL: time.Second})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 2)
	r, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 2})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	_, err = svc.HoldForCheckout(ctx, r.ID, "u1", reqctx.NewID())
	var c *ConflictError
	if !errors.As(err, &c) || c.Code != CodeExpired {
		t.Fatalf("want expired, got %v", err)
	}
	if a := mustAudit(t, svc, "s1", "p1"); a.Available != 2 {
		t.Fatalf("units not returned: %+v", a)
	}
}

func TestReleaseRules(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 5)
	r, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ReleaseByUser(ctx, r.ID, "u2"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("other user released: %v", err)
	}
	if _, err := svc.HoldForCheckout(ctx, r.ID, "u2", reqctx.NewID()); !errors.Is(err, ErrForbidden) {
		t.Fatalf("other user held: %v", err)
	}
	for i := 0; i < 2; i++ { // twice: same outcome, units returned once
		out, err := svc.ReleaseByUser(ctx, r.ID, "u1")
		if err != nil || out.Status != StatusReleased {
			t.Fatalf("release %d: %v %+v", i, err, out)
		}
	}
	if a := mustAudit(t, svc, "s1", "p1"); a.Available != 5 {
		t.Fatalf("after release: %+v", a)
	}

	// A reservation in checkout cannot be released by the user.
	r2, _, _ := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 1})
	if _, err := svc.HoldForCheckout(ctx, r2.ID, "u1", reqctx.NewID()); err != nil {
		t.Fatal(err)
	}
	var c *ConflictError
	if _, err := svc.ReleaseByUser(ctx, r2.ID, "u1"); !errors.As(err, &c) || c.Code != CodeInCheckout {
		t.Fatalf("want in checkout, got %v", err)
	}
}

func TestReseedVoidsOlderReservations(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 10)
	old, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 5})
	if err != nil {
		t.Fatal(err)
	}
	snap := mustSeed(t, svc, "s1", "p1", 3)
	if snap.Epoch != 2 || snap.Available != 3 {
		t.Fatalf("reseed snapshot: %+v", snap)
	}
	// Releasing the old reservation must not add its 5 units to the new 3.
	if _, err := svc.ReleaseByUser(ctx, old.ID, "u1"); err != nil {
		t.Fatal(err)
	}
	if a := mustAudit(t, svc, "s1", "p1"); a.Available != 3 || a.Total != 3 {
		t.Fatalf("old epoch leaked into new stock: %+v", a)
	}
}

func TestEveryChangeWritesOneOutboxEvent(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	mustSeed(t, svc, "s1", "p1", 5)
	r, _, _ := svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 1})
	_, _ = svc.ReleaseByUser(ctx, r.ID, "u1")
	_, _, _ = svc.Reserve(ctx, ReserveInput{UserID: "u1", StoreID: "s1", ProductID: "p1", Qty: 9}) // insufficient: no event

	rows, err := svc.Store().pool.Query(ctx, `SELECT event_type, (envelope->>'aggregate_version')::bigint FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	var lastVersion int64
	for rows.Next() {
		var typ string
		var v int64
		if err := rows.Scan(&typ, &v); err != nil {
			t.Fatal(err)
		}
		if v <= lastVersion {
			t.Fatalf("aggregate versions must increase: %d after %d", v, lastVersion)
		}
		lastVersion = v
		got = append(got, typ)
	}
	want := []string{"inventory.stock_seeded", "inventory.stock_reserved", "inventory.reservation_released"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestReserveNearestPicksClosestStoreWithStock(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	for _, s := range []string{"store-001", "store-002", "store-003"} {
		mustSeed(t, svc, s, "sweets", 1)
	}
	var lat, lng float64
	if err := svc.Store().pool.QueryRow(ctx, `SELECT lat, lng FROM stores WHERE store_id = 'store-002'`).Scan(&lat, &lng); err != nil {
		t.Fatal(err)
	}
	first, err := svc.ReserveNearest(ctx, "u1", "sweets", 1, lat, lng, "")
	if err != nil || first.StoreID != "store-002" || first.DistanceKm != 0 {
		t.Fatalf("want store-002 at 0 km, got %+v %v", first, err)
	}
	// store-002 is now sold out: the next request goes to the next closest.
	second, err := svc.ReserveNearest(ctx, "u2", "sweets", 1, lat, lng, "")
	if err != nil || second.StoreID == "store-002" || second.DistanceKm <= 0 {
		t.Fatalf("want another store, got %+v %v", second, err)
	}
	third, err := svc.ReserveNearest(ctx, "u3", "sweets", 1, lat, lng, "")
	if err != nil || third.StoreID == first.StoreID || third.StoreID == second.StoreID || third.DistanceKm < second.DistanceKm {
		t.Fatalf("want the farthest store last, got %+v %v", third, err)
	}
	if _, err := svc.ReserveNearest(ctx, "u4", "sweets", 1, lat, lng, ""); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("want sold out everywhere, got %v", err)
	}
}

// A shopper whose connection drops retries "reserve at the nearest store"
// with the same Idempotency-Key. The retry must return the first hold, not
// take a unit at a second store, even though the first store is now sold out.
func TestReserveNearestRetryWithSameKeyHoldsOnce(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	for _, s := range []string{"store-001", "store-002"} {
		mustSeed(t, svc, s, "lamps", 1)
	}
	var lat, lng float64
	if err := svc.Store().pool.QueryRow(ctx, `SELECT lat, lng FROM stores WHERE store_id = 'store-001'`).Scan(&lat, &lng); err != nil {
		t.Fatal(err)
	}
	first, err := svc.ReserveNearest(ctx, "u1", "lamps", 1, lat, lng, "nearest-key-1")
	if err != nil || first.StoreID != "store-001" || first.Replayed {
		t.Fatalf("first call: want a fresh hold at store-001, got %+v %v", first, err)
	}
	retry, err := svc.ReserveNearest(ctx, "u1", "lamps", 1, lat, lng, "nearest-key-1")
	if err != nil || retry.ID != first.ID || !retry.Replayed {
		t.Fatalf("retry: want the same reservation replayed, got %+v %v", retry, err)
	}
	var available int64
	if err := svc.Store().pool.QueryRow(ctx, `SELECT available FROM stock WHERE store_id = 'store-002' AND product_id = 'lamps'`).Scan(&available); err != nil || available != 1 {
		t.Fatalf("store-002 must still have its unit, available = %d (%v)", available, err)
	}
	// A different key is a new intent and does take the other store's unit.
	other, err := svc.ReserveNearest(ctx, "u1", "lamps", 1, lat, lng, "nearest-key-2")
	if err != nil || other.StoreID != "store-002" || other.Replayed {
		t.Fatalf("new key: want a hold at store-002, got %+v %v", other, err)
	}
}

// A seed can place a new store on the map, but never moves one that
// already has a location.
func TestSeedFillsMissingStoreLocationOnly(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	at := func(store string) (lat, lng *float64) {
		if err := svc.Store().pool.QueryRow(ctx, `SELECT lat, lng FROM stores WHERE store_id = $1`, store).Scan(&lat, &lng); err != nil {
			t.Fatal(err)
		}
		return lat, lng
	}
	if _, err := svc.Seed(ctx, "demo-a", "diya", 3, ProductInfo{}, &StoreLocation{Lat: 12.9352, Lng: 77.6245}); err != nil {
		t.Fatal(err)
	}
	if lat, lng := at("demo-a"); lat == nil || lng == nil || *lat != 12.9352 || *lng != 77.6245 {
		t.Fatalf("new store: want 12.9352, 77.6245, got %v, %v", lat, lng)
	}
	if _, err := svc.Seed(ctx, "demo-a", "diya", 3, ProductInfo{}, &StoreLocation{Lat: 1, Lng: 1}); err != nil {
		t.Fatal(err)
	}
	if lat, _ := at("demo-a"); *lat != 12.9352 {
		t.Fatalf("a located store must not move, lat = %v", *lat)
	}
	if _, err := svc.Seed(ctx, "demo-b", "diya", 3, ProductInfo{}, nil); err != nil {
		t.Fatal(err)
	}
	if lat, _ := at("demo-b"); lat != nil {
		t.Fatalf("a seed without a location leaves it empty, got %v", *lat)
	}
	if _, err := svc.Seed(ctx, "demo-b", "diya", 3, ProductInfo{}, &StoreLocation{Lat: 12.9116, Lng: 77.6474}); err != nil {
		t.Fatal(err)
	}
	if lat, _ := at("demo-b"); lat == nil || *lat != 12.9116 {
		t.Fatalf("a store without a location gets one, got %v", lat)
	}
}

// An expiry storm: thousands of reservations from a flash sale share one
// TTL. They must all come back, exactly, with one stock update per product
// per batch rather than one per reservation.
func TestExpiryStormReturnsEveryUnitWithFewStockWrites(t *testing.T) {
	svc := newTestService(t, Config{ReservationTTL: time.Second})
	ctx := context.Background()
	products := []string{"p1", "p2", "p3"}
	for _, p := range products {
		mustSeed(t, svc, "s1", p, 2000)
	}
	const perProduct = 1500
	var wg sync.WaitGroup
	sem := make(chan struct{}, 50)
	var failed atomic.Int64
	for _, p := range products {
		for i := 0; i < perProduct; i++ {
			wg.Add(1)
			sem <- struct{}{}
			go func(p string, i int) {
				defer wg.Done()
				defer func() { <-sem }()
				if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: fmt.Sprintf("u%d", i), StoreID: "s1", ProductID: p, Qty: 1}); err != nil {
					failed.Add(1)
				}
			}(p, i)
		}
	}
	wg.Wait()
	if failed.Load() != 0 {
		t.Fatalf("%d reserves failed", failed.Load())
	}
	var versionBefore int64
	_ = svc.Store().pool.QueryRow(ctx, `SELECT version FROM stock WHERE store_id = 's1' AND product_id = 'p1'`).Scan(&versionBefore)

	time.Sleep(1200 * time.Millisecond)
	total := 0
	for {
		n, err := svc.ExpireDue(ctx, expiryBatch)
		if err != nil {
			t.Fatal(err)
		}
		total += n
		if n < expiryBatch {
			break
		}
	}
	if total != perProduct*len(products) {
		t.Fatalf("expired %d, want %d", total, perProduct*len(products))
	}
	for _, p := range products {
		if a := mustAudit(t, svc, "s1", p); a.Available != 2000 || a.Reserved != 0 {
			t.Fatalf("%s not fully returned: %+v", p, a)
		}
	}
	var versionAfter, released int64
	_ = svc.Store().pool.QueryRow(ctx, `SELECT version FROM stock WHERE store_id = 's1' AND product_id = 'p1'`).Scan(&versionAfter)
	_ = svc.Store().pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE event_type = 'inventory.reservation_released'`).Scan(&released)
	if released != perProduct*int64(len(products)) {
		t.Fatalf("%d released events, want one per reservation", released)
	}
	if writes := versionAfter - versionBefore; writes > 3 {
		t.Fatalf("%d stock writes for %d expiries of one product; want one per batch", writes, perProduct)
	}
}

// The festival bulk seed: every (store, product) pair gets its stock and one
// stock_seeded event with its own id, in one transaction; re-seeding starts
// a new epoch for all of them.
func TestBulkSeedSeedsEveryPairWithUniqueEvents(t *testing.T) {
	svc := newTestService(t, Config{})
	ctx := context.Background()
	req := BulkSeedRequest{Stores: 50, UnitsPerStock: 5, Products: []ProductSpec{
		{ID: "fest-01", Name: "Box 1", Price: 100, IsFlash: true}, {ID: "fest-02", Name: "Box 2", Price: 200},
	}}
	n, err := svc.Store().BulkSeed(ctx, req)
	if err != nil || n != 100 {
		t.Fatalf("seeded %d rows, err %v", n, err)
	}
	var events, distinct int
	_ = svc.Store().pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT event_id) FROM outbox WHERE event_type = 'inventory.stock_seeded'`).Scan(&events, &distinct)
	if events != 100 || distinct != 100 {
		t.Fatalf("%d events, %d distinct ids; want 100 and 100", events, distinct)
	}
	sum, err := svc.Store().Summary(ctx, "fest-")
	if err != nil || sum.SKUs != 100 || sum.Total != 500 || sum.Available != 500 || sum.Oversold != 0 || sum.Mismatched != 0 {
		t.Fatalf("summary %+v err %v", sum, err)
	}
	if _, _, err := svc.Reserve(ctx, ReserveInput{UserID: "u", StoreID: "store-007", ProductID: "fest-01", Qty: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Store().BulkSeed(ctx, req); err != nil { // re-seed: new epoch everywhere
		t.Fatal(err)
	}
	if a := mustAudit(t, svc, "store-007", "fest-01"); a.Epoch != 2 || a.Available != 5 || a.Reserved != 0 {
		t.Fatalf("re-seed did not reset: %+v", a)
	}
}
