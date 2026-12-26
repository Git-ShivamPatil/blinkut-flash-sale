package inventory

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
)

var (
	reserveOutcomes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "inventory_reserve_total",
		Help: "Reserve attempts by outcome (ok, replayed, sold_out, sold_out_cached, insufficient, not_found, overloaded, error).",
	}, []string{"outcome"})
	unitsMoved = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "inventory_units_total",
		Help: "Units moved between states: reserved, confirmed, released (by reason).",
	}, []string{"change", "reason"})
	confirmConflicts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "inventory_confirm_conflicts_total",
		Help: "Confirmations for reservations that had already ended. Must stay 0.",
	})
)

// Config holds the inventory timings.
type Config struct {
	ReservationTTL time.Duration // how long an unpaid reservation holds stock
	HoldFor        time.Duration // how long a reservation in checkout is expected to wait for payment
	SoldOutCache   time.Duration // how long a "sold out" answer is reused without asking Postgres
	ReserveTimeout time.Duration // past this, a reserve gives up and the caller is told to back off
}

// Service is the inventory use-case layer on top of Store.
type Service struct {
	store *Store
	cfg   Config

	mu      sync.Mutex
	soldOut map[string]time.Time // product key -> reuse "sold out" until

	chaos *Chaos
}

// NewService returns a Service.
func NewService(store *Store, cfg Config) *Service {
	return &Service{store: store, cfg: cfg, soldOut: map[string]time.Time{}, chaos: newChaos()}
}

// Store exposes the underlying store (used by the consumer and tests).
func (s *Service) Store() *Store { return s.store }

// Reserve validates nothing (the HTTP layer did) and reserves stock.
//
// During a flash sale most requests arrive after a product sold out. A short
// negative cache answers those without a database round trip. It can only
// make the service say "sold out" for a few extra milliseconds after units
// come back; it can never cause an oversell, because every grant still goes
// through the conditional UPDATE in Postgres.
func (s *Service) Reserve(ctx context.Context, in ReserveInput) (Reservation, bool, error) {
	key := events.ProductKey(in.StoreID, in.ProductID)
	if s.cfg.SoldOutCache > 0 && s.soldOutUntil(key).After(time.Now()) {
		reserveOutcomes.WithLabelValues("sold_out_cached").Inc()
		return Reservation{}, false, ErrSoldOut
	}
	if in.TTL <= 0 {
		in.TTL = s.cfg.ReservationTTL
	}

	opCtx, cancel := context.WithTimeout(ctx, s.cfg.ReserveTimeout)
	defer cancel()
	res, replayed, err := s.store.Reserve(opCtx, in)

	var insufficient *InsufficientError
	switch {
	case err == nil && replayed:
		reserveOutcomes.WithLabelValues("replayed").Inc()
	case err == nil:
		reserveOutcomes.WithLabelValues("ok").Inc()
		unitsMoved.WithLabelValues("reserved", "").Add(float64(in.Qty))
	case errors.Is(err, ErrSoldOut):
		reserveOutcomes.WithLabelValues("sold_out").Inc()
		s.markSoldOut(key)
	case errors.As(err, &insufficient):
		reserveOutcomes.WithLabelValues("insufficient").Inc()
	case errors.Is(err, ErrNotFound):
		reserveOutcomes.WithLabelValues("not_found").Inc()
	case opCtx.Err() != nil && ctx.Err() == nil:
		// The database did not answer in time (queue on the hot row or the
		// pool is exhausted). Tell the caller to back off instead of piling on.
		reserveOutcomes.WithLabelValues("overloaded").Inc()
		err = ErrOverloaded
	default:
		reserveOutcomes.WithLabelValues("error").Inc()
	}
	return res, replayed, err
}

func (s *Service) soldOutUntil(key string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.soldOut[key]
}

func (s *Service) markSoldOut(key string) {
	if s.cfg.SoldOutCache <= 0 {
		return
	}
	s.mu.Lock()
	s.soldOut[key] = time.Now().Add(s.cfg.SoldOutCache)
	s.mu.Unlock()
}

// unitsReturned forgets a cached "sold out" as soon as units come back.
func (s *Service) unitsReturned(storeID, productID string) {
	s.mu.Lock()
	delete(s.soldOut, events.ProductKey(storeID, productID))
	s.mu.Unlock()
}

// Get returns a reservation that belongs to userID.
func (s *Service) Get(ctx context.Context, id, userID string) (Reservation, error) {
	r, err := s.store.Get(ctx, id)
	if err != nil {
		return Reservation{}, err
	}
	if r.UserID != userID {
		return Reservation{}, ErrForbidden
	}
	return r, nil
}

// ReleaseByUser gives a reservation back before checkout.
func (s *Service) ReleaseByUser(ctx context.Context, id, userID string) (Reservation, error) {
	var out Reservation
	err := pg.InTx(ctx, s.store.pool, func(tx pgx.Tx) error {
		var err error
		out, err = s.store.Release(ctx, tx, id, userID, ReasonUser, true)
		return err
	})
	if err == nil && out.Status == StatusReleased && out.ReleaseReason == ReasonUser {
		unitsMoved.WithLabelValues("released", ReasonUser).Add(float64(out.Qty))
		s.unitsReturned(out.StoreID, out.ProductID)
	}
	return out, err
}

// HoldForCheckout holds a reservation for an order.
func (s *Service) HoldForCheckout(ctx context.Context, id, userID, orderID string) (HeldReservation, error) {
	s.applyHoldChaos(ctx, id)
	h, err := s.store.HoldForCheckout(ctx, id, userID, orderID, s.cfg.HoldFor)
	var c *ConflictError
	if errors.As(err, &c) && c.Code == CodeExpired && h.ID != "" {
		// The reservation had expired and its units went back just now.
		unitsMoved.WithLabelValues("released", ReasonTTLExpired).Add(float64(h.Qty))
		s.unitsReturned(h.StoreID, h.ProductID)
		return HeldReservation{}, err
	}
	return h, err
}

// Seed sets stock (evaluation hook and demo data).
func (s *Service) Seed(ctx context.Context, storeID, productID string, units int64, info ProductInfo, loc *StoreLocation) (Snapshot, error) {
	if info.Name == "" {
		info.Name = productID
	}
	if info.Price <= 0 {
		info.Price = 9900
	}
	if info.Currency == "" {
		info.Currency = "INR"
	}
	snap, err := s.store.Seed(ctx, storeID, productID, units, info, loc)
	if err == nil {
		s.unitsReturned(storeID, productID)
	}
	return snap, err
}

// expiryBatch is how many reservations one sweeper transaction expires.
const expiryBatch = 2000

// RunSweeper expires reservations whose TTL passed, every interval.
func (s *Service) RunSweeper(ctx context.Context, interval time.Duration) {
	log := logx.L().With("component", "ttl-sweeper")
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for ctx.Err() == nil {
			n, err := s.ExpireDue(ctx, expiryBatch)
			if err != nil {
				if ctx.Err() == nil {
					log.Error("sweep failed", "error", err.Error())
				}
				break
			}
			if n > 0 {
				log.Info("expired reservations", "count", n)
			}
			if n < expiryBatch {
				break
			}
		}
	}
}

// ExpireDue releases up to limit reservations whose TTL passed and returns
// how many it released.
func (s *Service) ExpireDue(ctx context.Context, limit int) (int, error) {
	expired, err := s.store.ExpireDue(ctx, limit)
	if err != nil {
		return 0, err
	}
	for _, r := range expired {
		if r.Status == StatusExpired {
			unitsMoved.WithLabelValues("released", ReasonTTLExpired).Add(float64(r.Qty))
		}
		s.unitsReturned(r.StoreID, r.ProductID)
	}
	return len(expired), nil
}
