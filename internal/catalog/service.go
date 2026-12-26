package catalog

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
)

// ProductView is one product in a store page.
type ProductView struct {
	ProductID string    `json:"product_id"`
	Name      string    `json:"name"`
	Price     int64     `json:"price"`
	Currency  string    `json:"currency"`
	IsFlash   bool      `json:"is_flash"`
	Available int64     `json:"available"`
	Stock     int64     `json:"stock"`
	Reserved  int64     `json:"reserved"`
	Sold      int64     `json:"sold"`
	Total     int64     `json:"total"`
	InStock   bool      `json:"in_stock"`
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

// StorePage is the GET /api/stores/{storeId}/products body.
type StorePage struct {
	StoreID    string        `json:"store_id"`
	Products   []ProductView `json:"products"`
	AsOf       time.Time     `json:"as_of"`
	Stale      bool          `json:"stale"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

// Service serves the catalog and runs its projector.
type Service struct {
	pool      *pgxpool.Pool
	cache     *Cache
	projector *Projector
	brokers   string
	producer  *kgo.Client

	mu         sync.Mutex
	cancel     context.CancelFunc
	done       chan struct{}
	replays    int
	replayedAt time.Time // start of the last replay
	parent     context.Context
}

// NewService returns the catalog service.
func NewService(pool *pgxpool.Pool, cache *Cache, brokers string, producer *kgo.Client) *Service {
	return &Service{pool: pool, cache: cache, projector: NewProjector(pool, cache), brokers: brokers, producer: producer}
}

// Start runs the projector until ctx ends (or a replay restarts it).
func (s *Service) Start(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.parent = ctx
	s.startLocked()
}

func (s *Service) startLocked() {
	ctx, cancel := context.WithCancel(s.parent)
	done := make(chan struct{})
	s.cancel, s.done = cancel, done
	go func() {
		defer close(done)
		c := &kafka.Consumer{
			Brokers: s.brokers, Group: ProjectorGroup, Topics: []string{events.TopicInventory},
			Handler: s.projector.Handle, BatchHandler: s.projector.HandleBatch,
			Transient: pg.Unavailable, Producer: s.producer,
			ReplayUntil: s.replayedAt, // a rebuild's old events are not read-model lag
		}
		if err := c.Run(ctx); err != nil {
			logx.L().Error("projector stopped", "error", err.Error())
		}
	}()
}

// Wait blocks until the projector stopped.
func (s *Service) Wait() {
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Replay rebuilds the read model from the first event: stop the projector,
// delete its consumer group (so it starts again at offset 0), wipe the read
// model and the caches, and start again.
func (s *Service) Replay(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancel()
	<-s.done

	cl, err := kgo.NewClient(kgo.SeedBrokers(s.brokers))
	if err != nil {
		s.startLocked()
		return err
	}
	adm := kadm.NewClient(cl)
	_, derr := adm.DeleteGroups(ctx, ProjectorGroup)
	cl.Close()
	if derr != nil {
		s.startLocked()
		return derr
	}
	if _, err := s.pool.Exec(ctx, `TRUNCATE store_products, sales_minutes, processed_events`); err != nil {
		s.startLocked()
		return err
	}
	s.cache.InvalidateAll(ctx)
	s.replays++
	s.replayedAt = time.Now()
	s.startLocked()
	logx.From(ctx).Info("catalog replay started from offset 0")
	return nil
}

// Routes registers the catalog API.
func (s *Service) Routes(mux *http.ServeMux, svcAuth *auth.Services) {
	fromGateway := svcAuth.Require("gateway")
	mux.Handle("GET /api/stores/{storeId}/products", fromGateway(http.HandlerFunc(s.handleStore)))
	mux.Handle("GET /api/stores/{storeId}/restock-suggestions", fromGateway(http.HandlerFunc(s.handleRestock)))
	mux.Handle("POST /internal/replay", fromGateway(http.HandlerFunc(s.handleReplay)))
	mux.Handle("GET /internal/status", svcAuth.Require("gateway", "ops-copilot")(http.HandlerFunc(s.handleStatus)))
	mux.Handle("GET /internal/summary", svcAuth.Require("gateway", "ops-copilot")(http.HandlerFunc(s.handleSummary)))
}

const (
	defaultPageSize = 500
	maxPageSize     = 2000
)

func (s *Service) handleStore(w http.ResponseWriter, r *http.Request) {
	store := r.PathValue("storeId")
	if store == "" || len(store) > 64 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "bad store id")
		return
	}
	limit := queryInt(r, "limit", defaultPageSize, 1, maxPageSize)
	cursor := r.URL.Query().Get("cursor")
	if len(cursor) > 64 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "bad cursor")
		return
	}
	key := store + "|" + cursor + "|" + strconv.Itoa(limit)

	page, state := s.cache.lookupL1(key)
	switch state {
	case l1Fresh:
		cacheLookups.WithLabelValues("l1").Inc()
	case l1StaleUsable:
		// Serve the slightly old page now; one background load refreshes it.
		cacheLookups.WithLabelValues("l1_stale").Inc()
		if s.cache.startRefresh(key) {
			go func() {
				defer s.cache.endRefresh(key)
				ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
				defer cancel()
				_, _, _ = s.cache.flight.Do(key, func() (any, error) { return s.load(ctx, store, cursor, limit, key) })
			}()
		}
	default:
		// Concurrent misses for the same page share one load.
		v, err, _ := s.cache.flight.Do(key, func() (any, error) { return s.load(r.Context(), store, cursor, limit, key) })
		switch {
		case errors.Is(err, errNoStore):
			httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "unknown store")
			return
		case err != nil:
			// Postgres is unavailable: serve the last good page, marked stale.
			fb, ok := s.cache.Fallback(r.Context(), key)
			if !ok {
				logx.From(r.Context()).Error("catalog read failed", "store_id", store, "error", err.Error())
				httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: "catalog temporarily unavailable", RetryAfterSeconds: 1})
				return
			}
			page = markStale(fb)
		default:
			page = v.(Page)
		}
	}
	w.Header().Set("ETag", page.ETag)
	w.Header().Set("Cache-Control", "public, max-age=1, stale-while-revalidate=5")
	if inm := r.Header.Get("If-None-Match"); inm != "" && inm == page.ETag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(page.Body)
}

// load fills a page from Redis or, failing that, from Postgres.
func (s *Service) load(ctx context.Context, store, cursor string, limit int, key string) (Page, error) {
	gen := s.cache.gen(ctx, store)
	if p, ok := s.cache.getL2(ctx, key, gen); ok {
		cacheLookups.WithLabelValues("l2").Inc()
		s.cache.fillL1(store, key, gen, p)
		return p, nil
	}
	p, err := s.render(ctx, store, cursor, limit)
	if err != nil {
		return Page{}, err
	}
	s.cache.Put(ctx, store, key, gen, p)
	return p, nil
}

var errNoStore = errors.New("store not found")

func (s *Service) render(ctx context.Context, store, cursor string, limit int) (Page, error) {
	cacheLookups.WithLabelValues("db").Inc()
	// Keyset pagination: stable and cheap however large a store's catalog is.
	rows, err := s.pool.Query(ctx, `
		SELECT product_id, coalesce(name, product_id), coalesce(price, 0), coalesce(currency, 'INR'), is_flash,
		       available, reserved, sold, total, version, as_of
		  FROM store_products WHERE store_id = $1 AND product_id > $2
		 ORDER BY product_id LIMIT $3`, store, cursor, limit+1)
	if err != nil {
		return Page{}, err
	}
	defer rows.Close()
	page := StorePage{StoreID: store, Products: []ProductView{}}
	for rows.Next() {
		var v ProductView
		if err := rows.Scan(&v.ProductID, &v.Name, &v.Price, &v.Currency, &v.IsFlash,
			&v.Available, &v.Reserved, &v.Sold, &v.Total, &v.Version, &v.UpdatedAt); err != nil {
			return Page{}, err
		}
		v.Stock, v.InStock = v.Available, v.Available > 0
		if v.UpdatedAt.After(page.AsOf) {
			page.AsOf = v.UpdatedAt
		}
		page.Products = append(page.Products, v)
	}
	if err := rows.Err(); err != nil {
		return Page{}, err
	}
	if len(page.Products) > limit {
		page.Products = page.Products[:limit]
		page.NextCursor = page.Products[limit-1].ProductID
	}
	if len(page.Products) == 0 && cursor == "" {
		return Page{}, errNoStore
	}
	return toPage(page)
}

func toPage(p StorePage) (Page, error) {
	body, err := json.Marshal(p)
	if err != nil {
		return Page{}, err
	}
	sum := sha1.Sum(body)
	return Page{Body: body, ETag: `W/"` + hex.EncodeToString(sum[:8]) + `"`}, nil
}

func markStale(p Page) Page {
	var sp StorePage
	if json.Unmarshal(p.Body, &sp) != nil {
		return p
	}
	sp.Stale = true
	out, err := toPage(sp)
	if err != nil {
		return p
	}
	return out
}

// Restock is one restock suggestion.
type Restock struct {
	ProductID         string  `json:"product_id"`
	Available         int64   `json:"available"`
	SoldInWindow      int64   `json:"sold_in_window"`
	UnitsPerMinute    float64 `json:"units_per_minute"`
	MinutesToSellOut  float64 `json:"minutes_to_sell_out"`
	SuggestedQuantity int64   `json:"suggested_restock_qty"`
	Urgency           string  `json:"urgency"`
}

// handleRestock suggests restock quantities from recent sales velocity:
// velocity = units sold in the window / window minutes; a product that will
// sell out within the lead time gets enough units for lead time + cover time.
func (s *Service) handleRestock(w http.ResponseWriter, r *http.Request) {
	store := r.PathValue("storeId")
	window := queryInt(r, "window_minutes", 15, 1, 24*60)
	lead := queryInt(r, "lead_minutes", 30, 1, 24*60)
	cover := queryInt(r, "cover_minutes", 60, 0, 7*24*60)
	rows, err := s.pool.Query(r.Context(), `
		SELECT p.product_id, p.available, coalesce(sum(m.units), 0)
		  FROM store_products p
		  LEFT JOIN sales_minutes m
		    ON m.store_id = p.store_id AND m.product_id = p.product_id
		   AND m.minute >= date_trunc('minute', now()) - make_interval(mins => $2)
		 WHERE p.store_id = $1
		 GROUP BY p.product_id, p.available
		 ORDER BY p.product_id`, store, window)
	if err != nil {
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: "try again", RetryAfterSeconds: 1})
		return
	}
	defer rows.Close()
	out := []Restock{}
	for rows.Next() {
		var x Restock
		if err := rows.Scan(&x.ProductID, &x.Available, &x.SoldInWindow); err != nil {
			httpx.Err(w, r, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		x.UnitsPerMinute = round2(float64(x.SoldInWindow) / float64(window))
		x.MinutesToSellOut = -1
		x.Urgency = "none"
		if x.UnitsPerMinute > 0 {
			x.MinutesToSellOut = round2(float64(x.Available) / x.UnitsPerMinute)
			need := int64(math.Ceil(x.UnitsPerMinute*float64(lead+cover))) - x.Available
			if x.MinutesToSellOut <= float64(lead) && need > 0 {
				x.SuggestedQuantity = need
				x.Urgency = "high"
				if x.MinutesToSellOut > float64(lead)/2 {
					x.Urgency = "medium"
				}
			}
		}
		out = append(out, x)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"store_id": store, "window_minutes": window, "lead_minutes": lead, "cover_minutes": cover, "suggestions": out,
	})
}

func (s *Service) handleReplay(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Replay(ctx); err != nil {
		httpx.Err(w, r, http.StatusServiceUnavailable, "REPLAY_FAILED", err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"status": "replaying", "from": "offset 0"})
}

func (s *Service) handleStatus(w http.ResponseWriter, r *http.Request) {
	var rows int64
	var newest *time.Time
	_ = s.pool.QueryRow(r.Context(), `SELECT count(*), max(as_of) FROM store_products`).Scan(&rows, &newest)
	s.mu.Lock()
	replays := s.replays
	s.mu.Unlock()
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"products": rows, "newest_event": newest, "replays": replays})
}

func queryInt(r *http.Request, key string, def, min, max int) int {
	v, err := strconv.Atoi(r.URL.Query().Get(key))
	if err != nil || v < min || v > max {
		return def
	}
	return v
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }

// handleSummary totals the read model for products whose id starts with a
// prefix, to compare with inventory's audit after a large run.
func (s *Service) handleSummary(w http.ResponseWriter, r *http.Request) {
	prefix := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(r.URL.Query().Get("product_prefix")) + "%"
	var skus, total, available, reserved, sold int64
	var newest *time.Time
	err := s.pool.QueryRow(r.Context(), `
		SELECT count(*), coalesce(sum(total), 0), coalesce(sum(available), 0), coalesce(sum(reserved), 0),
		       coalesce(sum(sold), 0), max(as_of)
		  FROM store_products WHERE product_id LIKE $1`, prefix).Scan(&skus, &total, &available, &reserved, &sold, &newest)
	if err != nil {
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: err.Error(), RetryAfterSeconds: 1})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"skus": skus, "total": total, "available": available, "reserved": reserved, "sold": sold, "newest_event": newest,
	})
}
