package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// Public serves GET /api/public/stats: a small, read-only, cached summary of
// the running system for public pages (the portfolio's project page polls
// it). It takes no parameters, so it cannot be turned into a query
// interface, and it is cached, so any number of visitors cost one round of
// Prometheus queries every few seconds and one stock audit every half minute.
type Public struct {
	Analyzer     *Analyzer
	InventoryURL string
	Services     *auth.Services
	GameDay      *GameDay
	HTTP         *http.Client

	// MetricsTTL and AuditTTL bound how stale the answer may be.
	MetricsTTL, AuditTTL time.Duration

	mu       sync.Mutex
	cached   *PublicStats
	cachedAt time.Time
	audit    *AuditTotals
	auditAt  time.Time
	flight   singleflight.Group
}

// PublicStats is the public summary. Latencies and lags are null when there
// was no traffic to measure.
type PublicStats struct {
	At                time.Time    `json:"at"`
	RequestsPerSecond float64      `json:"requests_per_second"`
	ErrorShare        float64      `json:"error_share"`
	ReserveP95Ms      *float64     `json:"reserve_p95_ms"`
	CheckoutP95Ms     *float64     `json:"checkout_p95_ms"`
	CatalogP95Ms      *float64     `json:"catalog_p95_ms"`
	ReadModelLagMs    *float64     `json:"read_model_lag_p95_ms"`
	OutboxPending     float64      `json:"outbox_pending"`
	ShedLastMinute    float64      `json:"shed_last_minute"`
	OrdersLastHour    float64      `json:"orders_confirmed_last_hour"`
	ReservedLastHour  float64      `json:"reservations_last_hour"`
	DeadLettersHour   float64      `json:"dead_letters_last_hour"`
	Audit             *AuditTotals `json:"audit,omitempty"`
	NextGameDay       *time.Time   `json:"next_game_day,omitempty"`
	Problems          []string     `json:"problems,omitempty"`
}

// AuditTotals is inventory's audit over every stock row: units sold or held
// beyond what was seeded (must be 0) and rows whose counters disagree with
// their reservations (must be 0).
type AuditTotals struct {
	StockRows  int64     `json:"stock_rows"`
	Units      int64     `json:"units"`
	Available  int64     `json:"available"`
	Reserved   int64     `json:"reserved"`
	Sold       int64     `json:"sold"`
	Oversold   int64     `json:"oversold_units"`
	Mismatched int64     `json:"mismatched_rows"`
	At         time.Time `json:"at"`
}

type statQuery struct {
	promql string
	into   func(s *PublicStats, v float64, ok bool)
}

func ms(v float64, ok bool) *float64 {
	if !ok {
		return nil
	}
	x := math.Round(v*1000*10) / 10
	return &x
}

func num(v float64, ok bool) float64 {
	if !ok {
		return 0
	}
	return math.Round(v*100) / 100
}

var statQueries = []statQuery{
	{`sum(rate(http_requests_total{service="gateway"}[1m]))`,
		func(s *PublicStats, v float64, ok bool) { s.RequestsPerSecond = num(v, ok) }},
	{`(sum(rate(http_requests_total{service="gateway",code=~"5.."}[5m])) or vector(0)) / (sum(rate(http_requests_total{service="gateway"}[5m])) > 0)`,
		func(s *PublicStats, v float64, ok bool) {
			if ok {
				s.ErrorShare = math.Round(v*1e5) / 1e5
			}
		}},
	{`histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{service="inventory",route="POST /api/cart/reserve"}[5m])))`,
		func(s *PublicStats, v float64, ok bool) { s.ReserveP95Ms = ms(v, ok) }},
	{`histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{service="checkout",route="POST /api/checkout"}[5m])))`,
		func(s *PublicStats, v float64, ok bool) { s.CheckoutP95Ms = ms(v, ok) }},
	{`histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{service="catalog",route="GET /api/stores/{storeId}/products"}[5m])))`,
		func(s *PublicStats, v float64, ok bool) { s.CatalogP95Ms = ms(v, ok) }},
	{`histogram_quantile(0.95, sum by (le) (rate(consumer_event_age_seconds_bucket{group="catalog-projector"}[5m])))`,
		func(s *PublicStats, v float64, ok bool) { s.ReadModelLagMs = ms(v, ok) }},
	{`sum(outbox_pending)`,
		func(s *PublicStats, v float64, ok bool) { s.OutboxPending = num(v, ok) }},
	{`sum(increase(gateway_shed_total[1m])) or vector(0)`,
		func(s *PublicStats, v float64, ok bool) { s.ShedLastMinute = math.Round(num(v, ok)) }},
	{`sum(increase(checkout_saga_total{transition="confirmed"}[1h])) or vector(0)`,
		func(s *PublicStats, v float64, ok bool) { s.OrdersLastHour = math.Round(num(v, ok)) }},
	{`sum(increase(inventory_reserve_total{outcome="ok"}[1h])) or vector(0)`,
		func(s *PublicStats, v float64, ok bool) { s.ReservedLastHour = math.Round(num(v, ok)) }},
	{`sum(increase(consumer_events_total{outcome="dlq"}[1h])) or vector(0)`,
		func(s *PublicStats, v float64, ok bool) { s.DeadLettersHour = math.Round(num(v, ok)) }},
}

// Stats returns the cached summary, refreshing it when it is older than
// MetricsTTL. Concurrent refreshes share one round of queries.
func (p *Public) Stats(ctx context.Context) PublicStats {
	p.mu.Lock()
	if p.cached != nil && time.Since(p.cachedAt) < p.MetricsTTL {
		s := *p.cached
		p.mu.Unlock()
		return s
	}
	p.mu.Unlock()
	v, _, _ := p.flight.Do("stats", func() (any, error) {
		s := p.collect(context.WithoutCancel(ctx))
		p.mu.Lock()
		p.cached, p.cachedAt = &s, time.Now()
		p.mu.Unlock()
		return s, nil
	})
	return v.(PublicStats)
}

func (p *Public) collect(ctx context.Context) PublicStats {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	now := time.Now()
	s := PublicStats{At: now.In(p.Analyzer.Loc)}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, q := range statQueries {
		wg.Add(1)
		go func(q statQuery) {
			defer wg.Done()
			res, err := p.Analyzer.Prom.Query(ctx, q.promql, now)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				s.Problems = append(s.Problems, "metrics unavailable")
				return
			}
			v, ok := 0.0, len(res) > 0
			if ok {
				v = res[0].Value
				ok = !math.IsNaN(v) && !math.IsInf(v, 0)
			}
			q.into(&s, v, ok)
		}(q)
	}
	audit, err := p.auditTotals(ctx)
	wg.Wait()
	if err != nil {
		s.Problems = append(s.Problems, "stock audit unavailable")
	}
	s.Audit = audit
	if p.GameDay != nil {
		next := p.GameDay.nextStart(now).Add(p.GameDay.FaultAfter)
		s.NextGameDay = &next
	}
	if len(s.Problems) > 1 { // one note per kind of problem is enough
		seen := map[string]bool{}
		var uniq []string
		for _, pr := range s.Problems {
			if !seen[pr] {
				seen[pr] = true
				uniq = append(uniq, pr)
			}
		}
		s.Problems = uniq
	}
	return s
}

// auditTotals asks inventory to audit every stock row, at most every
// AuditTTL; the last good audit is reused when inventory is unavailable.
func (p *Public) auditTotals(ctx context.Context) (*AuditTotals, error) {
	p.mu.Lock()
	if p.audit != nil && time.Since(p.auditAt) < p.AuditTTL {
		a := p.audit
		p.mu.Unlock()
		return a, nil
	}
	last := p.audit
	p.mu.Unlock()

	var raw struct {
		SKUs       int64 `json:"skus"`
		Total      int64 `json:"total"`
		Available  int64 `json:"available"`
		Reserved   int64 `json:"reserved"`
		Sold       int64 `json:"sold"`
		Mismatched int64 `json:"mismatched_skus"`
		Oversold   int64 `json:"oversold_units"`
	}
	if err := p.getInternal(ctx, p.InventoryURL+"/internal/audit-summary", "inventory", &raw); err != nil {
		return last, err
	}
	a := &AuditTotals{StockRows: raw.SKUs, Units: raw.Total, Available: raw.Available, Reserved: raw.Reserved,
		Sold: raw.Sold, Oversold: raw.Oversold, Mismatched: raw.Mismatched, At: time.Now().In(p.Analyzer.Loc)}
	p.mu.Lock()
	p.audit, p.auditAt = a, time.Now()
	p.mu.Unlock()
	return a, nil
}

func (p *Public) getInternal(ctx context.Context, url, audience string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	tok, err := p.Services.TokenFor(audience)
	if err != nil {
		return err
	}
	req.Header.Set(auth.HeaderServiceToken, tok)
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %d", audience, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out)
}

// Routes registers the public endpoint (called through the gateway).
func (p *Public) Routes(mux *http.ServeMux, svcAuth *auth.Services) {
	mux.Handle("GET /api/public/stats", svcAuth.Require("gateway")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=5")
		httpx.WriteJSON(w, http.StatusOK, p.Stats(r.Context()))
	})))
}
