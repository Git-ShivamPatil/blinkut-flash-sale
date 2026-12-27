// Package gateway is the only public entry point. It authenticates
// customers, applies rate limits, runs the waiting room for flash products,
// sheds load when an upstream slows down, and forwards requests to the
// services with a service token.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Upstream is one backend service.
type Upstream struct {
	Name    string // service name, also the audience of its service token
	URL     *url.URL
	Timeout time.Duration
	Limiter *ConcurrencyLimiter
	proxy   *httputil.ReverseProxy
}

// Limits groups the rate limits the gateway applies.
type Limits struct {
	ReservePerUser  Limit
	CheckoutPerUser Limit
	OtherPerUser    Limit
	PerIP           Limit // anonymous reads and webhooks
	EvalPerIP       Limit
	OpsPerIP        Limit
	MCPPerIP        Limit
}

// Config wires the gateway.
type Config struct {
	Inventory, Checkout, Catalog, Ops *Upstream
	Clients                           *auth.Clients
	Services                          *auth.Services
	Redis                             *redis.Client
	Limits                            Limits
	WaitingRoom                       *WaitingRoom
	EvalMode                          bool
	EvalTokenTTL                      time.Duration
	AdminToken                        string
	// CORS lists the browser origins (the portfolio's project page) that may
	// call the public API. Nil or empty: no CORS headers at all.
	CORS *CORS
}

// Gateway holds the routing table and the protections.
type Gateway struct {
	cfg   Config
	rl    *RateLimiter
	local *LocalLimiter
	mux   *http.ServeMux
	tbuf  *transport
}

// New builds the gateway and registers its routes on mux.
func New(cfg Config, mux *http.ServeMux) *Gateway {
	g := &Gateway{cfg: cfg, rl: &RateLimiter{rdb: cfg.Redis}, local: NewLocalLimiter(), mux: mux, tbuf: newTransport()}
	for _, u := range []*Upstream{cfg.Inventory, cfg.Checkout, cfg.Catalog, cfg.Ops} {
		if u != nil {
			g.prepare(u)
		}
	}
	l := cfg.Limits
	// Every public route answers browsers on the allowed origins (CORS);
	// admin routes are for operators and stay out of it.
	handle := func(pattern string, h http.Handler) { mux.Handle(pattern, cfg.CORS.Wrap(h)) }
	if cfg.CORS.enabled() {
		mux.HandleFunc("OPTIONS /api/", cfg.CORS.Preflight)
	}

	// Catalog: public, per-IP limited, served from the read model.
	handle("GET /api/stores/{storeId}/products", g.public(l.PerIP, cfg.Catalog))
	handle("GET /api/stores/{storeId}/restock-suggestions", g.public(l.PerIP, cfg.Catalog))

	// Cart: customer token, per-user limits, waiting room on flash products.
	handle("POST /api/cart/reserve", g.customer(l.ReservePerUser, cfg.Inventory, g.waitingRoom))
	handle("POST /api/cart/release", g.customer(l.OtherPerUser, cfg.Inventory, nil))
	handle("GET /api/reservations/{id}", g.customer(l.OtherPerUser, cfg.Inventory, nil))
	handle("POST /api/cart/reserve-nearest", g.customer(l.ReservePerUser, cfg.Inventory, nil))

	// Checkout and orders.
	handle("POST /api/checkout", g.customer(l.CheckoutPerUser, cfg.Checkout, nil))
	handle("GET /api/orders/{id}", g.optionalCustomer(l.OtherPerUser, l.PerIP, cfg.Checkout))
	handle("GET /api/orders/{id}/timeline", g.customer(l.OtherPerUser, cfg.Checkout, nil))

	// Payment provider callbacks: no customer token; the checkout service
	// verifies the HMAC signature over the untouched raw body.
	handle("POST /api/payments/webhook", g.public(l.PerIP, cfg.Checkout))

	// AI ops copilot, and the cached public summary of the running system.
	// The copilot's page itself is static, served by the edge at /ops.
	if cfg.Ops != nil {
		handle("POST /api/ops/ask", g.public(l.OpsPerIP, cfg.Ops))
		handle("POST /api/ops/mcp", g.public(l.MCPPerIP, cfg.Ops))
		handle("GET /api/ops/", g.public(l.PerIP, cfg.Ops))
		handle("GET /api/public/stats", g.public(l.PerIP, cfg.Ops))
	}

	// Evaluation hook.
	handle("POST /api/eval/setup", http.HandlerFunc(g.handleEvalSetup))
	handle("GET /api/eval/audit", http.HandlerFunc(g.handleEvalAudit))

	g.registerAdmin(mux)
	return g
}

// transport is shared by every upstream: keep-alive pools sized for spikes.
type transport struct{ rt *http.Transport }

func newTransport() *transport {
	return &transport{rt: &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          2048,
		MaxIdleConnsPerHost:   1024,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
	}}
}

func (g *Gateway) prepare(u *Upstream) {
	u.proxy = &httputil.ReverseProxy{
		Transport: g.tbuf.rt,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(u.URL)
			pr.Out.Host = u.URL.Host
			pr.SetXForwarded()
			// Never trust identity headers from the outside.
			pr.Out.Header.Del(auth.HeaderServiceToken)
			pr.Out.Header.Del(auth.HeaderUserID)
			ctx := pr.In.Context()
			pr.Out.Header.Set(reqctx.HeaderCorrelationID, reqctx.CorrelationID(ctx))
			if tok, err := g.cfg.Services.TokenFor(u.Name); err == nil {
				pr.Out.Header.Set(auth.HeaderServiceToken, tok)
			}
			if uid := reqctx.UserID(ctx); uid != "" {
				pr.Out.Header.Set(auth.HeaderUserID, uid)
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			kind := "unavailable"
			status := http.StatusServiceUnavailable
			if errors.Is(err, context.DeadlineExceeded) {
				kind, status = "timeout", http.StatusGatewayTimeout
			}
			if r.Context().Err() != nil && !errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				kind = "client_gone"
			}
			upstreamErrors.WithLabelValues(u.Name, kind).Inc()
			logx.From(r.Context()).Error("upstream request failed", "upstream", u.Name, "kind", kind, "error", err.Error())
			httpx.WriteError(w, r, status, httpx.Error{
				Error: strings.ToUpper(kind), Message: u.Name + " is not responding, retry shortly", RetryAfterSeconds: 1,
			})
		},
	}
}

// forward sends the request to u under its concurrency limit and timeout.
func (g *Gateway) forward(w http.ResponseWriter, r *http.Request, u *Upstream) {
	if u == nil {
		httpx.Err(w, r, http.StatusNotImplemented, "NOT_AVAILABLE", "this feature is not deployed")
		return
	}
	done, ok := u.Limiter.Acquire(r.Context())
	if !ok {
		shed.WithLabelValues(r.Pattern, "overloaded").Inc()
		httpx.WriteError(w, r, http.StatusTooManyRequests, httpx.Error{
			Error: "OVERLOADED", Message: u.Name + " is at capacity, retry shortly", RetryAfterSeconds: 1,
		})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), u.Timeout)
	defer cancel()
	rec := &codeRecorder{ResponseWriter: w}
	start := time.Now()
	u.proxy.ServeHTTP(rec, r.WithContext(ctx))
	done(time.Since(start), rec.code >= 500)
}

type codeRecorder struct {
	http.ResponseWriter
	code int
}

func (c *codeRecorder) WriteHeader(code int) {
	if c.code == 0 {
		c.code = code
	}
	c.ResponseWriter.WriteHeader(code)
}

func (c *codeRecorder) Unwrap() http.ResponseWriter { return c.ResponseWriter }

// clientIP returns the caller's address. Caddy, the only thing that can
// reach the gateway, sets X-Forwarded-For to the client address it
// resolved (the tunnel's Cf-Connecting-Ip or X-Forwarded-For, believed only
// from private peers), so the first entry can be trusted.
func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if i := strings.IndexByte(xff, ','); i >= 0 {
			xff = xff[:i]
		}
		return strings.TrimSpace(xff)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (g *Gateway) rateLimited(w http.ResponseWriter, r *http.Request, key string, lim Limit) bool {
	if lim.Rate <= 0 {
		return false
	}
	var ok bool
	var wait time.Duration
	if strings.HasPrefix(key, "ip:") {
		ok, wait = g.local.Allow(key, lim) // per-IP: in memory, per replica
	} else {
		ok, wait = g.rl.Allow(r.Context(), key, lim) // per-user: shared in Redis
	}
	if ok {
		return false
	}
	shed.WithLabelValues(r.Pattern, "rate_limited").Inc()
	secs := int(wait.Seconds() + 0.999)
	if secs < 1 {
		secs = 1
	}
	httpx.WriteError(w, r, http.StatusTooManyRequests, httpx.Error{
		Error: "RATE_LIMITED", Message: "too many requests, slow down", RetryAfterSeconds: secs,
	})
	return true
}

// public routes need no token and are limited per client IP.
func (g *Gateway) public(lim Limit, u *Upstream) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if g.rateLimited(w, r, "ip:"+clientIP(r)+":"+r.Pattern, lim) {
			return
		}
		g.forward(w, r, u)
	})
}

type gate func(w http.ResponseWriter, r *http.Request) bool

// customer routes need a valid bearer token and are limited per user.
func (g *Gateway) customer(lim Limit, u *Upstream, extra gate) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uid, err := g.cfg.Clients.Verify(auth.BearerToken(r))
		if err != nil {
			httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "a valid bearer token is required")
			return
		}
		r = r.WithContext(reqctx.WithUserID(r.Context(), uid))
		if g.rateLimited(w, r, "user:"+uid+":"+r.Pattern, lim) {
			return
		}
		if extra != nil && !extra(w, r) {
			return
		}
		g.forward(w, r, u)
	})
}

// optionalCustomer routes work with or without a token. A token that is
// present must be valid.
func (g *Gateway) optionalCustomer(userLim, ipLim Limit, u *Upstream) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tok := auth.BearerToken(r); tok != "" {
			uid, err := g.cfg.Clients.Verify(tok)
			if err != nil {
				httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "invalid bearer token")
				return
			}
			r = r.WithContext(reqctx.WithUserID(r.Context(), uid))
			if g.rateLimited(w, r, "user:"+uid+":"+r.Pattern, userLim) {
				return
			}
		} else if g.rateLimited(w, r, "ip:"+clientIP(r)+":"+r.Pattern, ipLim) {
			return
		}
		g.forward(w, r, u)
	})
}

// waitingRoom queues reserve requests for flash products. It reads the
// product from the body and puts the body back for the proxy.
func (g *Gateway) waitingRoom(w http.ResponseWriter, r *http.Request) bool {
	if g.cfg.WaitingRoom == nil {
		return true
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<10))
	if err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "could not read body")
		return false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	var req struct {
		StoreID   string `json:"store_id"`
		ProductID string `json:"product_id"`
	}
	if json.Unmarshal(body, &req) != nil || req.ProductID == "" {
		return true // let inventory return the validation error
	}
	adm := g.cfg.WaitingRoom.Admit(r.Context(), req.StoreID, req.ProductID, reqctx.UserID(r.Context()))
	if adm.Admitted {
		return true
	}
	shed.WithLabelValues(r.Pattern, "waiting_room").Inc()
	w.Header().Set("X-Queue-Position", strconv.FormatInt(adm.Position, 10))
	httpx.WriteError(w, r, http.StatusTooManyRequests, httpx.Error{
		Error:             "WAITING_ROOM",
		Message:           "high demand for this product; you are in the queue and keep your place when you retry",
		RetryAfterSeconds: adm.RetryAfter,
		QueuePosition:     adm.Position,
		QueueTicket:       itoa(adm.Ticket),
	})
	return false
}
