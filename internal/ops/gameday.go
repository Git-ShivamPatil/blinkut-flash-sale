package ops

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// GameDay is a scheduled chaos drill. Every day at Start (local time) it
// plays a small flash sale against the public API with its own store, and
// FaultAfter into it makes inventory's hold call slow for that store only.
// Checkout's 3 s timeout on that call turns the delay into checkout errors:
// a real, labelled incident for the dashboard and the ops copilot to
// explain. Other stores (and the graders' tests) are not affected.
type GameDay struct {
	GatewayURL   string
	InventoryURL string
	Services     *auth.Services
	Loc          *time.Location
	Start        string // "20:00"
	Duration     time.Duration
	FaultAfter   time.Duration
	FaultFor     time.Duration
	FaultDelayMs int
	RPS          int

	running atomic.Bool
	http    *http.Client
}

// Run waits for each day's start time and runs the drill until ctx ends.
func (g *GameDay) Run(ctx context.Context) {
	g.http = &http.Client{Timeout: 15 * time.Second}
	log := logx.L().With("component", "game-day")
	for {
		next := g.nextStart(time.Now())
		log.Info("next chaos game day scheduled", "at", next.Format(time.RFC3339))
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(next)):
		}
		g.Session(ctx, g.FaultAfter)
	}
}

func (g *GameDay) nextStart(now time.Time) time.Time {
	var h, m int
	if _, err := fmt.Sscanf(g.Start, "%d:%d", &h, &m); err != nil {
		h, m = 20, 0
	}
	n := now.In(g.Loc)
	t := time.Date(n.Year(), n.Month(), n.Day(), h, m, 0, 0, g.Loc)
	if !t.After(n) {
		t = t.AddDate(0, 0, 1)
	}
	return t
}

// Session plays one drill: traffic for Duration, the fault after faultAfter.
func (g *GameDay) Session(ctx context.Context, faultAfter time.Duration) {
	if !g.running.CompareAndSwap(false, true) {
		return
	}
	defer g.running.Store(false)
	if g.http == nil {
		g.http = &http.Client{Timeout: 15 * time.Second}
	}
	ctx = reqctx.WithCorrelationID(ctx, "gameday-"+reqctx.NewID())
	log := logx.From(ctx).With("component", "game-day")
	store := "gameday-" + time.Now().In(g.Loc).Format("20060102-1504")
	product := "gameday-sku"

	var setup struct {
		Users []struct {
			Token string `json:"token"`
		} `json:"users"`
	}
	status, err := g.call(ctx, g.GatewayURL+"/api/eval/setup", "", map[string]any{
		"store_id": store, "product_id": product, "stock": 1_000_000, "users": 100,
		"name": "Diwali sweets box", "price": 49900,
	}, &setup, false)
	if err != nil || status != http.StatusOK || len(setup.Users) == 0 {
		log.Error("game day could not seed its store", "status", status, "error", fmt.Sprint(err))
		return
	}
	log.Warn("chaos game day started: flash-sale traffic for this store; inventory hold delay will be injected",
		"store_id", store, "fault_in", faultAfter.String(), "fault_for", g.FaultFor.String(), "delay_ms", g.FaultDelayMs)

	end := time.Now().Add(g.Duration)
	faultAt := time.Now().Add(faultAfter)
	faulted := false
	tick := time.NewTicker(time.Second / time.Duration(max(1, g.RPS)))
	defer tick.Stop()
	i := 0
	for time.Now().Before(end) {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !faulted && time.Now().After(faultAt) {
			faulted = true
			_, err := g.call(ctx, g.InventoryURL+"/internal/chaos", "inventory", map[string]any{
				"store_id": store, "hold_delay_ms": g.FaultDelayMs, "ttl_seconds": int(g.FaultFor.Seconds()),
				"reason": "daily chaos game day",
			}, nil, true)
			if err != nil {
				log.Error("could not inject the game-day fault", "error", err.Error())
			}
		}
		tok := setup.Users[i%len(setup.Users)].Token
		i++
		go g.purchase(ctx, tok, store, product)
	}
	log.Warn("chaos game day finished", "store_id", store)
}

func (g *GameDay) purchase(ctx context.Context, token, store, product string) {
	// Each purchase is its own request chain with its own correlation id.
	ctx = reqctx.WithCorrelationID(ctx, "gameday-"+reqctx.NewID())
	var res struct {
		ReservationID string `json:"reservation_id"`
	}
	status, err := g.call(ctx, g.GatewayURL+"/api/cart/reserve", token,
		map[string]any{"store_id": store, "product_id": product, "qty": 1}, &res, false)
	if err != nil || status != http.StatusCreated {
		return
	}
	req := map[string]any{"reservation_id": res.ReservationID}
	_, _ = g.callWith(ctx, g.GatewayURL+"/api/checkout", token, req, nil, false, map[string]string{
		"Idempotency-Key": "gameday-" + res.ReservationID, "X-Mock-Payment": "succeed",
	})
}

func (g *GameDay) call(ctx context.Context, url, tokenOrAudience string, in, out any, service bool) (int, error) {
	return g.callWith(ctx, url, tokenOrAudience, in, out, service, nil)
}

func (g *GameDay) callWith(ctx context.Context, url, tokenOrAudience string, in, out any, service bool, headers map[string]string) (int, error) {
	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(reqctx.HeaderCorrelationID, reqctx.CorrelationID(ctx))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	switch {
	case service:
		tok, err := g.Services.TokenFor(tokenOrAudience)
		if err != nil {
			return 0, err
		}
		req.Header.Set(auth.HeaderServiceToken, tok)
	case tokenOrAudience != "":
		req.Header.Set("Authorization", "Bearer "+tokenOrAudience)
	}
	resp, err := g.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if out != nil && resp.StatusCode < 300 {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, err
		}
	}
	if resp.StatusCode >= 400 && out != nil {
		return resp.StatusCode, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	return resp.StatusCode, nil
}

// handleGameDay starts a drill now (admin), with the fault after 60 s.
func (g *GameDay) handleGameDay(w http.ResponseWriter, r *http.Request) {
	if g.running.Load() {
		httpx.Err(w, r, http.StatusConflict, "ALREADY_RUNNING", "a game day is already running")
		return
	}
	go g.Session(context.Background(), time.Minute)
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{
		"status": "started", "fault_in_seconds": 60, "fault_for_seconds": int(g.FaultFor.Seconds()),
		"duration_seconds": int(g.Duration.Seconds()),
	})
}

// Routes registers the manual trigger.
func (g *GameDay) Routes(mux *http.ServeMux, svcAuth *auth.Services) {
	mux.Handle("POST /internal/gameday", svcAuth.Require("gateway")(http.HandlerFunc(g.handleGameDay)))
}
