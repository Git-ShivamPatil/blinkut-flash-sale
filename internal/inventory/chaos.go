package inventory

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

// Chaos injects latency into the hold call for one store (or every store,
// "*") for a limited time. It powers game days: checkout's 3 s timeout on
// that call turns the delay into checkout errors, which the ops copilot then
// has to explain. It is off unless an operator or the game-day scheduler
// turns it on, and it always expires.
type Chaos struct {
	mu     sync.Mutex
	faults map[string]chaosFault
}

type chaosFault struct {
	delay time.Duration
	until time.Time
}

func newChaos() *Chaos { return &Chaos{faults: map[string]chaosFault{}} }

func (c *Chaos) holdDelay(store string) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for _, key := range []string{store, "*"} {
		if f, ok := c.faults[key]; ok {
			if now.Before(f.until) {
				return f.delay
			}
			delete(c.faults, key)
		}
	}
	return 0
}

func (c *Chaos) active() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.faults) > 0
}

type chaosRequest struct {
	StoreID     string `json:"store_id"`
	HoldDelayMs int    `json:"hold_delay_ms"`
	TTLSeconds  int    `json:"ttl_seconds"`
	Reason      string `json:"reason"`
}

func (s *Service) handleChaos(w http.ResponseWriter, r *http.Request) {
	var req chaosRequest
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil || req.StoreID == "" ||
		req.HoldDelayMs < 0 || req.HoldDelayMs > 30_000 || req.TTLSeconds < 1 || req.TTLSeconds > 3600 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_id, hold_delay_ms (0-30000) and ttl_seconds (1-3600) are required")
		return
	}
	until := time.Now().Add(time.Duration(req.TTLSeconds) * time.Second)
	s.chaos.mu.Lock()
	if req.HoldDelayMs == 0 {
		delete(s.chaos.faults, req.StoreID)
	} else {
		s.chaos.faults[req.StoreID] = chaosFault{delay: time.Duration(req.HoldDelayMs) * time.Millisecond, until: until}
	}
	s.chaos.mu.Unlock()
	if req.HoldDelayMs == 0 {
		logx.From(r.Context()).Warn("chaos fault cleared", "fault", "inventory_hold_delay", "store_id", req.StoreID)
	} else {
		logx.From(r.Context()).Warn("chaos fault enabled", "fault", "inventory_hold_delay", "store_id", req.StoreID,
			"delay_ms", req.HoldDelayMs, "until", until.UTC().Format(time.RFC3339), "reason", req.Reason)
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"store_id": req.StoreID, "hold_delay_ms": req.HoldDelayMs, "until": until})
}

// applyHoldChaos sleeps for an injected delay, if one is active for the
// reservation's store.
func (s *Service) applyHoldChaos(ctx context.Context, reservationID string) {
	if !s.chaos.active() {
		return
	}
	res, err := s.store.Get(ctx, reservationID)
	if err != nil {
		return
	}
	if d := s.chaos.holdDelay(res.StoreID); d > 0 {
		logx.From(ctx).Warn("chaos: delaying inventory hold", "store_id", res.StoreID, "delay_ms", d.Milliseconds())
		select {
		case <-ctx.Done():
		case <-time.After(d):
		}
	}
}
