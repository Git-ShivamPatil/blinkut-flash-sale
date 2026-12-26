package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

type evalSetupRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Stock     *int64 `json:"stock"`
	Users     *int   `json:"users"`
	// Optional product data for demos; ignored when the product exists.
	Name    string `json:"name,omitempty"`
	Price   int64  `json:"price,omitempty"`
	IsFlash bool   `json:"is_flash,omitempty"`
	// Optional store location for demos of "nearest store with stock";
	// fills in a store that has none, never moves one.
	Lat *float64 `json:"lat,omitempty"`
	Lng *float64 `json:"lng,omitempty"`
}

type evalUser struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

const maxEvalUsers = 20000

// handleEvalSetup is the evaluation hook from the brief:
// POST /api/eval/setup {"store_id","product_id","stock","users"}
// seeds exactly that stock and returns {"users":[{"id","token"}]}.
// It exists only when EVAL_MODE=true.
func (g *Gateway) handleEvalSetup(w http.ResponseWriter, r *http.Request) {
	if !g.cfg.EvalMode {
		httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "not found")
		return
	}
	if g.rateLimited(w, r, "ip:"+clientIP(r)+":eval", g.cfg.Limits.EvalPerIP) {
		return
	}
	var req evalSetupRequest
	if err := httpx.DecodeJSON(r, &req, 16<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	switch {
	case req.StoreID == "" || len(req.StoreID) > 64 || strings.TrimSpace(req.StoreID) != req.StoreID:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_id is required (at most 64 characters)")
		return
	case req.ProductID == "" || len(req.ProductID) > 64 || strings.TrimSpace(req.ProductID) != req.ProductID:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "product_id is required (at most 64 characters)")
		return
	case req.Stock == nil || *req.Stock < 0 || *req.Stock > 10_000_000:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "stock must be between 0 and 10,000,000")
		return
	case (req.Lat == nil) != (req.Lng == nil),
		req.Lat != nil && (*req.Lat < -90 || *req.Lat > 90 || *req.Lng < -180 || *req.Lng > 180):
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "lat and lng go together: lat in [-90, 90], lng in [-180, 180]")
		return
	case req.Users != nil && (*req.Users < 0 || *req.Users > maxEvalUsers):
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", fmt.Sprintf("users must be between 0 and %d", maxEvalUsers))
		return
	}
	users := 0
	if req.Users != nil {
		users = *req.Users
	}

	seed := map[string]any{"store_id": req.StoreID, "product_id": req.ProductID, "stock": *req.Stock}
	if req.Name != "" || req.Price > 0 || req.IsFlash {
		seed["product"] = map[string]any{"name": req.Name, "price": req.Price, "is_flash": req.IsFlash}
	}
	if req.Lat != nil {
		seed["store_location"] = map[string]float64{"lat": *req.Lat, "lng": *req.Lng}
	}
	var seeded struct {
		Stock struct {
			Epoch   int64 `json:"epoch"`
			Version int64 `json:"version"`
		} `json:"stock"`
	}
	status, err := g.callInternal(r.Context(), g.cfg.Inventory, http.MethodPost, "/internal/seed", seed, &seeded)
	if err != nil || status != http.StatusOK {
		logx.From(r.Context()).Error("eval seed failed", "status", status, "error", fmt.Sprint(err))
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{
			Error: "UNAVAILABLE", Message: "could not seed stock", RetryAfterSeconds: 1,
		})
		return
	}

	// Read-your-writes for the test hook: wait (at most 3 s) until the
	// catalog read model shows the seeded stock, so a test that reads the
	// catalog right after setup sees the product. Normal traffic never waits.
	g.waitForCatalog(r.Context(), req.StoreID, req.ProductID, seeded.Stock.Version)

	out := make([]evalUser, users)
	for i := range out {
		id := "u_" + reqctx.NewID()
		tok, err := g.cfg.Clients.Issue(id, g.cfg.EvalTokenTTL)
		if err != nil {
			httpx.Err(w, r, http.StatusInternalServerError, "INTERNAL", "could not issue tokens")
			return
		}
		out[i] = evalUser{ID: id, Token: tok}
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"users":       out,
		"store_id":    req.StoreID,
		"product_id":  req.ProductID,
		"stock":       *req.Stock,
		"stock_epoch": seeded.Stock.Epoch,
	})
}

// handleEvalAudit returns the inventory audit for one product at one store:
// counters, the reservations behind them, and the oversold count (always 0).
func (g *Gateway) handleEvalAudit(w http.ResponseWriter, r *http.Request) {
	if !g.cfg.EvalMode {
		httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "not found")
		return
	}
	store, product := r.URL.Query().Get("store_id"), r.URL.Query().Get("product_id")
	if store == "" || product == "" {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_id and product_id are required")
		return
	}
	var audit json.RawMessage
	path := "/internal/stock/" + url.PathEscape(store) + "/" + url.PathEscape(product) + "/audit"
	status, err := g.callInternal(r.Context(), g.cfg.Inventory, http.MethodGet, path, nil, &audit)
	if err != nil {
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: "inventory unavailable", RetryAfterSeconds: 1})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(audit)
}

// callInternal makes a service-to-service JSON call (10 s timeout).
func (g *Gateway) callInternal(ctx context.Context, u *Upstream, method, path string, in, out any) (int, error) {
	return g.callInternalTimeout(ctx, u, method, path, in, out, 10*time.Second)
}

func (g *Gateway) callInternalTimeout(ctx context.Context, u *Upstream, method, path string, in, out any, timeout time.Duration) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, u.URL.String()+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(reqctx.HeaderCorrelationID, reqctx.CorrelationID(ctx))
	tok, err := g.cfg.Services.TokenFor(u.Name)
	if err != nil {
		return 0, err
	}
	req.Header.Set(auth.HeaderServiceToken, tok)
	resp, err := g.tbuf.rt.RoundTrip(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil && err != io.EOF {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// waitForCatalog polls the catalog until the product shows at least version.
func (g *Gateway) waitForCatalog(ctx context.Context, storeID, productID string, version int64) {
	if g.cfg.Catalog == nil {
		return
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var page struct {
			Products []struct {
				ProductID string `json:"product_id"`
				Version   int64  `json:"version"`
			} `json:"products"`
		}
		status, err := g.callInternal(ctx, g.cfg.Catalog, http.MethodGet, "/api/stores/"+url.PathEscape(storeID)+"/products", nil, &page)
		if err == nil && status == http.StatusOK {
			for _, p := range page.Products {
				if p.ProductID == productID && p.Version >= version {
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(25 * time.Millisecond):
		}
	}
	logx.From(ctx).Warn("catalog did not show the seeded stock within 3 s", "store_id", storeID, "product_id", productID)
}
