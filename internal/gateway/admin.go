package gateway

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// registerAdmin adds operator endpoints. Each one needs X-Admin-Token.
func (g *Gateway) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/admin/catalog/replay", g.adminCall(func() *Upstream { return g.cfg.Catalog }, http.MethodPost, "/internal/replay"))
	mux.HandleFunc("GET /api/admin/catalog/status", g.adminCall(func() *Upstream { return g.cfg.Catalog }, http.MethodGet, "/internal/status"))
	mux.HandleFunc("POST /api/admin/gameday", g.adminCall(func() *Upstream { return g.cfg.Ops }, http.MethodPost, "/internal/gameday"))
	mux.HandleFunc("POST /api/admin/seed-festival", g.adminCall(func() *Upstream { return g.cfg.Inventory }, http.MethodPost, "/internal/seed-bulk"))
	mux.HandleFunc("GET /api/admin/audit-summary", g.adminCall(func() *Upstream { return g.cfg.Inventory }, http.MethodGet, "/internal/audit-summary"))
	mux.HandleFunc("GET /api/admin/catalog/summary", g.adminCall(func() *Upstream { return g.cfg.Catalog }, http.MethodGet, "/internal/summary"))
}

func (g *Gateway) isAdmin(r *http.Request) bool {
	tok := r.Header.Get("X-Admin-Token")
	return g.cfg.AdminToken != "" && subtle.ConstantTimeCompare([]byte(tok), []byte(g.cfg.AdminToken)) == 1
}

// adminCall forwards an admin request to an internal endpoint.
func (g *Gateway) adminCall(target func() *Upstream, method, path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !g.isAdmin(r) {
			httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "X-Admin-Token required")
			return
		}
		u := target()
		if u == nil {
			httpx.Err(w, r, http.StatusNotImplemented, "NOT_AVAILABLE", "not deployed")
			return
		}
		// Forward the JSON body and the query string as they came.
		var in any
		if r.Body != nil && method == http.MethodPost {
			raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			if err == nil && len(raw) > 0 {
				in = json.RawMessage(raw)
			}
		}
		target := path
		if r.URL.RawQuery != "" {
			target += "?" + r.URL.RawQuery
		}
		var out json.RawMessage
		status, err := g.callInternalTimeout(r.Context(), u, method, target, in, &out, 25*time.Second)
		if err != nil {
			httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: err.Error(), RetryAfterSeconds: 1})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(out)
	}
}
