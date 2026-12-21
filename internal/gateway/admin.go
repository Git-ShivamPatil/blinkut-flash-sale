package gateway

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// registerAdmin adds operator endpoints. Each one needs X-Admin-Token.
func (g *Gateway) registerAdmin(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/admin/catalog/replay", g.adminCall(func() *Upstream { return g.cfg.Catalog }, http.MethodPost, "/internal/replay"))
	mux.HandleFunc("GET /api/admin/catalog/status", g.adminCall(func() *Upstream { return g.cfg.Catalog }, http.MethodGet, "/internal/status"))
	mux.HandleFunc("POST /api/admin/gameday", g.adminCall(func() *Upstream { return g.cfg.Ops }, http.MethodPost, "/internal/gameday"))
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
		var out json.RawMessage
		status, err := g.callInternal(r.Context(), u, method, path, nil, &out)
		if err != nil {
			httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: err.Error(), RetryAfterSeconds: 1})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(out)
	}
}
