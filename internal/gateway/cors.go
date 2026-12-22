package gateway

import (
	"net/http"
	"path"
	"strings"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// CORS lets browser pages on allowed origins (the project page on the
// portfolio site) call the public API directly.
//
// The API authenticates with bearer tokens, never cookies, so CORS here only
// decides which pages may read responses in a browser; it is not a
// credential boundary, and Access-Control-Allow-Credentials is never sent.
// Every request still meets the same token checks and rate limits, and
// error responses (401, 409, 429) carry the CORS headers too, so a page can
// read a 429's Retry-After and back off properly.
type CORS struct {
	exact    map[string]bool
	patterns []string // path.Match patterns, for example https://*.vercel.app
}

const (
	corsMethods = "GET, POST, OPTIONS"
	corsHeaders = "Authorization, Content-Type, Idempotency-Key, X-Correlation-Id"
	corsExpose  = "Retry-After, X-Correlation-Id, Idempotent-Replayed, X-Queue-Position, ETag"
)

// NewCORS parses a comma-separated list of origins. An entry with "*" is a
// pattern where "*" matches any characters except "/" (one host label or
// several), for example "https://*.vercel.app". An empty list disables CORS.
func NewCORS(origins string) *CORS {
	c := &CORS{exact: map[string]bool{}}
	for _, o := range strings.Split(origins, ",") {
		o = strings.TrimRight(strings.TrimSpace(o), "/")
		switch {
		case o == "":
		case strings.Contains(o, "*"):
			c.patterns = append(c.patterns, o)
		default:
			c.exact[o] = true
		}
	}
	return c
}

func (c *CORS) enabled() bool { return c != nil && (len(c.exact) > 0 || len(c.patterns) > 0) }

// Allowed reports whether a browser page on origin may call the API.
func (c *CORS) Allowed(origin string) bool {
	if !c.enabled() || origin == "" || len(origin) > 253 {
		return false
	}
	if c.exact[origin] {
		return true
	}
	for _, p := range c.patterns {
		if ok, _ := path.Match(p, origin); ok {
			return true
		}
	}
	return false
}

// Wrap adds the CORS response headers for allowed origins. It sets them
// before the handler runs, so they survive whatever the handler (or the
// proxied service) writes.
func (c *CORS) Wrap(next http.Handler) http.Handler {
	if !c.enabled() {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o := r.Header.Get("Origin"); c.Allowed(o) {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", o)
			h.Add("Vary", "Origin")
			h.Set("Access-Control-Expose-Headers", corsExpose)
		}
		next.ServeHTTP(w, r)
	})
}

// Preflight answers the browser's OPTIONS request that precedes a request
// with an Authorization header or a JSON body.
func (c *CORS) Preflight(w http.ResponseWriter, r *http.Request) {
	o := r.Header.Get("Origin")
	if !c.Allowed(o) {
		httpx.Err(w, r, http.StatusForbidden, "ORIGIN_NOT_ALLOWED", "this origin may not call the API from a browser")
		return
	}
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", o)
	h.Add("Vary", "Origin")
	h.Set("Access-Control-Allow-Methods", corsMethods)
	h.Set("Access-Control-Allow-Headers", corsHeaders)
	h.Set("Access-Control-Max-Age", "600")
	w.WriteHeader(http.StatusNoContent)
}
