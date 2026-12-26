package httpx

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestJSONFallback(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTeapot) })
	mux.HandleFunc("POST /api/cart/reserve", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusCreated) })
	mux.HandleFunc("GET /api/ops/{$}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("OPTIONS /api/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h := JSONFallback(mux)

	cases := []struct {
		name, method, path string
		status             int // 3 means any redirect
		code, allow        string
	}{
		{"matched route is served as is", "GET", "/api/orders/42", http.StatusTeapot, "", ""},
		{"matched POST", "POST", "/api/cart/reserve", http.StatusCreated, "", ""},
		{"preflight catch-all still works", "OPTIONS", "/api/anything", http.StatusNoContent, "", ""},
		{"unknown path is a JSON 404", "GET", "/nope", http.StatusNotFound, "NOT_FOUND", ""},
		{"unknown API path is 404, not 405 from the OPTIONS catch-all", "GET", "/api/nope", http.StatusNotFound, "NOT_FOUND", ""},
		{"wrong method is a JSON 405 with Allow", "DELETE", "/api/orders/42", http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "GET, HEAD, OPTIONS"},
		{"GET on a POST route is 405", "GET", "/api/cart/reserve", http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "OPTIONS, POST"},
		{"trailing-slash redirect is kept", "GET", "/api/ops", 3, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
			if c.status == 3 {
				if rec.Code/100 != 3 {
					t.Fatalf("status = %d, want a redirect", rec.Code)
				}
				return
			}
			if rec.Code != c.status {
				t.Fatalf("status = %d, want %d", rec.Code, c.status)
			}
			if c.code == "" {
				return
			}
			if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
				t.Fatalf("content type = %q, want application/json", ct)
			}
			var e Error
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Error != c.code || e.Message == "" {
				t.Fatalf("body = %s (err %v), want error %s with a message", rec.Body.String(), err, c.code)
			}
			if got := rec.Header().Get("Allow"); got != c.allow {
				t.Fatalf("Allow = %q, want %q", got, c.allow)
			}
		})
	}
}
