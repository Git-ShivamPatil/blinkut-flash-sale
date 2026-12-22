package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCORSOrigins(t *testing.T) {
	c := NewCORS(" https://www.shivamsfolio.com, https://shivamsfolio.com/ ,https://*.vercel.app,http://localhost:3000")
	cases := map[string]bool{
		"https://www.shivamsfolio.com":                    true,
		"https://shivamsfolio.com":                        true, // trailing slash in the config is ignored
		"https://portfolio-git-feat-x-someone.vercel.app": true,
		"http://localhost:3000":                           true,
		"https://evil.example.com":                        false,
		"https://www.shivamsfolio.com.evil.com":           false,
		"http://www.shivamsfolio.com":                     false, // scheme matters
		"https://a.b.vercel.app/x":                        false, // "*" never matches "/"
		"":                                                false,
	}
	for origin, want := range cases {
		if got := c.Allowed(origin); got != want {
			t.Errorf("Allowed(%q) = %v, want %v", origin, got, want)
		}
	}
	if NewCORS("").Allowed("https://www.shivamsfolio.com") {
		t.Error("an empty list must allow nothing")
	}
}

func TestCORSHeaders(t *testing.T) {
	c := NewCORS("https://www.shivamsfolio.com")
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests) // even errors must be readable by the page
	})
	h := c.Wrap(inner)

	req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", nil)
	req.Header.Set("Origin", "https://www.shivamsfolio.com")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://www.shivamsfolio.com" {
		t.Fatalf("allowed origin not echoed on a 429: %q", got)
	}
	if rec.Header().Get("Access-Control-Expose-Headers") == "" || rec.Header().Get("Access-Control-Allow-Credentials") != "" {
		t.Fatalf("expose headers missing or credentials allowed: %v", rec.Header())
	}

	req.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("disallowed origin got CORS headers: %q", got)
	}

	pre := httptest.NewRequest(http.MethodOptions, "/api/cart/reserve", nil)
	pre.Header.Set("Origin", "https://www.shivamsfolio.com")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	rec = httptest.NewRecorder()
	c.Preflight(rec, pre)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Headers") == "" {
		t.Fatalf("preflight: %d %v", rec.Code, rec.Header())
	}
	pre.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	c.Preflight(rec, pre)
	if rec.Code != http.StatusForbidden || rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("preflight from a disallowed origin: %d %v", rec.Code, rec.Header())
	}
}
