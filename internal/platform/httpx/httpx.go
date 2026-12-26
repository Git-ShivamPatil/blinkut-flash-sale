// Package httpx holds the HTTP plumbing every service shares: JSON
// responses, the error shape from the API contract, request decoding, and
// middleware for correlation ids, access logs, RED metrics and panics.
package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Error is the single error shape of the public API.
type Error struct {
	Error             string `json:"error"`
	Message           string `json:"message"`
	CorrelationID     string `json:"correlation_id,omitempty"`
	RetryAfterSeconds int    `json:"retry_after_seconds,omitempty"`
	QueuePosition     int64  `json:"queue_position,omitempty"`
	QueueTicket       string `json:"queue_ticket,omitempty"`
	OrderID           string `json:"order_id,omitempty"`
}

// WriteJSON writes v as JSON with the given status code.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes the contract's error shape. A positive RetryAfterSeconds
// also sets the Retry-After header.
func WriteError(w http.ResponseWriter, r *http.Request, status int, e Error) {
	if e.CorrelationID == "" {
		e.CorrelationID = reqctx.CorrelationID(r.Context())
	}
	if e.RetryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.RetryAfterSeconds))
	}
	WriteJSON(w, status, e)
}

// Err is a short form of WriteError for errors without extra fields.
func Err(w http.ResponseWriter, r *http.Request, status int, code, msg string) {
	WriteError(w, r, status, Error{Error: code, Message: msg})
}

// ErrBodyTooLarge is returned by DecodeJSON when the body exceeds the limit.
var ErrBodyTooLarge = errors.New("request body too large")

// DecodeJSON reads at most maxBytes of JSON into v. Unknown fields are
// ignored on purpose: clients may send extra fields and still be served.
func DecodeJSON(r *http.Request, v any, maxBytes int64) error {
	body := http.MaxBytesReader(nil, r.Body, maxBytes)
	dec := json.NewDecoder(body)
	if err := dec.Decode(v); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return ErrBodyTooLarge
		}
		if errors.Is(err, io.EOF) {
			return errors.New("request body is empty")
		}
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}

// CorrelationID reads X-Correlation-Id (or creates one), stores it in the
// request context and echoes it on the response.
func CorrelationID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(reqctx.HeaderCorrelationID)
		if id == "" || len(id) > 128 {
			id = reqctx.NewID()
		}
		w.Header().Set(reqctx.HeaderCorrelationID, id)
		next.ServeHTTP(w, r.WithContext(reqctx.WithCorrelationID(r.Context(), id)))
	})
}

// statusRecorder remembers the status code a handler wrote.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += n
	return n, err
}

// Flush lets streaming handlers work through the recorder.
func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap lets http.ResponseController reach the real writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

// AccessLogSample is the share of ordinary requests that get an access log
// line. Server errors, unexpected client errors and slow requests (over
// 500 ms) are always logged; metrics always count every request. At flash-sale
// rates, logging every 200/409/429 would cost more CPU than serving them.
var AccessLogSample = 1.0

func shouldLog(status int, elapsed time.Duration) bool {
	switch {
	case status >= 500, elapsed > 500*time.Millisecond:
		return true
	case status >= 400 && status != http.StatusConflict && status != http.StatusTooManyRequests && status != http.StatusNotFound:
		return true
	case AccessLogSample >= 1:
		return true
	}
	return rand.Float64() < AccessLogSample
}

// Observe records RED metrics (rate, errors, duration) per route and writes
// an access log line (sampled, see AccessLogSample). The route label is the
// mux pattern, not the raw path, so ids in URLs do not explode metric
// cardinality.
func Observe(service string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			if p := recover(); p != nil {
				logx.From(r.Context()).Error("panic in handler", "panic", fmt.Sprint(p), "path", r.URL.Path)
				if rec.status == 0 {
					Err(rec, r, http.StatusInternalServerError, "INTERNAL", "internal error")
				}
			}
			if rec.status == 0 {
				rec.status = http.StatusOK
			}
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			elapsed := time.Since(start)
			code := strconv.Itoa(rec.status)
			requestsTotal.WithLabelValues(service, route, r.Method, code).Inc()
			requestDuration.WithLabelValues(service, route, r.Method).Observe(elapsed.Seconds())

			if !shouldLog(rec.status, elapsed) {
				return
			}
			lvl := logx.From(r.Context()).Info
			if rec.status >= 500 {
				lvl = logx.From(r.Context()).Error
			}
			lvl("http request",
				"method", r.Method,
				"route", route,
				"path", r.URL.Path,
				"status", rec.status,
				"duration_ms", float64(elapsed.Microseconds())/1000,
				"bytes", rec.bytes,
			)
		}()
		next.ServeHTTP(rec, r)
	})
}

// Chain applies middleware so that the first one listed runs first.
func Chain(h http.Handler, mw ...func(http.Handler) http.Handler) http.Handler {
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return h
}

// JSONFallback answers requests that no route of mux matches with the
// contract's JSON error, instead of the mux's plain-text "404 page not
// found" or "Method Not Allowed". A client of the API always gets the same
// error shape, even for a typo in the path.
//
// The mux still decides between 404 and 405 (it knows which methods a path
// allows); this only changes how the answer is written. A path whose only
// method is OPTIONS (the CORS preflight catch-all) counts as not found.
func JSONFallback(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		probe := &probeWriter{header: http.Header{}}
		mux.ServeHTTP(probe, r)
		allow := probe.header.Get("Allow")
		if probe.status == http.StatusMethodNotAllowed && allow != "" && allow != http.MethodOptions {
			w.Header().Set("Allow", allow)
			Err(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED",
				r.Method+" is not supported on this path; allowed: "+allow)
			return
		}
		Err(w, r, http.StatusNotFound, "NOT_FOUND", "no such endpoint; the API reference is at /docs")
	})
}

// probeWriter records what the mux would answer, and drops the body.
type probeWriter struct {
	header http.Header
	status int
}

func (p *probeWriter) Header() http.Header         { return p.header }
func (p *probeWriter) Write(b []byte) (int, error) { return len(b), nil }
func (p *probeWriter) WriteHeader(code int) {
	if p.status == 0 {
		p.status = code
	}
}
