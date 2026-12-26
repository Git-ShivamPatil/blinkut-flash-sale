// Package app runs a service process: HTTP server, background workers,
// health and metrics endpoints, and graceful shutdown on SIGINT/SIGTERM.
package app

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

// Context returns a context cancelled on SIGINT or SIGTERM.
func Context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Workers runs background loops and waits for all of them on shutdown.
type Workers struct{ wg sync.WaitGroup }

// Go starts fn in a goroutine tracked by w.
func (w *Workers) Go(fn func()) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		fn()
	}()
}

// Wait blocks until every worker returned.
func (w *Workers) Wait() { w.wg.Wait() }

// Serve runs an HTTP server for mux until ctx is cancelled. It adds
// /healthz and /metrics, answers unknown routes with the JSON error shape,
// and wraps everything with correlation ids, access logs and RED metrics.
func Serve(ctx context.Context, service, addr string, mux *http.ServeMux, ready func(context.Context) error) error {
	httpx.AccessLogSample = config.Float("ACCESS_LOG_SAMPLE", 1)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": service})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			cctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := ready(cctx); err != nil {
				httpx.Err(w, r, http.StatusServiceUnavailable, "NOT_READY", err.Error())
				return
			}
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.Handle("GET /metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:              addr,
		Handler:           httpx.Chain(httpx.JSONFallback(mux), httpx.CorrelationID, func(h http.Handler) http.Handler { return httpx.Observe(service, h) }),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	errc := make(chan error, 1)
	go func() {
		logx.L().Info("http server listening", "addr", addr)
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
