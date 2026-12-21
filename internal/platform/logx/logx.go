// Package logx writes structured JSON logs, one object per line, to stdout.
// Every line carries the service name, and lines written with From(ctx)
// also carry the request's correlation id, so a single request can be
// followed across every service in Loki.
package logx

import (
	"context"
	"log/slog"
	"os"
	"strings"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

var base = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

// Init sets the process-wide logger for a service.
func Init(service, level string) *slog.Logger {
	lvl := slog.LevelInfo
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			// Loki and most log tools expect lower-case level names.
			if a.Key == slog.LevelKey {
				a.Value = slog.StringValue(strings.ToLower(a.Value.String()))
			}
			return a
		},
	})
	base = slog.New(h).With("service", service)
	slog.SetDefault(base)
	return base
}

// L returns the process logger.
func L() *slog.Logger { return base }

// From returns the process logger with the context's correlation id and user id.
func From(ctx context.Context) *slog.Logger {
	l := base
	if id := reqctx.CorrelationID(ctx); id != "" {
		l = l.With("correlation_id", id)
	}
	if uid := reqctx.UserID(ctx); uid != "" {
		l = l.With("user_id", uid)
	}
	return l
}
