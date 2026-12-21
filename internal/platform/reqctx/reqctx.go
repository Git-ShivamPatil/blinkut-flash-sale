// Package reqctx carries request-scoped values (correlation id, user id)
// through a context.Context, so logs, outgoing HTTP calls and published
// events can all be tied back to the request that caused them.
package reqctx

import (
	"context"

	"github.com/google/uuid"
)

type key int

const (
	correlationKey key = iota
	userKey
)

// HeaderCorrelationID is the HTTP header and Kafka header name used across services.
const HeaderCorrelationID = "X-Correlation-Id"

// WithCorrelationID returns a context that carries id.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationKey, id)
}

// CorrelationID returns the correlation id in ctx, or "" when there is none.
func CorrelationID(ctx context.Context) string {
	v, _ := ctx.Value(correlationKey).(string)
	return v
}

// EnsureCorrelationID returns ctx with a correlation id, creating one if needed.
func EnsureCorrelationID(ctx context.Context) (context.Context, string) {
	if id := CorrelationID(ctx); id != "" {
		return ctx, id
	}
	id := NewID()
	return WithCorrelationID(ctx, id), id
}

// WithUserID returns a context that carries the authenticated user id.
func WithUserID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, userKey, id)
}

// UserID returns the authenticated user id in ctx, or "".
func UserID(ctx context.Context) string {
	v, _ := ctx.Value(userKey).(string)
	return v
}

// NewID returns a new time-ordered UUID (v7) as a string.
// Time ordering keeps primary-key indexes compact under heavy inserts.
func NewID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}
