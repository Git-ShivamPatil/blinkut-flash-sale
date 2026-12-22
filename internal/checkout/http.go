package checkout

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/webhook"
)

// Routes registers the checkout HTTP API. Requests arrive through the
// gateway, which signs them with a service token.
func Routes(mux *http.ServeMux, svc *Service, svcAuth *auth.Services) {
	fromGateway := svcAuth.Require("gateway")
	mux.Handle("POST /api/checkout", fromGateway(http.HandlerFunc(svc.handleCheckout)))
	mux.Handle("GET /api/orders/{id}", fromGateway(http.HandlerFunc(svc.handleGetOrder)))
	mux.Handle("GET /api/orders/{id}/timeline", fromGateway(http.HandlerFunc(svc.handleTimeline)))
	mux.Handle("POST /api/payments/webhook", fromGateway(http.HandlerFunc(svc.handleWebhook)))
}

// mockScenarios are the payment outcomes a demo or test may ask the mock
// provider for, when MOCK_CONTROLS is on.
var mockScenarios = map[string]bool{
	"succeed": true, "fail": true, "timeout": true, "duplicate": true, "drop": true, "late": true, "random": true,
}

func (s *Service) handleCheckout(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	if userID == "" {
		httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing user")
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		httpx.Err(w, r, http.StatusBadRequest, "MISSING_IDEMPOTENCY_KEY", "the Idempotency-Key header is required")
		return
	}
	if len(key) > 255 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "Idempotency-Key is longer than 255 characters")
		return
	}
	var req struct {
		ReservationID string `json:"reservation_id"`
	}
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if req.ReservationID == "" || len(req.ReservationID) > 64 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "reservation_id is required")
		return
	}
	scenario := ""
	if s.cfg.MockControls {
		if sc := strings.ToLower(r.Header.Get("X-Mock-Payment")); mockScenarios[sc] {
			scenario = sc
		}
	}

	resp := s.Checkout(r.Context(), userID, key, req.ReservationID, scenario)
	if resp.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	if resp.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(resp.RetryAfter))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.Status)
	_, _ = w.Write(resp.Body)
}

func (s *Service) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	o, err := s.GetOrder(r.Context(), r.PathValue("id"), userID)
	switch {
	case errors.Is(err, ErrNotFound):
		httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "order not found")
	case errors.Is(err, ErrForbidden):
		httpx.Err(w, r, http.StatusForbidden, "FORBIDDEN", "this order belongs to another user")
	case err != nil:
		logx.From(r.Context()).Error("get order failed", "error", err.Error())
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: "try again", RetryAfterSeconds: 1})
	case userID == "":
		httpx.WriteJSON(w, http.StatusOK, PublicOrder{ID: o.ID, Status: o.Status, UpdatedAt: o.UpdatedAt})
	default:
		httpx.WriteJSON(w, http.StatusOK, o)
	}
}

func (s *Service) handleWebhook(w http.ResponseWriter, r *http.Request) {
	// The signature covers the exact bytes, so read the raw body untouched.
	body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10+1))
	if err != nil || len(body) > 64<<10 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "body missing or larger than 64 KiB")
		return
	}
	res := s.HandleWebhook(r.Context(), body, r.Header.Get(webhook.Header))
	if res.Error != "" {
		httpx.Err(w, r, res.Status, res.Error, res.Message)
		return
	}
	httpx.WriteJSON(w, res.Status, res)
}
