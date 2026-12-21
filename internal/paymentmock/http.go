package paymentmock

import (
	"errors"
	"net/http"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

// Routes registers the provider API. Only the checkout service may charge;
// the fault knobs are for the ops tooling and chaos scripts.
func Routes(mux *http.ServeMux, p *Provider, svcAuth *auth.Services, adminToken string) {
	fromCheckout := svcAuth.Require("checkout")
	mux.Handle("POST /v1/payments", fromCheckout(http.HandlerFunc(p.handleCreate)))
	mux.Handle("GET /v1/payments/{id}", fromCheckout(http.HandlerFunc(p.handleGet)))
	mux.Handle("POST /v1/payments/{id}/cancel", fromCheckout(http.HandlerFunc(p.handleCancel)))
	mux.Handle("POST /v1/payments/{id}/refund", fromCheckout(http.HandlerFunc(p.handleRefund)))

	admin := func(h http.HandlerFunc) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if adminToken == "" || r.Header.Get("X-Admin-Token") != adminToken {
				httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "admin token required")
				return
			}
			h(w, r)
		})
	}
	mux.Handle("GET /v1/admin/faults", admin(func(w http.ResponseWriter, r *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, p.Faults(r.Context()))
	}))
	mux.Handle("PUT /v1/admin/faults", admin(p.handleSetFaults))
}

func (p *Provider) handleCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OrderID  string `json:"order_id"`
		Amount   int64  `json:"amount"`
		Currency string `json:"currency"`
		Scenario string `json:"scenario"`
	}
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil || req.OrderID == "" || req.Amount < 0 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "order_id and a non-negative amount are required")
		return
	}
	pay, created, err := p.Create(r.Context(), req.OrderID, req.Amount, req.Currency, req.Scenario)
	if err != nil {
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: err.Error(), RetryAfterSeconds: 1})
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	httpx.WriteJSON(w, status, pay)
}

func (p *Provider) handleGet(w http.ResponseWriter, r *http.Request) {
	p.respond(w, r)(p.Get(r.Context(), r.PathValue("id")))
}

func (p *Provider) handleCancel(w http.ResponseWriter, r *http.Request) {
	p.respond(w, r)(p.Cancel(r.Context(), r.PathValue("id")))
}

func (p *Provider) handleRefund(w http.ResponseWriter, r *http.Request) {
	p.respond(w, r)(p.Refund(r.Context(), r.PathValue("id")))
}

func (p *Provider) respond(w http.ResponseWriter, r *http.Request) func(Payment, error) {
	return func(pay Payment, err error) {
		switch {
		case errors.Is(err, ErrNotFound):
			httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "payment not found")
		case err != nil:
			httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{Error: "UNAVAILABLE", Message: err.Error(), RetryAfterSeconds: 1})
		default:
			httpx.WriteJSON(w, http.StatusOK, pay)
		}
	}
}

func (p *Provider) handleSetFaults(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Faults
		TTLSeconds int `json:"ttl_seconds"`
	}
	req.Faults = p.Faults(r.Context())
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	for _, v := range []float64{req.FailureRate, req.DropRate, req.DuplicateRate, req.RandomFailure} {
		if v < 0 || v > 1 {
			httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "rates must be between 0 and 1")
			return
		}
	}
	if err := p.SetFaults(r.Context(), req.Faults, time.Duration(req.TTLSeconds)*time.Second); err != nil {
		httpx.Err(w, r, http.StatusServiceUnavailable, "UNAVAILABLE", err.Error())
		return
	}
	httpx.WriteJSON(w, http.StatusOK, req.Faults)
}
