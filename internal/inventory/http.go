package inventory

import (
	"errors"
	"net/http"
	"strings"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Routes registers the inventory HTTP API. Every route requires a service
// token: public calls arrive through the gateway, which has already checked
// the customer's JWT and passes the user id along.
func Routes(mux *http.ServeMux, svc *Service, svcAuth *auth.Services) {
	fromGateway := svcAuth.Require("gateway")
	fromCheckout := svcAuth.Require("checkout")
	forOps := svcAuth.Require("gateway", "ops-copilot")

	mux.Handle("POST /api/cart/reserve", fromGateway(http.HandlerFunc(svc.handleReserve)))
	mux.Handle("POST /api/cart/release", fromGateway(http.HandlerFunc(svc.handleRelease)))
	mux.Handle("POST /api/cart/reserve-nearest", fromGateway(http.HandlerFunc(svc.handleReserveNearest)))
	mux.Handle("GET /api/reservations/{id}", fromGateway(http.HandlerFunc(svc.handleGet)))

	mux.Handle("POST /internal/reservations/{id}/hold", fromCheckout(http.HandlerFunc(svc.handleHold)))
	mux.Handle("GET /internal/reservations/{id}/trace", fromCheckout(http.HandlerFunc(svc.handleTrace)))
	mux.Handle("POST /internal/seed", fromGateway(http.HandlerFunc(svc.handleSeed)))
	mux.Handle("GET /internal/stock/{storeId}/{productId}/audit", forOps(http.HandlerFunc(svc.handleAudit)))
	mux.Handle("POST /internal/chaos", forOps(http.HandlerFunc(svc.handleChaos)))
	mux.Handle("POST /internal/seed-bulk", fromGateway(http.HandlerFunc(svc.handleBulkSeed)))
	mux.Handle("GET /internal/audit-summary", forOps(http.HandlerFunc(svc.handleSummary)))
}

type reserveRequest struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Qty       *int   `json:"qty"`
}

const maxQty = 1000

func validID(s string) bool { return s != "" && len(s) <= 64 && strings.TrimSpace(s) == s }

func (s *Service) handleReserve(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	if userID == "" {
		httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing user")
		return
	}
	var req reserveRequest
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	switch {
	case !validID(req.StoreID):
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_id is required (at most 64 characters)")
		return
	case !validID(req.ProductID):
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "product_id is required (at most 64 characters)")
		return
	case req.Qty == nil:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "qty is required")
		return
	case *req.Qty < 1 || *req.Qty > maxQty:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "qty must be between 1 and 1000")
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if len(idemKey) > 255 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "Idempotency-Key is longer than 255 characters")
		return
	}

	res, replayed, err := s.Reserve(r.Context(), ReserveInput{
		UserID: userID, StoreID: req.StoreID, ProductID: req.ProductID, Qty: *req.Qty, IdempotencyKey: idemKey,
	})
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	httpx.WriteJSON(w, http.StatusCreated, res)
}

type releaseRequest struct {
	ReservationID string `json:"reservation_id"`
}

func (s *Service) handleRelease(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	if userID == "" {
		httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing user")
		return
	}
	var req releaseRequest
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil || req.ReservationID == "" {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "reservation_id is required")
		return
	}
	res, err := s.ReleaseByUser(r.Context(), req.ReservationID, userID)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

func (s *Service) handleGet(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	if userID == "" {
		httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing user")
		return
	}
	res, err := s.Get(r.Context(), r.PathValue("id"), userID)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, res)
}

type holdRequest struct {
	UserID  string `json:"user_id"`
	OrderID string `json:"order_id"`
}

func (s *Service) handleHold(w http.ResponseWriter, r *http.Request) {
	var req holdRequest
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil || req.UserID == "" || !validUUID(req.OrderID) {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "user_id and order_id (uuid) are required")
		return
	}
	held, err := s.HoldForCheckout(r.Context(), r.PathValue("id"), req.UserID, req.OrderID)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, held)
}

type seedRequest struct {
	StoreID   string         `json:"store_id"`
	ProductID string         `json:"product_id"`
	Stock     *int64         `json:"stock"`
	Product   *ProductInfo   `json:"product,omitempty"`
	Location  *StoreLocation `json:"store_location,omitempty"`
}

func (s *Service) handleSeed(w http.ResponseWriter, r *http.Request) {
	var req seedRequest
	if err := httpx.DecodeJSON(r, &req, 8<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if !validID(req.StoreID) || !validID(req.ProductID) || req.Stock == nil || *req.Stock < 0 || *req.Stock > 10_000_000 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_id, product_id and stock (0 to 10,000,000) are required")
		return
	}
	if !req.Location.valid() {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "store_location needs lat in [-90, 90] and lng in [-180, 180]")
		return
	}
	var info ProductInfo
	if req.Product != nil {
		info = *req.Product
	}
	snap, err := s.Seed(r.Context(), req.StoreID, req.ProductID, *req.Stock, info, req.Location)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"store_id": req.StoreID, "product_id": req.ProductID, "stock": snap,
	})
}

func (s *Service) handleAudit(w http.ResponseWriter, r *http.Request) {
	a, err := s.store.AuditStock(r.Context(), r.PathValue("storeId"), r.PathValue("productId"))
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, a)
}

func (s *Service) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var insufficient *InsufficientError
	var conflict *ConflictError
	switch {
	case errors.Is(err, ErrNotFound):
		httpx.Err(w, r, http.StatusNotFound, "NOT_FOUND", "not found")
	case errors.Is(err, ErrForbidden):
		httpx.Err(w, r, http.StatusForbidden, "FORBIDDEN", "this reservation belongs to another user")
	case errors.Is(err, ErrSoldOut):
		httpx.Err(w, r, http.StatusConflict, "SOLD_OUT", "no stock left for this product at this store")
	case errors.As(err, &insufficient):
		httpx.Err(w, r, http.StatusConflict, "INSUFFICIENT_STOCK", insufficient.Error())
	case errors.As(err, &conflict):
		httpx.WriteError(w, r, http.StatusConflict, httpx.Error{Error: conflict.Code, Message: conflict.Message, OrderID: conflict.OrderID})
	case errors.Is(err, ErrOverloaded):
		httpx.WriteError(w, r, http.StatusTooManyRequests, httpx.Error{
			Error: "OVERLOADED", Message: "inventory is busy, retry shortly", RetryAfterSeconds: 1,
		})
	default:
		if r.Context().Err() != nil {
			return // client went away
		}
		logx.From(r.Context()).Error("inventory request failed", "error", err.Error())
		httpx.WriteError(w, r, http.StatusServiceUnavailable, httpx.Error{
			Error: "UNAVAILABLE", Message: "inventory is temporarily unavailable", RetryAfterSeconds: 1,
		})
	}
}
