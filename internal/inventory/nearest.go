package inventory

import (
	"context"
	"errors"
	"math"
	"net/http"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// Candidate is a store that had the product in stock when we looked.
type Candidate struct {
	StoreID    string  `json:"store_id"`
	DistanceKm float64 `json:"distance_km"`
	Available  int64   `json:"available"`
}

// nearestWithStock lists up to limit stores with at least qty units of the
// product, closest first (great-circle distance).
func (s *Store) nearestWithStock(ctx context.Context, productID string, qty int, lat, lng float64, limit int) ([]Candidate, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT st.store_id, st.available,
		       6371 * 2 * asin(sqrt(
		           power(sin(radians(s.lat - $2) / 2), 2) +
		           cos(radians($2)) * cos(radians(s.lat)) * power(sin(radians(s.lng - $3) / 2), 2))) AS km
		  FROM stock st
		  JOIN stores s ON s.store_id = st.store_id
		 WHERE st.product_id = $1 AND st.available >= $4 AND s.lat IS NOT NULL AND s.lng IS NOT NULL
		 ORDER BY km
		 LIMIT $5`, productID, lat, lng, qty, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Candidate
	for rows.Next() {
		var c Candidate
		if err := rows.Scan(&c.StoreID, &c.Available, &c.DistanceKm); err != nil {
			return nil, err
		}
		c.DistanceKm = math.Round(c.DistanceKm*100) / 100
		out = append(out, c)
	}
	return out, rows.Err()
}

// NearestResult is a reservation at the closest store that could fill it.
type NearestResult struct {
	Reservation
	DistanceKm  float64     `json:"distance_km"`
	StoresTried []Candidate `json:"stores_tried"`
	Replayed    bool        `json:"-"`
}

// ReserveNearest reserves at the closest store with stock. Stock can sell
// out between the lookup and the reserve, so it walks the candidates in
// distance order; each attempt is the same atomic conditional update.
//
// The Idempotency-Key goes to every attempt. Only a successful reserve
// stores it, so the walk can try store after store, and a retry of the
// whole call (say, after the shopper's connection dropped) finds the key on
// its first attempt and returns the first reservation instead of holding
// stock at a second store.
func (s *Service) ReserveNearest(ctx context.Context, userID, productID string, qty int, lat, lng float64, idemKey string) (NearestResult, error) {
	cands, err := s.store.nearestWithStock(ctx, productID, qty, lat, lng, 10)
	if err != nil {
		return NearestResult{}, err
	}
	if idemKey != "" {
		// A replay must work even when the store it reserved at has since
		// sold out and dropped off the candidate list.
		if res, err := s.store.byIdempotencyKey(ctx, userID, idemKey); err == nil {
			out := NearestResult{Reservation: res, StoresTried: cands, Replayed: true}
			for _, c := range cands {
				if c.StoreID == res.StoreID {
					out.DistanceKm = c.DistanceKm
				}
			}
			return out, nil
		} else if !errors.Is(err, ErrNotFound) {
			return NearestResult{}, err
		}
	}
	var tried []Candidate
	for _, c := range cands {
		tried = append(tried, c)
		res, replayed, err := s.Reserve(ctx, ReserveInput{UserID: userID, StoreID: c.StoreID, ProductID: productID, Qty: qty, IdempotencyKey: idemKey})
		var ins *InsufficientError
		switch {
		case err == nil:
			return NearestResult{Reservation: res, DistanceKm: c.DistanceKm, StoresTried: tried, Replayed: replayed}, nil
		case errors.Is(err, ErrSoldOut), errors.As(err, &ins):
			continue // sold out since the lookup: try the next closest
		default:
			return NearestResult{StoresTried: tried}, err
		}
	}
	return NearestResult{StoresTried: tried}, ErrSoldOut
}

func (s *Service) handleReserveNearest(w http.ResponseWriter, r *http.Request) {
	userID := reqctx.UserID(r.Context())
	if userID == "" {
		httpx.Err(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "missing user")
		return
	}
	var req struct {
		ProductID string   `json:"product_id"`
		Qty       *int     `json:"qty"`
		Lat       *float64 `json:"lat"`
		Lng       *float64 `json:"lng"`
	}
	if err := httpx.DecodeJSON(r, &req, 4<<10); err != nil {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	switch {
	case !validID(req.ProductID):
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "product_id is required")
		return
	case req.Qty == nil || *req.Qty < 1 || *req.Qty > maxQty:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "qty must be between 1 and 1000")
		return
	case req.Lat == nil || req.Lng == nil || *req.Lat < -90 || *req.Lat > 90 || *req.Lng < -180 || *req.Lng > 180:
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "lat and lng are required")
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if len(idemKey) > 255 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "Idempotency-Key is longer than 255 characters")
		return
	}
	res, err := s.ReserveNearest(r.Context(), userID, req.ProductID, *req.Qty, *req.Lat, *req.Lng, idemKey)
	if err != nil {
		if errors.Is(err, ErrSoldOut) {
			httpx.Err(w, r, http.StatusConflict, "SOLD_OUT", "no store with coordinates has this product in stock")
			return
		}
		s.writeError(w, r, err)
		return
	}
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	httpx.WriteJSON(w, http.StatusCreated, res)
}
