package checkout

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
)

// errTransient means the call may or may not have taken effect (timeout,
// connection error, 5xx). The saga retries it with the same ids.
var errTransient = errors.New("transient failure")

// jsonClient makes service-to-service JSON calls with a service token.
type jsonClient struct {
	base     string
	audience string
	services *auth.Services
	http     *http.Client
}

type remoteError struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	OrderID string `json:"order_id"`
}

// call returns the status code. out is filled for 2xx responses; for 4xx
// responses the decoded error is returned as *APIError.
func (c *jsonClient) call(ctx context.Context, method, path, userID string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(reqctx.HeaderCorrelationID, reqctx.CorrelationID(ctx))
	tok, err := c.services.TokenFor(c.audience)
	if err != nil {
		return 0, err
	}
	req.Header.Set(auth.HeaderServiceToken, tok)
	if userID != "" {
		req.Header.Set(auth.HeaderUserID, userID)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errTransient, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode >= 500:
		return resp.StatusCode, fmt.Errorf("%w: %s returned %d", errTransient, c.audience, resp.StatusCode)
	case resp.StatusCode >= 400:
		var re remoteError
		_ = json.Unmarshal(data, &re)
		return resp.StatusCode, &APIError{Status: resp.StatusCode, Code: re.Error, Message: re.Message, OrderID: re.OrderID}
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, err
		}
	}
	return resp.StatusCode, nil
}

// heldReservation is the inventory hold response.
type heldReservation struct {
	ReservationID string `json:"reservation_id"`
	StoreID       string `json:"store_id"`
	ProductID     string `json:"product_id"`
	UserID        string `json:"user_id"`
	Qty           int    `json:"qty"`
	Status        string `json:"status"`
	OrderID       string `json:"order_id"`
	UnitPrice     int64  `json:"unit_price"`
	Currency      string `json:"currency"`
}

// InventoryClient calls the inventory service.
type InventoryClient struct{ c *jsonClient }

// NewInventoryClient returns a client for base (for example http://inventory:8080).
func NewInventoryClient(base string, services *auth.Services) *InventoryClient {
	return &InventoryClient{c: &jsonClient{base: base, audience: "inventory", services: services,
		http: &http.Client{Timeout: 3 * time.Second}}}
}

// Hold moves a reservation into checkout for orderID. Calling it again with
// the same order id is safe.
func (i *InventoryClient) Hold(ctx context.Context, reservationID, userID, orderID string) (heldReservation, error) {
	var out heldReservation
	_, err := i.c.call(ctx, http.MethodPost, "/internal/reservations/"+url.PathEscape(reservationID)+"/hold", "",
		map[string]string{"user_id": userID, "order_id": orderID}, &out)
	return out, err
}

// Payment is the provider's view of a payment.
type Payment struct {
	PaymentID string `json:"payment_id"`
	OrderID   string `json:"order_id"`
	Status    string `json:"status"` // pending, succeeded, failed, cancelled, refunded
}

// PaymentClient calls the payment provider (our mock).
type PaymentClient struct{ c *jsonClient }

// NewPaymentClient returns a client for base.
func NewPaymentClient(base string, services *auth.Services) *PaymentClient {
	return &PaymentClient{c: &jsonClient{base: base, audience: "payment-mock", services: services,
		http: &http.Client{Timeout: 3 * time.Second}}}
}

// Create asks the provider to charge an order. The provider deduplicates by
// order id, so a retry never creates a second charge.
func (p *PaymentClient) Create(ctx context.Context, o Order) (Payment, error) {
	var out Payment
	_, err := p.c.call(ctx, http.MethodPost, "/v1/payments", "", map[string]any{
		"order_id": o.ID, "amount": o.Amount, "currency": o.Currency, "scenario": o.MockScenario,
	}, &out)
	return out, err
}

// Get reads a payment's current status.
func (p *PaymentClient) Get(ctx context.Context, paymentID string) (Payment, error) {
	var out Payment
	_, err := p.c.call(ctx, http.MethodGet, "/v1/payments/"+url.PathEscape(paymentID), "", nil, &out)
	return out, err
}

// Cancel stops a pending payment so it cannot succeed later.
func (p *PaymentClient) Cancel(ctx context.Context, paymentID string) (Payment, error) {
	var out Payment
	_, err := p.c.call(ctx, http.MethodPost, "/v1/payments/"+url.PathEscape(paymentID)+"/cancel", "", nil, &out)
	return out, err
}

// Refund returns a succeeded payment's money.
func (p *PaymentClient) Refund(ctx context.Context, paymentID string) (Payment, error) {
	var out Payment
	_, err := p.c.call(ctx, http.MethodPost, "/v1/payments/"+url.PathEscape(paymentID)+"/refund", "", nil, &out)
	return out, err
}
