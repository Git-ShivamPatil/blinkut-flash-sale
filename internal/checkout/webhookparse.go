package checkout

import (
	"encoding/json"
	"strconv"
	"strings"
)

// Payment outcomes carried by a webhook.
const (
	OutcomeSucceeded = "succeeded"
	OutcomeFailed    = "failed"
	OutcomeRefunded  = "refunded"
	OutcomeUnknown   = "unknown"
)

// webhookEvent is a webhook body reduced to what the saga needs.
type webhookEvent struct {
	EventID       string
	PaymentID     string
	OrderID       string
	ReservationID string
	Outcome       string
	Amount        *int64
	Currency      string
}

// DedupeKey identifies a webhook delivery. The provider's event id when
// there is one; otherwise the payment (or order) plus the outcome, so the
// same news delivered twice is recognised.
func (e webhookEvent) DedupeKey() string {
	if e.EventID != "" {
		return "evt:" + e.EventID
	}
	ref := e.PaymentID
	if ref == "" {
		ref = "order:" + e.OrderID
	}
	if ref == "order:" {
		ref = "reservation:" + e.ReservationID
	}
	return "pay:" + ref + ":" + e.Outcome
}

// parseWebhook accepts our documented body and common provider shapes:
//
//	{"event_id","type":"payment.succeeded","payment_id","order_id","amount","currency"}
//	{"orderId","paymentId","status":"SUCCESS"}
//	{"id":"evt_..","type":"payment_intent.succeeded","data":{"object":{"id","metadata":{"order_id"}}}}
func parseWebhook(body []byte) (webhookEvent, bool) {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil || m == nil {
		return webhookEvent{}, false
	}
	// Stripe style puts the payment under data.object and the event id at
	// the top level.
	obj, nested := m, false
	if data, ok := m["data"].(map[string]any); ok {
		if o, ok := data["object"].(map[string]any); ok {
			obj = o
		} else {
			obj = data
		}
		nested = true
	}
	meta, _ := obj["metadata"].(map[string]any)

	var e webhookEvent
	e.OrderID = firstString([]map[string]any{obj, meta, m}, "order_id", "orderId", "order")
	e.ReservationID = firstString([]map[string]any{obj, meta, m}, "reservation_id", "reservationId")
	e.PaymentID = firstString([]map[string]any{obj, m}, "payment_id", "paymentId", "payment_intent", "charge_id")
	e.EventID = firstString([]map[string]any{m}, "event_id", "eventId", "webhook_id")
	topID, _ := m["id"].(string)
	if nested {
		if e.EventID == "" {
			e.EventID = topID
		}
		if e.PaymentID == "" {
			e.PaymentID, _ = obj["id"].(string)
		}
	} else if topID != "" {
		switch {
		case strings.HasPrefix(topID, "evt") && e.EventID == "":
			e.EventID = topID
		case strings.HasPrefix(topID, "pay") && e.PaymentID == "":
			e.PaymentID = topID
		}
	}

	e.Outcome = outcomeOf(m, obj)
	for _, src := range []map[string]any{m, obj} {
		if e.Amount == nil {
			if v, ok := toInt64(src["amount"]); ok {
				e.Amount = &v
			}
		}
		if e.Currency == "" {
			if c, ok := src["currency"].(string); ok {
				e.Currency = strings.ToUpper(c)
			}
		}
	}
	return e, true
}

// outcomeOf reads the first field that names an outcome.
func outcomeOf(m, obj map[string]any) string {
	fields := []string{"type", "event", "event_type", "eventType", "status", "payment_status", "paymentStatus", "outcome", "result"}
	for _, field := range fields {
		for _, src := range []map[string]any{m, obj} {
			if s, ok := src[field].(string); ok {
				if o := classify(s); o != OutcomeUnknown {
					return o
				}
			}
		}
	}
	if b, ok := m["success"].(bool); ok {
		if b {
			return OutcomeSucceeded
		}
		return OutcomeFailed
	}
	return OutcomeUnknown
}

// classify maps provider words to an outcome. Refund is checked first
// ("charge.refunded"), then failure words, then success words.
func classify(s string) string {
	s = strings.ToLower(s)
	switch {
	case strings.Contains(s, "refund"):
		return OutcomeRefunded
	case strings.Contains(s, "fail"), strings.Contains(s, "declin"), strings.Contains(s, "cancel"),
		strings.Contains(s, "reject"), strings.Contains(s, "error"), strings.Contains(s, "expire"),
		strings.Contains(s, "denied"), strings.Contains(s, "void"):
		return OutcomeFailed
	case strings.Contains(s, "succe"), strings.Contains(s, "paid"), strings.Contains(s, "captur"),
		strings.Contains(s, "complet"), strings.Contains(s, "approv"), strings.Contains(s, "settled"),
		s == "ok":
		return OutcomeSucceeded
	}
	return OutcomeUnknown
}

func firstString(srcs []map[string]any, keys ...string) string {
	for _, src := range srcs {
		if src == nil {
			continue
		}
		for _, k := range keys {
			switch v := src[k].(type) {
			case string:
				if v != "" {
					return v
				}
			case map[string]any: // {"order": {"id": ...}}
				if id, ok := v["id"].(string); ok && id != "" {
					return id
				}
			case float64:
				return strconv.FormatFloat(v, 'f', -1, 64)
			}
		}
	}
	return ""
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), n == float64(int64(n))
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		return i, err == nil
	}
	return 0, false
}
