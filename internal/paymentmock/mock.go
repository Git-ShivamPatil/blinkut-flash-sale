// Package paymentmock is a fake payment provider with realistic bad
// behaviour: outcomes arrive late, as signed webhooks, sometimes twice,
// sometimes not on the first try, and sometimes as failures. State lives in
// Redis so a restart loses nothing and replicas share the work.
package paymentmock

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/reqctx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/webhook"
)

// Payment statuses.
const (
	StatusPending   = "pending"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
	StatusRefunded  = "refunded"
)

// Faults are the provider's misbehaviour knobs. They can be changed at run
// time (chaos tests) and are stored in Redis.
type Faults struct {
	FailureRate   float64 `json:"failure_rate"`   // share of payments declined
	DropRate      float64 `json:"drop_rate"`      // share of first webhook deliveries lost
	DuplicateRate float64 `json:"duplicate_rate"` // share of webhooks delivered twice
	MinDelayMs    int     `json:"min_delay_ms"`   // outcome arrives after a random delay in [min, max]
	MaxDelayMs    int     `json:"max_delay_ms"`
	RandomFailure float64 `json:"random_failure"` // decline share for the "random" scenario
}

// Payment is stored as a Redis hash.
type Payment struct {
	PaymentID     string `json:"payment_id"`
	OrderID       string `json:"order_id"`
	Amount        int64  `json:"amount"`
	Currency      string `json:"currency"`
	Status        string `json:"status"`
	Scenario      string `json:"scenario,omitempty"`
	CorrelationID string `json:"-"`
	CreatedAt     int64  `json:"created_at"`
}

var (
	webhooksSent = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mock_webhook_deliveries_total",
		Help: "Webhook delivery attempts by event type and result (ok, dropped, duplicate, retry, gave_up).",
	}, []string{"type", "result"})
	outcomes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mock_payments_total",
		Help: "Payments by final status.",
	}, []string{"status"})
)

// Provider is the mock payment provider.
type Provider struct {
	rdb        *redis.Client
	secret     string
	webhookURL string
	defaults   Faults
	lateAfter  time.Duration
	http       *http.Client
}

// NewProvider returns a provider that signs webhooks with secret and sends
// them to webhookURL.
func NewProvider(rdb *redis.Client, secret, webhookURL string, defaults Faults, lateAfter time.Duration) *Provider {
	return &Provider{rdb: rdb, secret: secret, webhookURL: webhookURL, defaults: defaults, lateAfter: lateAfter,
		http: &http.Client{Timeout: 5 * time.Second}}
}

const (
	keyFaults = "pay:faults"
	keyJobs   = "pay:jobs" // sorted set: member = job, score = due time (ms)
)

func payKey(id string) string   { return "pay:p:" + id }
func orderKey(id string) string { return "pay:o:" + id }
func eventKey(id string) string { return "pay:e:" + id }
func nowMs() int64              { return time.Now().UnixMilli() }
func jitter(min, max int) int64 { return int64(min + rand.IntN(max-min+1)) }
func chance(p float64) bool     { return p > 0 && rand.Float64() < p }
func newPaymentID() string      { return "pay_" + strings.ReplaceAll(reqctx.NewID(), "-", "") }
func newEventID() string        { return "evt_" + strings.ReplaceAll(reqctx.NewID(), "-", "") }

// Faults returns the current fault settings.
func (p *Provider) Faults(ctx context.Context) Faults {
	f := p.defaults
	if raw, err := p.rdb.Get(ctx, keyFaults).Bytes(); err == nil {
		_ = json.Unmarshal(raw, &f)
	}
	if f.MaxDelayMs < f.MinDelayMs {
		f.MaxDelayMs = f.MinDelayMs
	}
	return f
}

// SetFaults changes the fault settings for ttl (0 = until changed again).
func (p *Provider) SetFaults(ctx context.Context, f Faults, ttl time.Duration) error {
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return p.rdb.Set(ctx, keyFaults, raw, ttl).Err()
}

// ErrNotFound means no such payment.
var ErrNotFound = errors.New("payment not found")

// Create starts a payment for an order. A second call for the same order
// returns the first payment: the provider never charges an order twice.
func (p *Provider) Create(ctx context.Context, orderID string, amount int64, currency, scenario string) (Payment, bool, error) {
	id := newPaymentID()
	ok, err := p.rdb.SetNX(ctx, orderKey(orderID), id, 7*24*time.Hour).Result()
	if err != nil {
		return Payment{}, false, err
	}
	if !ok {
		existing, err := p.rdb.Get(ctx, orderKey(orderID)).Result()
		if err != nil {
			return Payment{}, false, err
		}
		pay, err := p.Get(ctx, existing)
		return pay, false, err
	}
	pay := Payment{
		PaymentID: id, OrderID: orderID, Amount: amount, Currency: currency, Status: StatusPending,
		Scenario: scenario, CorrelationID: reqctx.CorrelationID(ctx), CreatedAt: time.Now().Unix(),
	}
	if err := p.save(ctx, pay); err != nil {
		return Payment{}, false, err
	}
	f := p.Faults(ctx)
	due := nowMs() + jitter(f.MinDelayMs, f.MaxDelayMs)
	switch scenario {
	case "timeout":
		return pay, true, nil // never decides: the merchant's timeout must handle it
	case "late":
		due = nowMs() + p.lateAfter.Milliseconds()
	}
	if err := p.rdb.ZAdd(ctx, keyJobs, redis.Z{Score: float64(due), Member: "decide:" + id}).Err(); err != nil {
		return Payment{}, false, err
	}
	return pay, true, nil
}

func (p *Provider) save(ctx context.Context, pay Payment) error {
	return p.rdb.HSet(ctx, payKey(pay.PaymentID), map[string]any{
		"payment_id": pay.PaymentID, "order_id": pay.OrderID, "amount": pay.Amount, "currency": pay.Currency,
		"status": pay.Status, "scenario": pay.Scenario, "correlation_id": pay.CorrelationID, "created_at": pay.CreatedAt,
	}).Err()
}

// Get returns a payment.
func (p *Provider) Get(ctx context.Context, id string) (Payment, error) {
	m, err := p.rdb.HGetAll(ctx, payKey(id)).Result()
	if err != nil {
		return Payment{}, err
	}
	if len(m) == 0 {
		return Payment{}, ErrNotFound
	}
	amount, _ := strconv.ParseInt(m["amount"], 10, 64)
	created, _ := strconv.ParseInt(m["created_at"], 10, 64)
	return Payment{PaymentID: m["payment_id"], OrderID: m["order_id"], Amount: amount, Currency: m["currency"],
		Status: m["status"], Scenario: m["scenario"], CorrelationID: m["correlation_id"], CreatedAt: created}, nil
}

// setStatusIf changes the status only when it is currently from (atomic).
var setStatusIf = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'status') == ARGV[1] then
  redis.call('HSET', KEYS[1], 'status', ARGV[2])
  return 1
end
return 0`)

func (p *Provider) transition(ctx context.Context, id, from, to string) (bool, error) {
	n, err := setStatusIf.Run(ctx, p.rdb, []string{payKey(id)}, from, to).Int()
	return n == 1, err
}

// Cancel stops a pending payment. A "late" payment is already being
// processed and cannot be cancelled: it will succeed after the merchant gave
// up, which exercises the merchant's refund path.
func (p *Provider) Cancel(ctx context.Context, id string) (Payment, error) {
	pay, err := p.Get(ctx, id)
	if err != nil {
		return Payment{}, err
	}
	if pay.Status == StatusPending && pay.Scenario != "late" {
		if ok, err := p.transition(ctx, id, StatusPending, StatusCancelled); err != nil {
			return Payment{}, err
		} else if ok {
			p.rdb.ZRem(ctx, keyJobs, "decide:"+id)
			outcomes.WithLabelValues(StatusCancelled).Inc()
		}
	}
	return p.Get(ctx, id)
}

// Refund returns a succeeded payment's money and sends payment.refunded.
func (p *Provider) Refund(ctx context.Context, id string) (Payment, error) {
	pay, err := p.Get(ctx, id)
	if err != nil {
		return Payment{}, err
	}
	if pay.Status == StatusSucceeded {
		if ok, err := p.transition(ctx, id, StatusSucceeded, StatusRefunded); err != nil {
			return Payment{}, err
		} else if ok {
			outcomes.WithLabelValues(StatusRefunded).Inc()
			pay.Status = StatusRefunded
			if err := p.queueEvent(ctx, pay, "payment.refunded", Faults{}); err != nil {
				return Payment{}, err
			}
		}
	}
	return p.Get(ctx, id)
}

// Run processes due jobs (decisions and webhook deliveries) until ctx ends.
func (p *Provider) Run(ctx context.Context) {
	log := logx.L().With("component", "payment-worker")
	// At most 256 jobs (decisions or deliveries) run at once.
	sem := make(chan struct{}, 256)
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		jobs, err := p.rdb.ZRangeByScore(ctx, keyJobs, &redis.ZRangeBy{
			Min: "-inf", Max: strconv.FormatInt(nowMs(), 10), Count: 200,
		}).Result()
		if err != nil {
			if ctx.Err() == nil {
				log.Error("job scan failed", "error", err.Error())
			}
			continue
		}
		for _, job := range jobs {
			// ZREM returns 1 for exactly one worker: that worker owns the job.
			if n, err := p.rdb.ZRem(ctx, keyJobs, job).Result(); err != nil || n == 0 {
				continue
			}
			sem <- struct{}{}
			go func(job string) {
				defer func() { <-sem }()
				p.runJob(ctx, job)
			}(job)
		}
	}
}

func (p *Provider) runJob(ctx context.Context, job string) {
	kind, rest, _ := strings.Cut(job, ":")
	switch kind {
	case "decide":
		p.decide(ctx, rest)
	case "deliver":
		eventID, attemptStr, _ := strings.Cut(rest, ":")
		attempt, _ := strconv.Atoi(attemptStr)
		p.deliver(ctx, eventID, attempt)
	}
}

// decide settles a pending payment and queues its webhook.
func (p *Provider) decide(ctx context.Context, id string) {
	pay, err := p.Get(ctx, id)
	if err != nil || pay.Status != StatusPending {
		return
	}
	f := p.Faults(ctx)
	fail := false
	switch pay.Scenario {
	case "fail":
		fail = true
	case "succeed", "late", "duplicate", "drop":
		fail = false
	case "random":
		fail = chance(f.RandomFailure)
	default:
		fail = chance(f.FailureRate)
	}
	status, eventType := StatusSucceeded, "payment.succeeded"
	if fail {
		status, eventType = StatusFailed, "payment.failed"
	}
	if ok, err := p.transition(ctx, id, StatusPending, status); err != nil || !ok {
		return
	}
	outcomes.WithLabelValues(status).Inc()
	pay.Status = status
	faults := f
	switch pay.Scenario {
	case "duplicate":
		faults.DuplicateRate = 1
	case "drop":
		faults.DropRate = 1
	}
	if err := p.queueEvent(ctx, pay, eventType, faults); err != nil {
		logx.L().Error("queue webhook failed", "payment_id", id, "error", err.Error())
	}
}

// storedEvent is a webhook body kept in Redis so every retry and duplicate
// sends identical bytes with the same event id.
type storedEvent struct {
	Body          json.RawMessage `json:"body"`
	Type          string          `json:"type"`
	CorrelationID string          `json:"correlation_id"`
}

func (p *Provider) queueEvent(ctx context.Context, pay Payment, eventType string, f Faults) error {
	evtID := newEventID()
	body, err := json.Marshal(map[string]any{
		"event_id": evtID, "type": eventType, "payment_id": pay.PaymentID, "order_id": pay.OrderID,
		"amount": pay.Amount, "currency": pay.Currency, "created": time.Now().Unix(),
	})
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(storedEvent{Body: body, Type: eventType, CorrelationID: pay.CorrelationID})
	if err := p.rdb.Set(ctx, eventKey(evtID), raw, 7*24*time.Hour).Err(); err != nil {
		return err
	}
	now := nowMs()
	first := now
	if chance(f.DropRate) {
		// The first delivery is lost in transit; the retry after 1 s gets through.
		webhooksSent.WithLabelValues(eventType, "dropped").Inc()
		first = now + 1000
	}
	jobs := []redis.Z{{Score: float64(first), Member: "deliver:" + evtID + ":1"}}
	if chance(f.DuplicateRate) {
		// The same event is delivered a second time shortly after.
		jobs = append(jobs, redis.Z{Score: float64(first + 150), Member: "deliver:" + evtID + ":dup"})
	}
	return p.rdb.ZAdd(ctx, keyJobs, jobs...).Err()
}

const maxAttempts = 8

// deliver sends one webhook attempt and schedules a retry on failure
// (1 s, 2 s, 4 s, ... up to 8 attempts), like a real provider.
func (p *Provider) deliver(ctx context.Context, eventID string, attempt int) {
	raw, err := p.rdb.Get(ctx, eventKey(eventID)).Bytes()
	if err != nil {
		return
	}
	var ev storedEvent
	if json.Unmarshal(raw, &ev) != nil {
		return
	}
	isDup := attempt == 0 // "dup" parses as 0
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.webhookURL, bytes.NewReader(ev.Body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhook.Header, webhook.Sign(p.secret, time.Now(), ev.Body))
	if ev.CorrelationID != "" {
		req.Header.Set(reqctx.HeaderCorrelationID, ev.CorrelationID)
	}
	resp, err := p.http.Do(req)
	code := 0
	if err == nil {
		code = resp.StatusCode
		resp.Body.Close()
	}
	log := logx.L().With("event_id", eventID, "type", ev.Type, "attempt", attempt, "status", code, "correlation_id", ev.CorrelationID)
	switch {
	case code >= 200 && code < 300:
		result := "ok"
		if isDup {
			result = "duplicate"
		}
		webhooksSent.WithLabelValues(ev.Type, result).Inc()
		log.Info("webhook delivered")
		return
	case isDup:
		return // the duplicate is best effort
	case code >= 400 && code < 500 && code != http.StatusTooManyRequests && code != http.StatusRequestTimeout:
		webhooksSent.WithLabelValues(ev.Type, "gave_up").Inc()
		log.Warn("webhook rejected by merchant; not retrying")
		return
	case attempt >= maxAttempts:
		webhooksSent.WithLabelValues(ev.Type, "gave_up").Inc()
		log.Error("webhook delivery gave up after retries")
		return
	}
	webhooksSent.WithLabelValues(ev.Type, "retry").Inc()
	backoff := time.Duration(1<<uint(attempt-1)) * time.Second
	log.Warn("webhook delivery failed; retrying", "in", backoff.String(), "error", fmt.Sprint(err))
	p.rdb.ZAdd(ctx, keyJobs, redis.Z{
		Score:  float64(time.Now().Add(backoff).UnixMilli()),
		Member: "deliver:" + eventID + ":" + strconv.Itoa(attempt+1),
	})
}
