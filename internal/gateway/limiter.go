package gateway

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"
)

// ConcurrencyLimiter caps in-flight requests to one upstream and adapts the
// cap to the upstream's latency (additive increase, multiplicative
// decrease). When the upstream slows down, fewer requests are let through
// and the rest are shed at the gateway with 429 and Retry-After, instead of
// queueing inside the upstream until everything times out.
type ConcurrencyLimiter struct {
	name     string
	target   time.Duration // p95 latency we are willing to accept
	min, max float64

	mu       sync.Mutex
	limit    float64
	inflight int
	samples  []time.Duration
	failures int
	peak     int
}

// NewConcurrencyLimiter starts at initial and adapts between min and max.
func NewConcurrencyLimiter(name string, initial, min, max int, target time.Duration) *ConcurrencyLimiter {
	l := &ConcurrencyLimiter{name: name, target: target, min: float64(min), max: float64(max), limit: float64(initial)}
	limiterLimit.WithLabelValues(name).Set(l.limit)
	return l
}

// Acquire reserves a slot. ok is false when the upstream is at its limit.
// The returned done must be called with the request's latency and whether
// the upstream failed (5xx or timeout).
func (l *ConcurrencyLimiter) Acquire() (done func(latency time.Duration, failed bool), ok bool) {
	l.mu.Lock()
	if float64(l.inflight) >= l.limit {
		l.mu.Unlock()
		return nil, false
	}
	l.inflight++
	l.peak = max(l.peak, l.inflight)
	limiterInflight.WithLabelValues(l.name).Set(float64(l.inflight))
	l.mu.Unlock()

	var once sync.Once
	return func(latency time.Duration, failed bool) {
		once.Do(func() {
			l.mu.Lock()
			l.inflight--
			if len(l.samples) < 10_000 {
				l.samples = append(l.samples, latency)
			}
			if failed {
				l.failures++
			}
			limiterInflight.WithLabelValues(l.name).Set(float64(l.inflight))
			l.mu.Unlock()
		})
	}, true
}

// Run adjusts the limit once per second until ctx ends.
func (l *ConcurrencyLimiter) Run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.adjust()
		}
	}
}

func (l *ConcurrencyLimiter) adjust() {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.samples)
	if n > 0 {
		slices.Sort(l.samples)
		p95 := l.samples[int(math.Ceil(float64(n)*0.95))-1]
		failRate := float64(l.failures) / float64(n)
		switch {
		case p95 > l.target || failRate > 0.05:
			l.limit = math.Max(l.min, l.limit*0.8)
		case float64(l.peak) >= l.limit*0.8:
			// We used most of the limit and latency is fine: allow more.
			l.limit = math.Min(l.max, l.limit+10)
		}
	}
	l.samples = l.samples[:0]
	l.failures = 0
	l.peak = l.inflight
	limiterLimit.WithLabelValues(l.name).Set(l.limit)
}
