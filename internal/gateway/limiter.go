package gateway

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"
)

// ConcurrencyLimiter caps in-flight requests to one upstream and adapts the
// cap to the upstream's latency (AIMD: multiplicative decrease when p95
// latency or the failure rate is too high, growth while it is healthy).
//
// A request that finds the upstream at its cap waits in a bounded FIFO queue
// for up to MaxWait. A short burst (a flash-sale "hammer") is absorbed by
// the queue and served in order; only a sustained overload, where slots do
// not free up in time, is shed with 429 and Retry-After. Shedding at the
// gateway is cheaper than letting a slow service queue requests until
// everything times out.
type ConcurrencyLimiter struct {
	name     string
	target   time.Duration // p95 latency we are willing to accept
	min, max float64
	maxWait  time.Duration
	maxQueue int

	mu       sync.Mutex
	limit    float64
	inflight int
	waiters  []chan struct{}
	samples  []time.Duration
	failures int
	peak     int
}

// NewConcurrencyLimiter starts at initial and adapts between min and max.
// Requests wait up to maxWait (at most maxQueue of them) for a free slot.
func NewConcurrencyLimiter(name string, initial, min, max int, target, maxWait time.Duration, maxQueue int) *ConcurrencyLimiter {
	l := &ConcurrencyLimiter{name: name, target: target, min: float64(min), max: float64(max),
		limit: float64(initial), maxWait: maxWait, maxQueue: maxQueue}
	limiterLimit.WithLabelValues(name).Set(l.limit)
	return l
}

// Acquire reserves a slot, waiting up to MaxWait. ok is false when no slot
// freed up in time (or the queue is full). The returned done must be called
// with the request's latency and whether the upstream failed.
func (l *ConcurrencyLimiter) Acquire(ctx context.Context) (done func(latency time.Duration, failed bool), ok bool) {
	l.mu.Lock()
	if float64(l.inflight) < l.limit && len(l.waiters) == 0 {
		l.inflight++
		l.noteLocked()
		l.mu.Unlock()
		return l.release(), true
	}
	if len(l.waiters) >= l.maxQueue || l.maxWait <= 0 {
		l.mu.Unlock()
		return nil, false
	}
	w := make(chan struct{}, 1)
	l.waiters = append(l.waiters, w)
	limiterQueued.WithLabelValues(l.name).Set(float64(len(l.waiters)))
	l.mu.Unlock()

	timer := time.NewTimer(l.maxWait)
	defer timer.Stop()
	select {
	case <-w:
		return l.release(), true // the slot was handed to us
	case <-timer.C:
	case <-ctx.Done():
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if i := slices.Index(l.waiters, w); i >= 0 {
		l.waiters = slices.Delete(l.waiters, i, i+1)
		limiterQueued.WithLabelValues(l.name).Set(float64(len(l.waiters)))
		return nil, false
	}
	// A slot was handed over just as we gave up: take it.
	return l.release(), true
}

func (l *ConcurrencyLimiter) noteLocked() {
	l.peak = max(l.peak, l.inflight)
	limiterInflight.WithLabelValues(l.name).Set(float64(l.inflight))
}

func (l *ConcurrencyLimiter) release() func(time.Duration, bool) {
	var once sync.Once
	return func(latency time.Duration, failed bool) {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.inflight--
			if len(l.samples) < 10_000 {
				l.samples = append(l.samples, latency)
			}
			if failed {
				l.failures++
			}
			l.wakeLocked()
			l.noteLocked()
		})
	}
}

// wakeLocked hands free slots to queued requests, oldest first.
func (l *ConcurrencyLimiter) wakeLocked() {
	for len(l.waiters) > 0 && float64(l.inflight) < l.limit {
		w := l.waiters[0]
		l.waiters = l.waiters[1:]
		l.inflight++
		w <- struct{}{}
	}
	limiterQueued.WithLabelValues(l.name).Set(float64(len(l.waiters)))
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
		case float64(l.peak) >= l.limit*0.8 || len(l.waiters) > 0:
			// Busy and healthy: grow by 20% a second.
			l.limit = math.Min(l.max, l.limit*1.2)
		}
	}
	l.samples = l.samples[:0]
	l.failures = 0
	l.peak = l.inflight
	limiterLimit.WithLabelValues(l.name).Set(l.limit)
	l.wakeLocked()
}
