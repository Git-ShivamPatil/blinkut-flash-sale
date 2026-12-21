package gateway

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A burst far above the limit is absorbed by the queue when each request is
// quick: every request is served, never more than the limit at once.
func TestLimiterQueuesShortBursts(t *testing.T) {
	l := NewConcurrencyLimiter("test", 10, 5, 100, time.Second, time.Second, 10_000)
	var ok, shed, peak, inflight atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done, got := l.Acquire(context.Background())
			if !got {
				shed.Add(1)
				return
			}
			n := inflight.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			done(time.Millisecond, false)
			ok.Add(1)
		}()
	}
	wg.Wait()
	if ok.Load() != 1000 || shed.Load() != 0 {
		t.Fatalf("served %d, shed %d; want all 1000 served", ok.Load(), shed.Load())
	}
	if peak.Load() > 10 {
		t.Fatalf("peak in flight %d exceeds the limit 10", peak.Load())
	}
}

// When slots do not free up within the wait, requests are shed instead of
// piling up.
func TestLimiterShedsSustainedOverload(t *testing.T) {
	l := NewConcurrencyLimiter("test2", 5, 5, 100, time.Second, 50*time.Millisecond, 10_000)
	var ok, shed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done, got := l.Acquire(context.Background())
			if !got {
				shed.Add(1)
				return
			}
			time.Sleep(300 * time.Millisecond)
			done(300*time.Millisecond, false)
			ok.Add(1)
		}()
	}
	wg.Wait()
	if ok.Load() != 5 || shed.Load() != 95 {
		t.Fatalf("served %d, shed %d; want 5 served and 95 shed", ok.Load(), shed.Load())
	}
}

func TestLimiterAdapts(t *testing.T) {
	l := NewConcurrencyLimiter("test3", 100, 10, 1000, 100*time.Millisecond, 0, 0)
	for i := 0; i < 50; i++ {
		done, _ := l.Acquire(context.Background())
		done(time.Second, false) // far above the 100 ms target
	}
	l.adjust()
	if l.limit != 80 {
		t.Fatalf("limit %v after slow window, want 80", l.limit)
	}
	l.peak = 80
	for i := 0; i < 50; i++ {
		done, _ := l.Acquire(context.Background())
		done(10*time.Millisecond, false)
	}
	l.peak = 80
	l.adjust()
	if l.limit != 96 {
		t.Fatalf("limit %v after healthy busy window, want 96", l.limit)
	}
}
