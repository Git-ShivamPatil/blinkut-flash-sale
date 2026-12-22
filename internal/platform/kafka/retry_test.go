package kafka

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

var errDBDown = errors.New("database unavailable")

func TestRetryPlan(t *testing.T) {
	c := &Consumer{MaxAttempts: 5, Transient: func(err error) bool { return errors.Is(err, errDBDown) }}
	bug := errors.New("violates check constraint")

	// An ordinary failure is retried until MaxAttempts, then dead-lettered.
	for attempt := 1; attempt < 5; attempt++ {
		if retry, _ := c.retryPlan(bug, attempt); !retry {
			t.Fatalf("attempt %d: ordinary error should be retried", attempt)
		}
	}
	if retry, _ := c.retryPlan(bug, 5); retry {
		t.Fatal("ordinary error must go to the DLQ after MaxAttempts")
	}

	// A permanent failure goes to the DLQ at once.
	if retry, _ := c.retryPlan(fmt.Errorf("%w: bad payload", ErrPermanent), 1); retry {
		t.Fatal("permanent error must not be retried")
	}

	// An outage is retried for as long as it lasts, with capped backoff.
	for _, attempt := range []int{1, 5, 6, 50, 10_000} {
		retry, wait := c.retryPlan(fmt.Errorf("wrapped: %w", errDBDown), attempt)
		if !retry {
			t.Fatalf("attempt %d: an outage must never dead-letter the event", attempt)
		}
		if wait <= 0 || wait > maxBackoff {
			t.Fatalf("attempt %d: wait %v outside (0, %v]", attempt, wait, maxBackoff)
		}
	}
	if _, wait := c.retryPlan(errDBDown, 1); wait != 100*time.Millisecond {
		t.Fatalf("first retry should wait 100ms, got %v", wait)
	}

	// Without a classifier every error counts towards MaxAttempts.
	plain := &Consumer{MaxAttempts: 5}
	if retry, _ := plain.retryPlan(errDBDown, 5); retry {
		t.Fatal("without Transient, errors must stop at MaxAttempts")
	}
}
