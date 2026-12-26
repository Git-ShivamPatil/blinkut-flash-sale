package kafka

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func ageSamples(t *testing.T, group string) uint64 {
	t.Helper()
	m := &dto.Metric{}
	if err := eventAge.WithLabelValues(group).(prometheus.Metric).Write(m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

// A read model rebuilt from offset 0 re-reads events that are old by
// design; they must not show up as propagation delay. Events late because
// of a backlog after the replay started still count.
func TestEventAgeIgnoresReplayedHistory(t *testing.T) {
	c := &Consumer{Group: "age-test", ReplayUntil: time.Now()}
	c.observeAge(time.Now().Add(-time.Hour))  // history being replayed
	c.observeAge(time.Time{})                 // no timestamp
	c.observeAge(time.Now().Add(time.Second)) // happened after the replay began
	if got := ageSamples(t, "age-test"); got != 1 {
		t.Fatalf("samples = %d, want 1 (only the event after the replay began)", got)
	}
	live := &Consumer{Group: "age-test-live"} // no replay: every event counts
	live.observeAge(time.Now().Add(-time.Minute))
	if got := ageSamples(t, "age-test-live"); got != 1 {
		t.Fatalf("samples = %d, want 1", got)
	}
}
