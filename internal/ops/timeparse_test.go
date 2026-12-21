package ops

import (
	"testing"
	"time"
)

func TestResolveTime(t *testing.T) {
	ist, _ := time.LoadLocation("Asia/Kolkata")
	now := time.Date(2026, 12, 24, 21, 0, 0, 0, ist)
	cases := []struct {
		q    string
		want time.Time
	}{
		{"why did checkout errors spike at 20:03?", time.Date(2026, 12, 24, 20, 3, 0, 0, ist)},
		{"why did checkout errors spike at 8:03 pm?", time.Date(2026, 12, 24, 20, 3, 0, 0, ist)},
		{"what happened at 22:15", time.Date(2026, 12, 23, 22, 15, 0, 0, ist)}, // later today = yesterday
		{"errors at 20:03 yesterday", time.Date(2026, 12, 23, 20, 3, 0, 0, ist)},
		{"errors on 2026-12-22 at 20:03:30", time.Date(2026, 12, 22, 20, 3, 30, 0, ist)},
		{"what about 2026-12-24T14:33:00Z", time.Date(2026, 12, 24, 20, 3, 0, 0, ist)},
		{"anything wrong in the last 30 minutes", now.Add(-15 * time.Minute)},
		{"is everything ok", now},
	}
	for _, c := range cases {
		got, _ := ResolveTime(c.q, now, ist)
		if !got.Equal(c.want) {
			t.Errorf("%q: got %v, want %v", c.q, got, c.want)
		}
	}
}
