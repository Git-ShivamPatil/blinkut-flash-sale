package retention

import (
	"context"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pgtest"
)

func TestRunOnceDeletesOnlyOldRowsInBatches(t *testing.T) {
	files := fstest.MapFS{"m/001.sql": {Data: []byte(`CREATE TABLE events (id bigserial PRIMARY KEY, at timestamptz NOT NULL)`)}}
	pool := pgtest.NewDB(t, files, "m", 5)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `INSERT INTO events (at) SELECT now() - interval '2 days' FROM generate_series(1, 12345)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO events (at) SELECT now() FROM generate_series(1, 100)`); err != nil {
		t.Fatal(err)
	}
	got := RunOnce(ctx, pool, []Rule{{Table: "events", Where: "at < $1", Keep: 24 * time.Hour}})
	if got["events"] != 12345 {
		t.Fatalf("deleted %d, want 12345", got["events"])
	}
	var left int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&left)
	if left != 100 {
		t.Fatalf("%d rows left, want the 100 recent ones", left)
	}
}
