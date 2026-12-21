// Package retention keeps tables from growing without bound. Old rows are
// deleted in small batches (one short transaction each), so a cleanup of
// millions of rows never holds long locks, never blocks the hot path, and
// gives autovacuum a chance to keep up.
package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

var deleted = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "retention_rows_deleted_total",
	Help: "Rows deleted by retention, by table.",
}, []string{"table"})

// Rule deletes rows of Table matching Where. Where may use $1, which is the
// cutoff time (now minus Keep).
type Rule struct {
	Table string
	Where string
	Keep  time.Duration
}

// BatchSize is how many rows one delete transaction removes.
const BatchSize = 5000

// RunOnce applies every rule until no matching rows are left (or ctx ends)
// and returns the number of rows deleted per table.
func RunOnce(ctx context.Context, pool *pgxpool.Pool, rules []Rule) map[string]int64 {
	out := map[string]int64{}
	for _, r := range rules {
		cutoff := time.Now().Add(-r.Keep)
		// ctid addresses the physical row: the subquery picks a batch, the
		// outer delete removes exactly those rows.
		sql := fmt.Sprintf(`DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE %s LIMIT %d)`,
			r.Table, r.Table, r.Where, BatchSize)
		for ctx.Err() == nil {
			tag, err := pool.Exec(ctx, sql, cutoff)
			if err != nil {
				logx.L().Error("retention delete failed", "table", r.Table, "error", err.Error())
				break
			}
			n := tag.RowsAffected()
			out[r.Table] += n
			deleted.WithLabelValues(r.Table).Add(float64(n))
			if n < BatchSize {
				break
			}
			time.Sleep(50 * time.Millisecond) // let foreground traffic through
		}
	}
	return out
}

// Run applies the rules every interval until ctx ends.
func Run(ctx context.Context, pool *pgxpool.Pool, rules []Rule, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for table, n := range RunOnce(ctx, pool, rules) {
			if n > 0 {
				logx.L().Info("retention removed old rows", "table", table, "rows", n)
			}
		}
	}
}
