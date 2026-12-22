package gateway

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/rediskeys"
)

// admitScript is a virtual waiting room for one flash product.
//
// Every user who arrives gets a ticket number (tail + 1) and keeps it across
// retries. A "now serving" pointer moves forward at `rate` tickets per
// second; a ticket at or below the pointer is admitted to reserve. When the
// room is quiet the pointer runs up to `burst` tickets ahead of the tail, so
// light traffic is admitted at once and only a real spike queues. Users are
// served in arrival order, and the caller learns its position and how long to
// wait.
var admitScript = redis.NewScript(`
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local ttl   = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local h = redis.call('HMGET', KEYS[1], 'tail', 'serving', 'ts')
local tail = tonumber(h[1]) or 0
-- A new room starts with a full burst of credit: its first visitors are
-- admitted at once instead of being queued behind nobody.
local serving = tonumber(h[2]) or burst
local ts = tonumber(h[3]) or now
serving = math.min(tail + burst, serving + math.max(0, now - ts) * rate / 1000)

local ticket = tonumber(redis.call('GET', KEYS[2]))
if not ticket then
  tail = tail + 1
  ticket = tail
  redis.call('SET', KEYS[2], ticket, 'EX', ttl)
end
redis.call('HSET', KEYS[1], 'tail', tail, 'serving', serving, 'ts', now)
redis.call('EXPIRE', KEYS[1], 3600)

if ticket <= serving then
  redis.call('DEL', KEYS[2])
  return {1, 0, 0, ticket}
end
local ahead = ticket - serving
return {0, math.ceil(ahead), math.max(1, math.ceil(ahead / rate)), ticket}
`)

// WaitingRoom admits reserve requests for flash products at a fixed rate.
type WaitingRoom struct {
	rdb   *redis.Client
	Rate  float64       // admissions per second per product
	Burst float64       // admissions allowed at once when the room is quiet
	TTL   time.Duration // how long a user keeps a ticket without retrying

	mu        sync.Mutex
	flash     map[string]bool
	flashRead time.Time
}

// Admission is the waiting-room decision for one request.
type Admission struct {
	Admitted   bool
	Position   int64
	RetryAfter int
	Ticket     int64
}

// Admit decides whether userID may reserve productID now. Products that are
// not flash products always pass. If Redis fails, requests pass and the
// concurrency limiter in front of inventory is the safety net.
func (w *WaitingRoom) Admit(ctx context.Context, storeID, productID, userID string) Admission {
	if !w.isFlash(ctx, productID) {
		return Admission{Admitted: true}
	}
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	room := "wr:" + storeID + ":" + productID
	res, err := admitScript.Run(ctx, w.rdb, []string{room, room + ":u:" + userID},
		w.Rate, w.Burst, int(w.TTL.Seconds())).Int64Slice()
	if err != nil || len(res) != 4 {
		redisFailures.WithLabelValues("waitingroom").Inc()
		return Admission{Admitted: true}
	}
	if res[0] == 1 {
		waitingRoomDecisions.WithLabelValues("admitted").Inc()
		return Admission{Admitted: true, Ticket: res[3]}
	}
	waitingRoomDecisions.WithLabelValues("queued").Inc()
	return Admission{Position: res[1], RetryAfter: int(res[2]), Ticket: res[3]}
}

// isFlash checks the flash product set, cached in memory for one second.
func (w *WaitingRoom) isFlash(ctx context.Context, productID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if time.Since(w.flashRead) > time.Second {
		cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		members, err := w.rdb.SMembers(cctx, rediskeys.FlashProducts).Result()
		cancel()
		if err == nil {
			next := make(map[string]bool, len(members))
			for _, m := range members {
				next[m] = true
			}
			w.flash = next
		}
		w.flashRead = time.Now()
	}
	return w.flash[productID]
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// NewWaitingRoom returns a waiting room that admits rate users per second
// per flash product, burst at once when quiet.
func NewWaitingRoom(rdb *redis.Client, rate, burst float64, ttl time.Duration) *WaitingRoom {
	return &WaitingRoom{rdb: rdb, Rate: rate, Burst: burst, TTL: ttl}
}
