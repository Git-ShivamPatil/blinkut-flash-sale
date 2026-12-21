package gateway

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucket is a Redis token bucket: up to burst requests at once, refilled
// at rate per second. The script reads the clock from Redis (TIME), so every
// gateway replica shares one clock and one bucket per key.
var tokenBucket = redis.NewScript(`
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1])
local ts = tonumber(b[2])
if tokens == nil then
  tokens = burst
  ts = now
end
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate / 1000)

local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) * 1000 / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * 1000 / rate) + 1000)
return {allowed, retry_ms}
`)

// Limit is a rate and a burst.
type Limit struct {
	Rate  float64 // tokens per second
	Burst float64
}

// RateLimiter applies token buckets stored in Redis.
type RateLimiter struct {
	rdb *redis.Client
}

// Allow takes one token from the bucket for key. When the bucket is empty it
// returns how long until a token is available. If Redis is unreachable it
// allows the request: rate limiting protects the platform, but must not take
// it down; the concurrency limiter still guards each upstream.
func (l *RateLimiter) Allow(ctx context.Context, key string, lim Limit) (bool, time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	res, err := tokenBucket.Run(ctx, l.rdb, []string{"rl:" + key}, lim.Rate, lim.Burst, 1).Int64Slice()
	if err != nil || len(res) != 2 {
		redisFailures.WithLabelValues("ratelimit").Inc()
		return true, 0
	}
	return res[0] == 1, time.Duration(res[1]) * time.Millisecond
}
