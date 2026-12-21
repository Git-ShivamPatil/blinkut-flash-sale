package catalog

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/rediskeys"
)

var cacheLookups = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "catalog_cache_lookups_total",
	Help: "Catalog reads by where they were served from: l1 (process memory), l2 (Redis), db, stale_fallback.",
}, []string{"source"})

// Cache is a two-level cache for rendered store pages.
//
//   - L1: process memory, 1 s TTL, dropped immediately when a Redis pub/sub
//     invalidation arrives.
//   - L2: Redis, keyed by a per-store generation number.
//
// Invalidation bumps the store's generation. A reader that loaded data just
// before an update writes it under the old generation, which nobody reads
// any more, so the usual cache-aside race cannot pin stale stock in the
// cache. The last good page is also kept as a fallback for when Postgres is
// unavailable.
type Cache struct {
	rdb   *redis.Client
	l1TTL time.Duration
	l2TTL time.Duration

	mu sync.Mutex
	l1 map[string]l1Entry
}

type l1Entry struct {
	gen     int64
	page    Page
	expires time.Time
}

// Page is a rendered store response with its ETag.
type Page struct {
	Body []byte
	ETag string
}

const invalidateChannel = "catalog:invalidate"

// NewCache returns a cache.
func NewCache(rdb *redis.Client) *Cache {
	return &Cache{rdb: rdb, l1TTL: time.Second, l2TTL: time.Minute, l1: map[string]l1Entry{}}
}

func genKey(store string) string { return "cat:gen:" + store }
func pageKey(store string, gen int64) string {
	return "cat:page:" + store + ":" + strconv.FormatInt(gen, 10)
}
func lastKey(store string) string { return "cat:last:" + store }

// Get returns a cached page and the generation it belongs to.
func (c *Cache) Get(ctx context.Context, store string) (Page, int64, bool) {
	c.mu.Lock()
	e, ok := c.l1[store]
	c.mu.Unlock()
	if ok && time.Now().Before(e.expires) {
		cacheLookups.WithLabelValues("l1").Inc()
		return e.page, e.gen, true
	}
	gen, err := c.gen(ctx, store)
	if err != nil {
		return Page{}, -1, false
	}
	p, ok := c.readPage(ctx, pageKey(store, gen))
	if !ok {
		return Page{}, gen, false
	}
	c.fillL1(store, gen, p)
	cacheLookups.WithLabelValues("l2").Inc()
	return p, gen, true
}

func (c *Cache) gen(ctx context.Context, store string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	g, err := c.rdb.Get(ctx, genKey(store)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return g, err
}

// Put stores a freshly rendered page under the generation that was current
// before the database read. gen < 0 means Redis was unavailable.
func (c *Cache) Put(ctx context.Context, store string, gen int64, p Page) {
	if gen < 0 {
		c.fillL1(store, gen, p)
		return
	}
	pipe := c.rdb.Pipeline()
	pipe.HSet(ctx, pageKey(store, gen), "body", p.Body, "etag", p.ETag)
	pipe.Expire(ctx, pageKey(store, gen), c.l2TTL)
	pipe.HSet(ctx, lastKey(store), "body", p.Body, "etag", p.ETag)
	pipe.Expire(ctx, lastKey(store), time.Hour)
	_, _ = pipe.Exec(ctx)
	// Only keep it in memory if no invalidation happened meanwhile.
	if cur, err := c.gen(ctx, store); err == nil && cur == gen {
		c.fillL1(store, gen, p)
	}
}

func (c *Cache) fillL1(store string, gen int64, p Page) {
	c.mu.Lock()
	c.l1[store] = l1Entry{gen: gen, page: p, expires: time.Now().Add(c.l1TTL)}
	c.mu.Unlock()
}

// Fallback returns the last good page (used when Postgres is down).
func (c *Cache) Fallback(ctx context.Context, store string) (Page, bool) {
	p, ok := c.readPage(ctx, lastKey(store))
	if ok {
		cacheLookups.WithLabelValues("stale_fallback").Inc()
	}
	return p, ok
}

func (c *Cache) readPage(ctx context.Context, key string) (Page, bool) {
	vals, err := c.rdb.HMGet(ctx, key, "body", "etag").Result()
	if err != nil || len(vals) != 2 {
		return Page{}, false
	}
	body, ok1 := vals[0].(string)
	etag, ok2 := vals[1].(string)
	if !ok1 || !ok2 {
		return Page{}, false
	}
	return Page{Body: []byte(body), ETag: etag}, true
}

// Invalidate makes every cached copy of a store's page unreachable.
func (c *Cache) Invalidate(ctx context.Context, store string) {
	c.mu.Lock()
	delete(c.l1, store)
	c.mu.Unlock()
	if err := c.rdb.Incr(ctx, genKey(store)).Err(); err != nil {
		logx.L().Warn("cache invalidation failed; L1 TTL bounds staleness", "store_id", store, "error", err.Error())
		return
	}
	c.rdb.Publish(ctx, invalidateChannel, store)
}

// InvalidateAll drops every store page (used after a replay).
func (c *Cache) InvalidateAll(ctx context.Context) {
	c.mu.Lock()
	c.l1 = map[string]l1Entry{}
	c.mu.Unlock()
	iter := c.rdb.Scan(ctx, 0, "cat:gen:*", 500).Iterator()
	for iter.Next(ctx) {
		c.rdb.Incr(ctx, iter.Val())
	}
	c.rdb.Publish(ctx, invalidateChannel, "*")
}

// Listen drops L1 entries when another replica invalidates them.
func (c *Cache) Listen(ctx context.Context) {
	sub := c.rdb.Subscribe(ctx, invalidateChannel)
	defer sub.Close()
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			c.mu.Lock()
			if msg.Payload == "*" {
				c.l1 = map[string]l1Entry{}
			} else {
				delete(c.l1, msg.Payload)
			}
			c.mu.Unlock()
		}
	}
}

// SetFlash keeps the gateway's set of flash products in sync.
func (c *Cache) SetFlash(ctx context.Context, productID string, flash bool) {
	if flash {
		c.rdb.SAdd(ctx, rediskeys.FlashProducts, productID)
	} else {
		c.rdb.SRem(ctx, rediskeys.FlashProducts, productID)
	}
}
