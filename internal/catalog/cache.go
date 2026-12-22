package catalog

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/rediskeys"
)

var cacheLookups = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "catalog_cache_lookups_total",
	Help: "Catalog reads by where they were served from: l1 (process memory), l1_stale (served while refreshing), l2 (Redis), db, stale_fallback.",
}, []string{"source"})

// Cache is a two-level cache for rendered store pages.
//
//   - L1: process memory. An entry is fresh for 1 s. When the store changes,
//     entries are marked stale (not dropped): for up to 2 more seconds a
//     stale page is still served while one background refresh replaces it
//     (stale-while-revalidate). During a flash sale a hot store changes many
//     times a second; without this every change would send every reader to
//     the database at once.
//   - L2: Redis, keyed by a per-store generation number. Invalidation bumps
//     the generation, so a reader that loaded data just before an update
//     writes it under the old generation, which nobody reads any more: the
//     usual cache-aside race cannot pin stale stock in the cache.
//
// Concurrent misses for the same page share one load (request coalescing).
// The last good page is also kept as a fallback for when Postgres is down.
type Cache struct {
	rdb      *redis.Client
	l1TTL    time.Duration
	maxStale time.Duration
	l2TTL    time.Duration

	mu          sync.Mutex
	l1          map[string]*l1Entry // by page key
	refreshing  map[string]bool
	lastRefresh map[string]time.Time
	// minRefresh caps background refreshes per page: however often a hot
	// store changes, one page costs at most a few database reads a second.
	minRefresh time.Duration

	flight singleflight.Group
}

type l1Entry struct {
	store      string
	gen        int64
	page       Page
	fetched    time.Time
	staleSince time.Time // zero while fresh
}

// Page is a rendered store response with its ETag.
type Page struct {
	Body []byte
	ETag string
}

const invalidateChannel = "catalog:invalidate"

// NewCache returns a cache.
func NewCache(rdb *redis.Client) *Cache {
	return &Cache{rdb: rdb, l1TTL: time.Second, maxStale: 2 * time.Second, l2TTL: time.Minute,
		l1: map[string]*l1Entry{}, refreshing: map[string]bool{}, lastRefresh: map[string]time.Time{},
		minRefresh: 200 * time.Millisecond}
}

func genKey(store string) string { return "cat:gen:" + store }
func pageKeyL2(key string, gen int64) string {
	return "cat:page:" + key + ":" + strconv.FormatInt(gen, 10)
}
func lastKey(key string) string { return "cat:last:" + key }

// l1State is what process memory can offer for a page.
type l1State int

const (
	l1Miss l1State = iota
	l1Fresh
	l1StaleUsable
)

func (c *Cache) lookupL1(key string) (Page, l1State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.l1[key]
	if !ok {
		return Page{}, l1Miss
	}
	now := time.Now()
	staleFrom := e.staleSince
	if staleFrom.IsZero() {
		staleFrom = e.fetched.Add(c.l1TTL)
	}
	switch {
	case now.Before(staleFrom):
		return e.page, l1Fresh
	case now.Sub(staleFrom) < c.maxStale:
		return e.page, l1StaleUsable
	}
	return Page{}, l1Miss
}

// startRefresh reports whether the caller should refresh key in the
// background (only one refresher per page at a time).
func (c *Cache) startRefresh(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.refreshing[key] || time.Since(c.lastRefresh[key]) < c.minRefresh {
		return false
	}
	c.refreshing[key] = true
	c.lastRefresh[key] = time.Now()
	if len(c.lastRefresh) > 10_000 { // bounded memory
		clear(c.lastRefresh)
	}
	return true
}

func (c *Cache) endRefresh(key string) {
	c.mu.Lock()
	delete(c.refreshing, key)
	c.mu.Unlock()
}

// gen returns the store's generation, or -1 when Redis is unavailable.
func (c *Cache) gen(ctx context.Context, store string) int64 {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	g, err := c.rdb.Get(ctx, genKey(store)).Int64()
	switch {
	case err == redis.Nil:
		return 0
	case err != nil:
		return -1
	}
	return g
}

func (c *Cache) getL2(ctx context.Context, key string, gen int64) (Page, bool) {
	if gen < 0 {
		return Page{}, false
	}
	return c.readPage(ctx, pageKeyL2(key, gen))
}

// Put stores a freshly rendered page under the generation that was current
// before the database read. gen < 0 means Redis was unavailable.
func (c *Cache) Put(ctx context.Context, store, key string, gen int64, p Page) {
	if gen >= 0 {
		// Every Redis call has a short deadline: a slow or frozen Redis must
		// cost a read a few milliseconds, never the request.
		ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		pipe := c.rdb.Pipeline()
		pipe.HSet(ctx, pageKeyL2(key, gen), "body", p.Body, "etag", p.ETag)
		pipe.Expire(ctx, pageKeyL2(key, gen), c.l2TTL)
		pipe.HSet(ctx, lastKey(key), "body", p.Body, "etag", p.ETag)
		pipe.Expire(ctx, lastKey(key), time.Hour)
		_, _ = pipe.Exec(ctx)
		// Keep it in memory only if no invalidation happened meanwhile.
		if cur := c.gen(ctx, store); cur != gen {
			return
		}
	}
	c.fillL1(store, key, gen, p)
}

func (c *Cache) fillL1(store, key string, gen int64, p Page) {
	c.mu.Lock()
	c.l1[key] = &l1Entry{store: store, gen: gen, page: p, fetched: time.Now()}
	c.mu.Unlock()
}

// Fallback returns the last good page (used when Postgres is down).
func (c *Cache) Fallback(ctx context.Context, key string) (Page, bool) {
	p, ok := c.readPage(ctx, lastKey(key))
	if ok {
		cacheLookups.WithLabelValues("stale_fallback").Inc()
	}
	return p, ok
}

func (c *Cache) readPage(ctx context.Context, key string) (Page, bool) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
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

// markStale marks every in-memory page of a store as stale ("*" = all).
func (c *Cache) markStale(store string) {
	now := time.Now()
	c.mu.Lock()
	for k, e := range c.l1 {
		if (store == "*" || e.store == store) && e.staleSince.IsZero() {
			e.staleSince = now
		}
		// Drop entries that are no longer usable, so the map stays small.
		if !e.staleSince.IsZero() && now.Sub(e.staleSince) > c.maxStale {
			delete(c.l1, k)
		}
	}
	c.mu.Unlock()
}

// Invalidate makes every cached copy of a store's pages out of date.
func (c *Cache) Invalidate(ctx context.Context, store string) {
	c.markStale(store)
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if err := c.rdb.Incr(ctx, genKey(store)).Err(); err != nil {
		logx.L().Warn("cache invalidation failed; the L1 TTL bounds staleness", "store_id", store, "error", err.Error())
		return
	}
	c.rdb.Publish(ctx, invalidateChannel, store)
}

// InvalidateAll makes every page out of date (used after a replay).
func (c *Cache) InvalidateAll(ctx context.Context) {
	c.mu.Lock()
	c.l1 = map[string]*l1Entry{}
	c.mu.Unlock()
	iter := c.rdb.Scan(ctx, 0, "cat:gen:*", 500).Iterator()
	for iter.Next(ctx) {
		c.rdb.Incr(ctx, iter.Val())
	}
	c.rdb.Publish(ctx, invalidateChannel, "*")
}

// Listen marks pages stale when another replica invalidates them.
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
			c.markStale(msg.Payload)
		}
	}
}

// SetFlash keeps the gateway's set of flash products in sync.
func (c *Cache) SetFlash(ctx context.Context, productID string, flash bool) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if flash {
		c.rdb.SAdd(ctx, rediskeys.FlashProducts, productID)
	} else {
		c.rdb.SRem(ctx, rediskeys.FlashProducts, productID)
	}
}
