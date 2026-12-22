// Command gateway runs the public API gateway.
package main

import (
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/gateway"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

const service = "gateway"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	ropts, err := redis.ParseURL(config.String("REDIS_URL", "redis://redis:6379/0"))
	if err != nil {
		log.Error("bad REDIS_URL", "error", err.Error())
		os.Exit(2)
	}
	ropts.PoolSize = config.Int("REDIS_POOL_SIZE", 256)
	// Fail fast: limits and the waiting room fail open when Redis is slow.
	ropts.DialTimeout, ropts.ReadTimeout, ropts.WriteTimeout, ropts.PoolTimeout = 500*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond, 200*time.Millisecond
	rdb := redis.NewClient(ropts)
	defer rdb.Close()

	upstream := func(name, envURL, def string, timeout time.Duration, initial, min, max int, target, wait time.Duration) *gateway.Upstream {
		raw := config.String(envURL, def)
		if raw == "" {
			return nil
		}
		u, err := url.Parse(raw)
		if err != nil {
			log.Error("bad upstream url", "upstream", name, "error", err.Error())
			os.Exit(2)
		}
		return &gateway.Upstream{
			Name:    name,
			URL:     u,
			Timeout: timeout,
			Limiter: gateway.NewConcurrencyLimiter(name, initial, min, max, target, wait, 8192),
		}
	}
	// name, URL, timeout, initial/min/max in-flight, p95 target, max queue wait
	inv := upstream("inventory", "INVENTORY_URL", "http://inventory:8080", 3*time.Second, 512, 64, 4096, 500*time.Millisecond, time.Second)
	chk := upstream("checkout", "CHECKOUT_URL", "http://checkout:8080", 10*time.Second, 512, 64, 2048, time.Second, 2*time.Second)
	cat := upstream("catalog", "CATALOG_URL", "http://catalog:8080", 2*time.Second, 1024, 128, 8192, 100*time.Millisecond, 250*time.Millisecond)
	ops := upstream("ops-copilot", "OPS_URL", "", 120*time.Second, 8, 2, 16, 60*time.Second, 0)

	limit := func(prefix string, rate, burst float64) gateway.Limit {
		return gateway.Limit{Rate: config.Float(prefix+"_RATE", rate), Burst: config.Float(prefix+"_BURST", burst)}
	}
	cfg := gateway.Config{
		Inventory: inv, Checkout: chk, Catalog: cat, Ops: ops,
		Clients:  auth.NewClients(config.MustString("JWT_SECRET")),
		Services: auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET")),
		Redis:    rdb,
		Limits: gateway.Limits{
			ReservePerUser:  limit("RL_RESERVE_PER_USER", 20, 100),
			CheckoutPerUser: limit("RL_CHECKOUT_PER_USER", 20, 100),
			OtherPerUser:    limit("RL_OTHER_PER_USER", 20, 40),
			PerIP:           limit("RL_PER_IP", 5000, 10000),
			EvalPerIP:       limit("RL_EVAL_PER_IP", 20, 40),
			OpsPerIP:        limit("RL_OPS_PER_IP", 0.5, 5),
			MCPPerIP:        limit("RL_MCP_PER_IP", 5, 20),
		},
		WaitingRoom: gateway.NewWaitingRoom(rdb,
			config.Float("WAITING_ROOM_RATE", 200), config.Float("WAITING_ROOM_BURST", 200),
			config.Seconds("WAITING_ROOM_TICKET_TTL_SECONDS", 600)),
		EvalMode:     config.Bool("EVAL_MODE", false),
		EvalTokenTTL: config.Seconds("EVAL_TOKEN_TTL_SECONDS", 7*24*3600),
		AdminToken:   config.String("ADMIN_TOKEN", ""),
		CORS:         gateway.NewCORS(config.String("CORS_ORIGINS", "")),
	}

	var workers app.Workers
	for _, u := range []*gateway.Upstream{inv, chk, cat, ops} {
		if u != nil {
			workers.Go(func() { u.Limiter.Run(ctx) })
		}
	}

	mux := http.NewServeMux()
	gateway.New(cfg, mux)
	log.Info("gateway configured", "eval_mode", cfg.EvalMode)
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, nil); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
