// Command catalog runs the catalog read service and its projector.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/catalog"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/retention"
)

const service = "catalog"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	pool, err := pg.Connect(ctx, config.MustString("CATALOG_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 30)))
	if err != nil {
		log.Error("database connection failed", "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	if err := pg.Migrate(ctx, pool, catalog.Migrations, "migrations"); err != nil {
		log.Error("migration failed", "error", err.Error())
		os.Exit(1)
	}
	opts, err := redis.ParseURL(config.String("REDIS_URL", "redis://redis:6379/0"))
	if err != nil {
		log.Error("bad REDIS_URL", "error", err.Error())
		os.Exit(2)
	}
	opts.PoolSize = config.Int("REDIS_POOL_SIZE", 128)
	// Fail fast: Redis is a cache here, Postgres is the fallback.
	opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout, opts.PoolTimeout = 500*time.Millisecond, 300*time.Millisecond, 300*time.Millisecond, 300*time.Millisecond
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	brokers := config.String("KAFKA_BROKERS", "redpanda:9092")
	producer, err := kafka.NewProducer(brokers, service)
	if err != nil {
		log.Error("kafka producer failed", "error", err.Error())
		os.Exit(1)
	}
	defer producer.Close()

	cache := catalog.NewCache(rdb)
	svc := catalog.NewService(pool, cache, brokers, producer)
	svc.Start(ctx)

	var workers app.Workers
	workers.Go(func() { cache.Listen(ctx) })
	workers.Go(func() {
		retention.Run(ctx, pool, []retention.Rule{
			{Table: "processed_events", Where: "processed_at < $1", Keep: 7 * 24 * time.Hour},
			{Table: "sales_minutes", Where: "minute < $1", Keep: 7 * 24 * time.Hour},
		}, 10*time.Minute)
	})

	mux := http.NewServeMux()
	svc.Routes(mux, auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET")))
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, func(c context.Context) error { return pool.Ping(c) }); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	svc.Wait()
	workers.Wait()
}
