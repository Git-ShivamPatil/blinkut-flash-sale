// Command inventory runs the inventory service: the HTTP API, the outbox
// relay, the TTL sweeper and the consumer that applies order outcomes.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/inventory"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/outbox"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/retention"
)

const service = "inventory"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	pool, err := pg.Connect(ctx, config.MustString("INVENTORY_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 40)))
	if err != nil {
		log.Error("database connection failed", "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	if err := pg.Migrate(ctx, pool, inventory.Migrations, "migrations"); err != nil {
		log.Error("migration failed", "error", err.Error())
		os.Exit(1)
	}

	brokers := config.String("KAFKA_BROKERS", "redpanda:9092")
	producer, err := kafka.NewProducer(brokers, service)
	if err != nil {
		log.Error("kafka producer failed", "error", err.Error())
		os.Exit(1)
	}
	defer producer.Close()

	svc := inventory.NewService(inventory.NewStore(pool), inventory.Config{
		ReservationTTL: config.Seconds("RESERVATION_TTL_SECONDS", 300),
		HoldFor:        config.Seconds("PAYMENT_WINDOW_SECONDS", 120) + time.Minute,
		SoldOutCache:   config.Millis("SOLD_OUT_CACHE_MS", 100),
		ReserveTimeout: config.Millis("RESERVE_TIMEOUT_MS", 2000),
	})

	var workers app.Workers
	relay := &outbox.Relay{Service: service, Pool: pool, Client: producer}
	workers.Go(func() { relay.Run(ctx) })
	workers.Go(func() { svc.RunSweeper(ctx, config.Millis("SWEEP_INTERVAL_MS", 500)) })
	workers.Go(func() {
		c := &kafka.Consumer{
			Brokers:   brokers,
			Group:     inventory.OrderSyncGroup,
			Topics:    []string{events.TopicOrders},
			Handler:   svc.HandleOrderEvent,
			Transient: pg.Unavailable,
			Producer:  producer,
		}
		if err := c.Run(ctx); err != nil {
			log.Error("order consumer stopped", "error", err.Error())
		}
	})
	workers.Go(func() {
		retention.Run(ctx, pool, []retention.Rule{
			{Table: "outbox", Where: "published_at IS NOT NULL AND published_at < $1", Keep: 24 * time.Hour},
			{Table: "processed_events", Where: "processed_at < $1", Keep: 7 * 24 * time.Hour},
			{Table: "reservations", Where: "status IN ('CONFIRMED', 'RELEASED', 'EXPIRED', 'VOIDED') AND updated_at < $1", Keep: 30 * 24 * time.Hour},
		}, 10*time.Minute)
	})

	mux := http.NewServeMux()
	inventory.Routes(mux, svc, auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET")))
	err = app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, func(c context.Context) error { return pool.Ping(c) })
	if err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
