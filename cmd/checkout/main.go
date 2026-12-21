// Command checkout runs the checkout saga service.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/checkout"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/outbox"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/retention"
)

const service = "checkout"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	pool, err := pg.Connect(ctx, config.MustString("CHECKOUT_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 40)))
	if err != nil {
		log.Error("database connection failed", "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	if err := pg.Migrate(ctx, pool, checkout.Migrations, "migrations"); err != nil {
		log.Error("migration failed", "error", err.Error())
		os.Exit(1)
	}
	producer, err := kafka.NewProducer(config.String("KAFKA_BROKERS", "redpanda:9092"), service)
	if err != nil {
		log.Error("kafka producer failed", "error", err.Error())
		os.Exit(1)
	}
	defer producer.Close()

	services := auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET"))
	svc := checkout.NewService(
		checkout.NewStore(pool),
		checkout.NewInventoryClient(config.String("INVENTORY_URL", "http://inventory:8080"), services),
		checkout.NewPaymentClient(config.String("PAYMENT_URL", "http://payment-mock:8080"), services),
		checkout.Config{
			PaymentWindow: config.Seconds("PAYMENT_WINDOW_SECONDS", 120),
			WebhookSecret: config.MustString("PAYMENT_WEBHOOK_SECRET"),
			MockControls:  config.Bool("MOCK_CONTROLS", false),
		})

	var workers app.Workers
	relay := &outbox.Relay{Service: service, Pool: pool, Client: producer}
	workers.Go(func() { relay.Run(ctx) })
	workers.Go(func() { svc.RunTimeouts(ctx, time.Second) })
	workers.Go(func() { svc.RunPaymentRetries(ctx, 2*time.Second) })
	workers.Go(func() { svc.RunRefunds(ctx, 5*time.Second) })
	workers.Go(func() { svc.RunRecovery(ctx, 10*time.Second) })
	workers.Go(func() {
		retention.Run(ctx, pool, []retention.Rule{
			{Table: "outbox", Where: "published_at IS NOT NULL AND published_at < $1", Keep: 24 * time.Hour},
			// Like most payment APIs, an Idempotency-Key is remembered for 24 hours.
			{Table: "idempotency_keys", Where: "state = 'DONE' AND updated_at < $1", Keep: 24 * time.Hour},
			{Table: "payment_events", Where: "received_at < $1", Keep: 30 * 24 * time.Hour},
		}, 10*time.Minute)
	})

	mux := http.NewServeMux()
	checkout.Routes(mux, svc, services)
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, func(c context.Context) error { return pool.Ping(c) }); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
