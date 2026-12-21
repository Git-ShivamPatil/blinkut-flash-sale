// Command payment-mock runs the fake payment provider.
package main

import (
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/paymentmock"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

const service = "payment-mock"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	opts, err := redis.ParseURL(config.String("REDIS_URL", "redis://redis:6379/0"))
	if err != nil {
		log.Error("bad REDIS_URL", "error", err.Error())
		os.Exit(2)
	}
	rdb := redis.NewClient(opts)
	defer rdb.Close()

	p := paymentmock.NewProvider(rdb,
		config.MustString("PAYMENT_WEBHOOK_SECRET"),
		config.String("WEBHOOK_URL", "http://gateway:8080/api/payments/webhook"),
		paymentmock.Faults{
			FailureRate:   config.Float("MOCK_PAYMENT_FAILURE_RATE", 0),
			DropRate:      config.Float("MOCK_WEBHOOK_DROP_RATE", 0.05),
			DuplicateRate: config.Float("MOCK_WEBHOOK_DUPLICATE_RATE", 0.05),
			MinDelayMs:    config.Int("MOCK_WEBHOOK_MIN_DELAY_MS", 300),
			MaxDelayMs:    config.Int("MOCK_WEBHOOK_MAX_DELAY_MS", 1500),
			RandomFailure: config.Float("MOCK_RANDOM_SCENARIO_FAILURE_RATE", 0.1),
		},
		config.Seconds("PAYMENT_WINDOW_SECONDS", 120)+15*time.Second,
	)

	var workers app.Workers
	workers.Go(func() { p.Run(ctx) })

	mux := http.NewServeMux()
	paymentmock.Routes(mux, p, auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET")), config.String("ADMIN_TOKEN", ""))
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, nil); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
