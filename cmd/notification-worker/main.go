// Command notification-worker sends order notifications from order events.
package main

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/notification"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/kafka"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/pg"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/retention"
)

const service = "notification-worker"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	pool, err := pg.Connect(ctx, config.MustString("NOTIFICATION_DATABASE_URL"), int32(config.Int("DB_MAX_CONNS", 10)))
	if err != nil {
		log.Error("database connection failed", "error", err.Error())
		os.Exit(1)
	}
	defer pool.Close()
	if err := pg.Migrate(ctx, pool, notification.Migrations, "migrations"); err != nil {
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

	// The demo delivers to the log; CHAOS_NOTIFY_FAIL_RATE wraps it in a
	// sender that fails on purpose, for the dead-letter drills.
	failRate := config.Float("CHAOS_NOTIFY_FAIL_RATE", 0)
	w := notification.NewWorker(pool, notification.FlakySender{
		Next:     notification.LogSender{Channel: "push"},
		FailRate: func() float64 { return failRate },
	})

	var workers app.Workers
	workers.Go(func() {
		c := &kafka.Consumer{Brokers: brokers, Group: notification.Group, Topics: []string{events.TopicOrders},
			Handler: w.Handle, Transient: pg.Unavailable, Producer: producer}
		if err := c.Run(ctx); err != nil {
			log.Error("consumer stopped", "error", err.Error())
		}
	})
	workers.Go(func() { w.RunResends(ctx, 15*time.Second) })
	workers.Go(func() {
		retention.Run(ctx, pool, []retention.Rule{
			{Table: "notifications", Where: "status = 'SENT' AND created_at < $1", Keep: 30 * 24 * time.Hour},
		}, 10*time.Minute)
	})

	// Health and metrics only.
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), http.NewServeMux(), func(c context.Context) error { return pool.Ping(c) }); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
