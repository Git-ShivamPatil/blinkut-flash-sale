// Command ops-copilot runs the AI ops copilot (HTTP + MCP) and the daily
// chaos game day.
package main

import (
	"net/http"
	"os"
	"time"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/ops"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/app"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/config"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

const service = "ops-copilot"

func main() {
	log := logx.Init(service, config.String("LOG_LEVEL", "info"))
	ctx, stop := app.Context()
	defer stop()

	loc, err := time.LoadLocation(config.String("OPS_TIMEZONE", "Asia/Kolkata"))
	if err != nil {
		log.Error("bad OPS_TIMEZONE", "error", err.Error())
		os.Exit(2)
	}
	httpClient := &http.Client{Timeout: 20 * time.Second}
	analyzer := &ops.Analyzer{
		Prom: &ops.Prom{Base: config.String("PROMETHEUS_URL", "http://prometheus:9090"), HTTP: httpClient},
		Loki: &ops.Loki{Base: config.String("LOKI_URL", "http://loki:3100"), HTTP: httpClient},
		Loc:  loc,
	}
	copilot := ops.NewCopilot(analyzer, config.String("ANTHROPIC_API_KEY", ""), config.String("OPS_COPILOT_MODEL", "claude-opus-5-5"))
	if copilot.Client == nil {
		log.Info("no ANTHROPIC_API_KEY: the copilot answers with the rule-based analyzer")
	}
	services := auth.NewServices(service, config.MustString("SERVICE_TOKEN_SECRET"))

	gd := &ops.GameDay{
		GatewayURL:   config.String("GATEWAY_URL", "http://gateway:8080"),
		InventoryURL: config.String("INVENTORY_URL", "http://inventory:8080"),
		Services:     services,
		Loc:          loc,
		Start:        config.String("GAMEDAY_START", "20:00"),
		Duration:     config.Seconds("GAMEDAY_DURATION_SECONDS", 480),
		FaultAfter:   config.Seconds("GAMEDAY_FAULT_AFTER_SECONDS", 180),
		FaultFor:     config.Seconds("GAMEDAY_FAULT_FOR_SECONDS", 120),
		FaultDelayMs: config.Int("GAMEDAY_FAULT_DELAY_MS", 3500),
		RPS:          config.Int("GAMEDAY_RPS", 4),
	}
	var workers app.Workers
	if config.Bool("GAMEDAY_ENABLED", false) {
		workers.Go(func() { gd.Run(ctx) })
	}

	public := &ops.Public{
		Analyzer: analyzer, InventoryURL: gd.InventoryURL, Services: services, GameDay: gd, HTTP: httpClient,
		MetricsTTL: 5 * time.Second, AuditTTL: 30 * time.Second,
	}

	mux := http.NewServeMux()
	copilot.Routes(mux, services)
	gd.Routes(mux, services)
	public.Routes(mux, services)
	if err := app.Serve(ctx, service, config.String("HTTP_ADDR", ":8080"), mux, nil); err != nil {
		log.Error("http server failed", "error", err.Error())
	}
	stop()
	workers.Wait()
}
