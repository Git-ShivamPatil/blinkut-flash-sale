package gateway

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	shed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_shed_total",
		Help: "Requests rejected with 429 at the gateway, by route and reason (rate_limited, waiting_room, overloaded).",
	}, []string{"route", "reason"})
	upstreamErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_upstream_errors_total",
		Help: "Requests the gateway could not complete against an upstream, by upstream and kind.",
	}, []string{"upstream", "kind"})
	limiterLimit = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_concurrency_limit",
		Help: "Current adaptive concurrency limit per upstream.",
	}, []string{"upstream"})
	limiterInflight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_inflight_requests",
		Help: "Requests in flight per upstream.",
	}, []string{"upstream"})
	limiterQueued = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_queued_requests",
		Help: "Requests waiting for a free slot per upstream.",
	}, []string{"upstream"})
	waitingRoomDecisions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_waiting_room_total",
		Help: "Waiting-room decisions for flash products (admitted, queued).",
	}, []string{"decision"})
	redisFailures = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_redis_failures_total",
		Help: "Redis calls that failed; the gateway fails open for them.",
	}, []string{"feature"})
)
