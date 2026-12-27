package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// Window is a time range.
type Window struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

func (w Window) minutes() float64 { return math.Max(w.End.Sub(w.Start).Minutes(), 1) }

// Signal is one metric that changed between the baseline and the focus window.
type Signal struct {
	Kind        string  `json:"kind"` // errors, shed, latency, saga, events, business
	Name        string  `json:"name"`
	FocusRate   float64 `json:"focus"`    // per minute (counters) or seconds (latency)
	BaseRate    float64 `json:"baseline"` // same unit
	Unit        string  `json:"unit"`
	Description string  `json:"description"`
	severity    float64
}

// LogGroup is a cluster of similar error or warning lines.
type LogGroup struct {
	Service        string    `json:"service"`
	Level          string    `json:"level"`
	Message        string    `json:"message"`
	Detail         string    `json:"detail,omitempty"`
	Count          int       `json:"count"`
	FirstSeen      time.Time `json:"first_seen"`
	LastSeen       time.Time `json:"last_seen"`
	CorrelationIDs []string  `json:"example_correlation_ids,omitempty"`
}

// MinutePoint is one minute of the headline series.
type MinutePoint struct {
	Minute        time.Time `json:"minute"`
	Gateway5xx    float64   `json:"gateway_5xx"`
	Checkout5xx   float64   `json:"checkout_5xx"`
	CheckoutTotal float64   `json:"checkout_requests"`
	Shed429       float64   `json:"shed_429"`
}

// Snapshot is what the analyzer found around one moment.
type Snapshot struct {
	At         time.Time     `json:"at"`
	ResolvedAs string        `json:"resolved_as"`
	Focus      Window        `json:"focus"`
	Baseline   Window        `json:"baseline"`
	Signals    []Signal      `json:"signals"`
	Timeline   []MinutePoint `json:"timeline"`
	TopLogs    []LogGroup    `json:"top_error_logs"`
	Chaos      []string      `json:"chaos_markers"`
	Problems   []string      `json:"data_problems,omitempty"`
}

// Analyzer builds snapshots from Prometheus and Loki.
type Analyzer struct {
	Prom *Prom
	Loki *Loki
	Loc  *time.Location
}

type counterQuery struct {
	kind, name, expr, unit, desc string
	by                           []string
	weight                       float64
}

// counters are compared as "events per minute", focus window vs baseline.
var counters = []counterQuery{
	{"errors", "HTTP 5xx", `sum by (service, route) (increase(http_requests_total{code=~"5.."}[%s]))`, "/min", "server errors", []string{"service", "route"}, 10},
	{"shed", "HTTP 429", `sum by (service, route) (increase(http_requests_total{code="429"}[%s]))`, "/min", "requests shed with 429", []string{"service", "route"}, 2},
	{"errors", "upstream failures at gateway", `sum by (upstream, kind) (increase(gateway_upstream_errors_total[%s]))`, "/min", "gateway could not complete a call to a service", []string{"upstream", "kind"}, 8},
	{"shed", "load shed by gateway", `sum by (reason) (increase(gateway_shed_total[%s]))`, "/min", "gateway rejected with 429", []string{"reason"}, 2},
	{"saga", "checkout requests", `sum by (outcome) (increase(checkout_requests_total[%s]))`, "/min", "POST /api/checkout results", []string{"outcome"}, 3},
	{"saga", "saga transitions", `sum by (transition) (increase(checkout_saga_total[%s]))`, "/min", "order state changes", []string{"transition"}, 3},
	{"saga", "payment webhooks", `sum by (result) (increase(payment_webhooks_total[%s]))`, "/min", "webhook results", []string{"result"}, 3},
	{"errors", "payment provider errors", `sum by (op) (increase(payment_provider_errors_total[%s]))`, "/min", "failed calls to the payment provider", []string{"op"}, 6},
	{"events", "consumer outcomes", `sum by (group, outcome) (increase(consumer_events_total{outcome!="ok"}[%s]))`, "/min", "event retries and dead letters", []string{"group", "outcome"}, 5},
	{"business", "reserve outcomes", `sum by (outcome) (increase(inventory_reserve_total[%s]))`, "/min", "reservation attempts", []string{"outcome"}, 1},
}

func promDur(d time.Duration) string { return fmt.Sprintf("%ds", int(d.Seconds())) }

// DefaultFocus is the window examined around one moment: [at-2m, at+3m].
func DefaultFocus(at time.Time) Window {
	return Window{Start: at.Add(-2 * time.Minute), End: at.Add(3 * time.Minute)}
}

// Snapshot analyses the moment at: focus = DefaultFocus(at), baseline = the
// 15 minutes before that.
func (a *Analyzer) Snapshot(ctx context.Context, at time.Time, resolvedAs string) Snapshot {
	return a.SnapshotOver(ctx, at, resolvedAs, DefaultFocus(at))
}

// SnapshotOver analyses a chosen focus window (for "the last 30 minutes",
// all of them) against the 15 minutes before it. A window reaching into
// the future is cut at now.
func (a *Analyzer) SnapshotOver(ctx context.Context, at time.Time, resolvedAs string, focus Window) Snapshot {
	if now := time.Now().In(a.Loc); focus.End.After(now) {
		focus.End = now
		if focus.End.Sub(focus.Start) < time.Minute {
			focus.Start = focus.End.Add(-time.Minute)
		}
	}
	base := Window{Start: focus.Start.Add(-15 * time.Minute), End: focus.Start}
	snap := Snapshot{At: at.In(a.Loc), ResolvedAs: resolvedAs, Focus: focus, Baseline: base}

	var mu sync.Mutex
	var wg sync.WaitGroup
	problem := func(err error) {
		mu.Lock()
		snap.Problems = append(snap.Problems, err.Error())
		mu.Unlock()
	}

	for _, cq := range counters {
		wg.Add(1)
		go func(cq counterQuery) {
			defer wg.Done()
			sigs, err := a.counterSignals(ctx, cq, focus, base)
			if err != nil {
				problem(err)
				return
			}
			mu.Lock()
			snap.Signals = append(snap.Signals, sigs...)
			mu.Unlock()
		}(cq)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		sigs, err := a.latencySignals(ctx, focus, base)
		if err != nil {
			problem(err)
			return
		}
		mu.Lock()
		snap.Signals = append(snap.Signals, sigs...)
		mu.Unlock()
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		tl, err := a.timeline(ctx, at)
		if err != nil {
			problem(err)
			return
		}
		mu.Lock()
		snap.Timeline = tl
		mu.Unlock()
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		groups, err := a.logGroups(ctx, Window{Start: focus.Start.Add(-time.Minute), End: focus.End})
		if err != nil {
			problem(err)
			return
		}
		mu.Lock()
		snap.TopLogs = groups
		mu.Unlock()
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		lines, err := a.Loki.QueryRange(ctx, `{project="blinkut"} |= "chaos" != "delaying"`, at.Add(-30*time.Minute), focus.End, 50)
		if err != nil {
			problem(err)
			return
		}
		// Keep the informative markers (fault enabled/cleared, game day
		// started/finished), oldest first, as "time message (fields)".
		var marks []string
		for i := len(lines) - 1; i >= 0; i-- {
			l := lines[i]
			var f map[string]any
			if json.Unmarshal([]byte(l.Line), &f) != nil {
				continue
			}
			msg, _ := f["msg"].(string)
			if !(strings.Contains(msg, "fault enabled") || strings.Contains(msg, "fault cleared") ||
				strings.Contains(msg, "game day started") || strings.Contains(msg, "game day finished")) {
				continue
			}
			var fields []string
			for _, k := range []string{"fault", "store_id", "delay_ms", "until", "reason"} {
				v, ok := f[k]
				if !ok {
					continue
				}
				if k == "until" {
					if t, err := time.Parse(time.RFC3339, fmt.Sprint(v)); err == nil {
						v = t.In(a.Loc).Format("15:04:05")
					}
				}
				fields = append(fields, fmt.Sprintf("%s=%v", k, v))
			}
			marks = append(marks, l.T.In(a.Loc).Format("15:04:05")+" "+msg+" ("+strings.Join(fields, ", ")+")")
		}
		mu.Lock()
		snap.Chaos = marks
		mu.Unlock()
	}()
	wg.Wait()

	sort.Slice(snap.Signals, func(i, j int) bool { return snap.Signals[i].severity > snap.Signals[j].severity })
	if len(snap.Signals) > 25 {
		snap.Signals = snap.Signals[:25]
	}
	return snap
}

func labelsName(name string, labels map[string]string, by []string) string {
	var parts []string
	for _, k := range by {
		if v := labels[k]; v != "" {
			parts = append(parts, v)
		}
	}
	if len(parts) == 0 {
		return name
	}
	return name + " (" + strings.Join(parts, ", ") + ")"
}

func (a *Analyzer) counterSignals(ctx context.Context, cq counterQuery, focus, base Window) ([]Signal, error) {
	f, err := a.Prom.Query(ctx, fmt.Sprintf(cq.expr, promDur(focus.End.Sub(focus.Start))), focus.End)
	if err != nil {
		return nil, err
	}
	b, err := a.Prom.Query(ctx, fmt.Sprintf(cq.expr, promDur(base.End.Sub(base.Start))), base.End)
	if err != nil {
		return nil, err
	}
	baseBy := map[string]float64{}
	for _, s := range b {
		baseBy[labelsName(cq.name, s.Labels, cq.by)] = s.Value / base.minutes()
	}
	var out []Signal
	for _, s := range f {
		name := labelsName(cq.name, s.Labels, cq.by)
		fr := s.Value / focus.minutes()
		br := baseBy[name]
		if fr < 0.2 || fr < 1.5*br+0.1 {
			continue // not a meaningful increase
		}
		out = append(out, Signal{Kind: cq.kind, Name: name, FocusRate: round1(fr), BaseRate: round1(br), Unit: cq.unit,
			Description: cq.desc, severity: (fr - br) * cq.weight})
	}
	return out, nil
}

func (a *Analyzer) latencySignals(ctx context.Context, focus, base Window) ([]Signal, error) {
	expr := `histogram_quantile(0.95, sum by (le, service, route) (rate(http_request_duration_seconds_bucket[%s])))`
	f, err := a.Prom.Query(ctx, fmt.Sprintf(expr, promDur(focus.End.Sub(focus.Start))), focus.End)
	if err != nil {
		return nil, err
	}
	b, err := a.Prom.Query(ctx, fmt.Sprintf(expr, promDur(base.End.Sub(base.Start))), base.End)
	if err != nil {
		return nil, err
	}
	baseBy := map[string]float64{}
	for _, s := range b {
		if !math.IsNaN(s.Value) {
			baseBy[s.Labels["service"]+" "+s.Labels["route"]] = s.Value
		}
	}
	var out []Signal
	for _, s := range f {
		if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
			continue
		}
		key := s.Labels["service"] + " " + s.Labels["route"]
		br := baseBy[key]
		if s.Value < 0.2 || s.Value < 2*br {
			continue
		}
		out = append(out, Signal{Kind: "latency", Name: "p95 latency (" + s.Labels["service"] + ", " + s.Labels["route"] + ")",
			FocusRate: round3(s.Value), BaseRate: round3(br), Unit: "s", Description: "95th percentile request time",
			severity: (s.Value - br) * 40})
	}
	return out, nil
}

func (a *Analyzer) timeline(ctx context.Context, at time.Time) ([]MinutePoint, error) {
	start := at.Add(-10 * time.Minute).Truncate(time.Minute)
	end := at.Add(10 * time.Minute).Truncate(time.Minute)
	if now := time.Now().Truncate(time.Minute); end.After(now) {
		end = now
	}
	if !end.After(start) {
		return nil, nil
	}
	queries := map[string]string{
		"gw5xx":   `sum(increase(http_requests_total{service="gateway",code=~"5.."}[1m]))`,
		"co5xx":   `sum(increase(http_requests_total{service="gateway",route="POST /api/checkout",code=~"5.."}[1m]))`,
		"coTotal": `sum(increase(http_requests_total{service="gateway",route="POST /api/checkout"}[1m]))`,
		"shed429": `sum(increase(http_requests_total{service="gateway",code="429"}[1m]))`,
	}
	points := map[int64]*MinutePoint{}
	for key, q := range queries {
		series, err := a.Prom.QueryRange(ctx, q, start, end, time.Minute)
		if err != nil {
			return nil, err
		}
		for _, s := range series {
			for _, p := range s.Points {
				// increase over [t-1m, t] belongs to the minute that ended at t.
				m := p.T.Add(-time.Minute)
				mp, ok := points[m.Unix()]
				if !ok {
					mp = &MinutePoint{Minute: m.In(a.Loc)}
					points[m.Unix()] = mp
				}
				v := round1(p.V)
				switch key {
				case "gw5xx":
					mp.Gateway5xx = v
				case "co5xx":
					mp.Checkout5xx = v
				case "coTotal":
					mp.CheckoutTotal = v
				case "shed429":
					mp.Shed429 = v
				}
			}
		}
	}
	out := make([]MinutePoint, 0, len(points))
	for _, p := range points {
		out = append(out, *p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Minute.Before(out[j].Minute) })
	return out, nil
}

var (
	uuidRe = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	numRe  = regexp.MustCompile(`\b\d+(\.\d+)?\b`)
)

func normalize(s string) string {
	s = uuidRe.ReplaceAllString(s, "<id>")
	return numRe.ReplaceAllString(s, "<n>")
}

func (a *Analyzer) logGroups(ctx context.Context, w Window) ([]LogGroup, error) {
	lines, err := a.Loki.QueryRange(ctx, `{project="blinkut", level=~"error|warn"}`, w.Start, w.End, 3000)
	if err != nil {
		return nil, err
	}
	groups := map[string]*LogGroup{}
	for _, l := range lines {
		var f map[string]any
		if json.Unmarshal([]byte(l.Line), &f) != nil {
			continue
		}
		str := func(k string) string { v, _ := f[k].(string); return v }
		detail := str("error")
		if detail == "" {
			detail = str("reason")
		}
		if u := str("upstream"); u != "" {
			detail = strings.TrimSpace("upstream=" + u + " kind=" + str("kind") + " " + detail)
		}
		svc := l.Labels["service"]
		key := svc + "|" + str("msg") + "|" + normalize(detail)
		g, ok := groups[key]
		if !ok {
			g = &LogGroup{Service: svc, Level: str("level"), Message: str("msg"), Detail: compactLine(detail, 240),
				FirstSeen: l.T, LastSeen: l.T}
			groups[key] = g
		}
		g.Count++
		if l.T.Before(g.FirstSeen) {
			g.FirstSeen = l.T
		}
		if l.T.After(g.LastSeen) {
			g.LastSeen = l.T
		}
		if c := str("correlation_id"); c != "" && len(g.CorrelationIDs) < 3 {
			g.CorrelationIDs = append(g.CorrelationIDs, c)
		}
	}
	out := make([]LogGroup, 0, len(groups))
	for _, g := range groups {
		g.FirstSeen, g.LastSeen = g.FirstSeen.In(a.Loc), g.LastSeen.In(a.Loc)
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool {
		if (out[i].Level == "error") != (out[j].Level == "error") {
			return out[i].Level == "error"
		}
		return out[i].Count > out[j].Count
	})
	if len(out) > 10 {
		out = out[:10]
	}
	return out, nil
}

func compactLine(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func round1(f float64) float64 { return math.Round(f*10) / 10 }
func round3(f float64) float64 { return math.Round(f*1000) / 1000 }
