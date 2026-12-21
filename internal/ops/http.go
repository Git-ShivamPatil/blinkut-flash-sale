package ops

import (
	"context"
	_ "embed"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/auth"
	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/httpx"
)

//go:embed copilot.html
var copilotPage []byte

// Routes registers the copilot API, its small web page and the MCP server.
func (c *Copilot) Routes(mux *http.ServeMux, svcAuth *auth.Services) {
	fromGateway := svcAuth.Require("gateway")
	mux.Handle("POST /api/ops/ask", fromGateway(http.HandlerFunc(c.handleAsk)))
	mux.Handle("GET /api/ops/snapshot", fromGateway(http.HandlerFunc(c.handleSnapshot)))
	mux.Handle("GET /api/ops/", fromGateway(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(copilotPage)
	})))
	// Stateless streamable HTTP with JSON responses needs only POST.
	mux.Handle("POST /api/ops/mcp", fromGateway(c.MCPHandler()))
}

// limiter keeps model calls to a few per minute; above that the copilot
// answers with the rule-based analyzer.
type limiter struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
	rate   float64 // per second
	burst  float64
}

func (l *limiter) allow() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.last.IsZero() {
		l.tokens, l.last = l.burst, now
	}
	l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
	if l.tokens >= 1 {
		l.tokens--
		return true
	}
	return false
}

var modelBudget = &limiter{rate: 10.0 / 60, burst: 5}

func (c *Copilot) ask(ctx context.Context, q string) Answer {
	if c.Client != nil && !modelBudget.allow() {
		rulesOnly := *c
		rulesOnly.Client = nil
		ans := rulesOnly.Ask(ctx, q)
		ans.Answer += "\n\n(Answered by the rule-based analyzer: the AI model's per-minute budget is used up.)"
		return ans
	}
	return c.Ask(ctx, q)
}

func (c *Copilot) handleAsk(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Question        string `json:"question"`
		IncludeSnapshot bool   `json:"include_snapshot"`
	}
	if err := httpx.DecodeJSON(r, &req, 8<<10); err != nil || strings.TrimSpace(req.Question) == "" || len(req.Question) > 1000 {
		httpx.Err(w, r, http.StatusBadRequest, "INVALID_REQUEST", "question is required (at most 1000 characters)")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 100*time.Second)
	defer cancel()
	ans := c.ask(ctx, req.Question)
	if !req.IncludeSnapshot {
		ans.Snapshot = nil
	}
	httpx.WriteJSON(w, http.StatusOK, ans)
}

func (c *Copilot) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("at")
	at, how := ResolveTime(q, time.Now(), c.Analyzer.Loc)
	if t, err := time.Parse(time.RFC3339, q); err == nil {
		at, how = t, "at parameter"
	}
	httpx.WriteJSON(w, http.StatusOK, c.Analyzer.Snapshot(r.Context(), at, how))
}

// MCP tool inputs and outputs.
type mcpExplainIn struct {
	Question string `json:"question" jsonschema:"the question, for example: why did checkout errors spike at 20:03?"`
}
type mcpSnapshotIn struct {
	At string `json:"at" jsonschema:"an RFC 3339 time, or a clock time such as 20:03 (today, Asia/Kolkata)"`
}
type mcpMetricsIn struct {
	PromQL      string `json:"promql" jsonschema:"PromQL expression"`
	Start       string `json:"start" jsonschema:"RFC 3339 start time"`
	End         string `json:"end" jsonschema:"RFC 3339 end time"`
	StepSeconds int    `json:"step_seconds,omitempty" jsonschema:"resolution in seconds, default 60"`
}
type mcpLogsIn struct {
	LogQL string `json:"logql" jsonschema:"LogQL query, for example {project=\"blinkut\", service=\"checkout\", level=\"error\"}"`
	Start string `json:"start" jsonschema:"RFC 3339 start time"`
	End   string `json:"end" jsonschema:"RFC 3339 end time"`
	Limit int    `json:"limit,omitempty" jsonschema:"maximum lines, default 50, at most 200"`
}
type mcpText struct {
	Text string `json:"text"`
}

// MCPHandler serves the copilot's tools over MCP (streamable HTTP,
// stateless), so any MCP client (Claude Desktop, Claude Code, an IDE) can
// investigate incidents with the same data.
func (c *Copilot) MCPHandler() http.Handler {
	server := mcp.NewServer(&mcp.Implementation{Name: "blinkut-ops", Title: "Blinkut ops copilot", Version: "1.0.0"}, nil)

	mcp.AddTool(server, &mcp.Tool{Name: "explain_incident",
		Description: "Answer an operations question about the Blinkut platform, such as why checkout errors spiked at a given time. Returns the explanation with evidence."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in mcpExplainIn) (*mcp.CallToolResult, mcpText, error) {
			ans := c.ask(ctx, in.Question)
			return nil, mcpText{Text: ans.Answer}, nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "incident_snapshot",
		Description: "Metrics that changed, grouped error logs, a per-minute timeline and chaos markers around one moment (focus window vs the 15 minutes before)."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in mcpSnapshotIn) (*mcp.CallToolResult, Snapshot, error) {
			at, how := ResolveTime(in.At, time.Now(), c.Analyzer.Loc)
			if t, err := time.Parse(time.RFC3339, in.At); err == nil {
				at, how = t, "at parameter"
			}
			return nil, c.Analyzer.Snapshot(ctx, at, how), nil
		})
	mcp.AddTool(server, &mcp.Tool{Name: "query_metrics",
		Description: "Run a Prometheus range query over the platform's metrics (RED metrics per service and route, saga, outbox, consumer and gateway metrics)."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in mcpMetricsIn) (*mcp.CallToolResult, mcpText, error) {
			out, err := c.Analyzer.MetricsTool(ctx, in.PromQL, in.Start, in.End, in.StepSeconds)
			return nil, mcpText{Text: out}, err
		})
	mcp.AddTool(server, &mcp.Tool{Name: "search_logs",
		Description: "Search the structured JSON logs of every service (Loki). Lines carry correlation_id, so one request can be followed across services."},
		func(ctx context.Context, _ *mcp.CallToolRequest, in mcpLogsIn) (*mcp.CallToolResult, mcpText, error) {
			out, err := c.Analyzer.LogsTool(ctx, in.LogQL, in.Start, in.End, in.Limit)
			return nil, mcpText{Text: out}, err
		})

	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
}
