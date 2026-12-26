package ops

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"
)

// fakeData serves empty Prometheus and Loki answers.
func fakeData(t *testing.T) (*Prom, *Loki) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v1/query_range"):
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"route":"POST /api/checkout"},"values":[[1766400000,"0"],[1766400060,"42"]]}]}}`)
		case strings.HasPrefix(r.URL.Path, "/api/v1/query"):
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		case strings.HasPrefix(r.URL.Path, "/loki/"):
			_, _ = io.WriteString(w, `{"status":"success","data":{"result":[]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return &Prom{Base: srv.URL, HTTP: srv.Client()}, &Loki{Base: srv.URL, HTTP: srv.Client()}
}

// The copilot's request to the Messages API carries the model, high effort,
// the server-side refusal fallback (and its beta), and our three tools; a
// tool call is executed and its result sent back; the final text is the
// answer and the tool call is listed as evidence.
func TestCopilotToolLoopAgainstStubAPI(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	var betas []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		bodies = append(bodies, body)
		betas = append(betas, r.Header.Get("anthropic-beta"))
		n := len(bodies)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_, _ = io.WriteString(w, `{"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5",
				"content":[{"type":"tool_use","id":"toolu_1","name":"query_metrics","input":{
					"promql":"sum(increase(http_requests_total{code=~\"5..\"}[1m]))",
					"start":"2026-12-24T20:00:00+05:30","end":"2026-12-24T20:06:00+05:30","step_seconds":60}}],
				"stop_reason":"tool_use","stop_sequence":null,"usage":{"input_tokens":100,"output_tokens":20}}`)
			return
		}
		_, _ = io.WriteString(w, `{"id":"msg_2","type":"message","role":"assistant","model":"claude-opus-5-5",
			"content":[{"type":"text","text":"Checkout errors spiked at 20:03 because inventory holds timed out."}],
			"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":200,"output_tokens":30}}`)
	}))
	defer api.Close()

	prom, loki := fakeData(t)
	ist, _ := time.LoadLocation("Asia/Kolkata")
	client := anthropic.NewClient(option.WithAPIKey("test-key"), option.WithBaseURL(api.URL), option.WithMaxRetries(0))
	c := &Copilot{Analyzer: &Analyzer{Prom: prom, Loki: loki, Loc: ist}, Client: &client, Model: "claude-opus-5-5"}

	ans := c.Ask(context.Background(), "why did checkout errors spike at 20:03?")
	if ans.Engine != "llm" || !strings.Contains(ans.Answer, "inventory holds timed out") {
		t.Fatalf("unexpected answer: %+v", ans)
	}
	if len(bodies) != 2 {
		t.Fatalf("want 2 API calls (tool use, then final), got %d", len(bodies))
	}
	first := bodies[0]
	if first["model"] != "claude-opus-5-5" || first["fallbacks"] != "default" {
		t.Fatalf("model/fallbacks wrong: %v %v", first["model"], first["fallbacks"])
	}
	if oc, _ := first["output_config"].(map[string]any); oc["effort"] != "high" {
		t.Fatalf("effort wrong: %v", first["output_config"])
	}
	if !strings.Contains(betas[0], "server-side-fallback-2026-07-01") {
		t.Fatalf("beta header missing: %q", betas[0])
	}
	var names []string
	for _, tl := range first["tools"].([]any) {
		names = append(names, tl.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "query_metrics,search_logs,incident_snapshot" {
		t.Fatalf("tools: %v", names)
	}
	// The second request must carry our tool result for toolu_1.
	msgs := bodies[1]["messages"].([]any)
	last := msgs[len(msgs)-1].(map[string]any)
	block := last["content"].([]any)[0].(map[string]any)
	if block["type"] != "tool_result" || block["tool_use_id"] != "toolu_1" {
		t.Fatalf("second request did not return the tool result: %v", last)
	}
	foundMetric := false
	for _, e := range ans.Evidence {
		if e.Kind == "metric" && strings.Contains(e.Query, "http_requests_total") {
			foundMetric = true
		}
	}
	if !foundMetric {
		t.Fatalf("tool call not recorded as evidence: %+v", ans.Evidence)
	}
}

// Without an API key, the rule-based analyzer answers.
func TestCopilotRulesFallback(t *testing.T) {
	prom, loki := fakeData(t)
	ist, _ := time.LoadLocation("Asia/Kolkata")
	c := NewCopilot(&Analyzer{Prom: prom, Loki: loki, Loc: ist}, "", "claude-opus-5-5")
	ans := c.Ask(context.Background(), "why did checkout errors spike at 20:03?")
	if ans.Engine != "rules" || !strings.Contains(ans.Answer, "no rise in errors") {
		t.Fatalf("unexpected: %+v", ans)
	}
}

type failingExplainer struct{}

func (failingExplainer) Engine() string { return "llm" }
func (failingExplainer) Explain(context.Context, string, Snapshot) (Explanation, error) {
	return Explanation{}, errors.New("model unavailable")
}

type cannedExplainer struct{ text string }

func (cannedExplainer) Engine() string { return "runbook" }
func (e cannedExplainer) Explain(context.Context, string, Snapshot) (Explanation, error) {
	return Explanation{Text: e.text}, nil
}

// Engines are tried in order and the first answer wins; a new engine is
// added by listing it, without touching Ask.
func TestCopilotTriesEnginesInOrder(t *testing.T) {
	prom, loki := fakeData(t)
	ist, _ := time.LoadLocation("Asia/Kolkata")
	c := &Copilot{Analyzer: &Analyzer{Prom: prom, Loki: loki, Loc: ist},
		Explainers: []Explainer{failingExplainer{}, cannedExplainer{text: "restart the payment worker"}, rulesExplainer{}}}
	ans := c.Ask(context.Background(), "why did checkout errors spike at 20:03?")
	if ans.Engine != "runbook" || ans.Answer != "restart the payment worker" {
		t.Fatalf("want the second engine's answer, got %+v", ans)
	}
}
