// Package ops is the AI ops copilot: it answers questions such as "why did
// checkout errors spike at 20:03?" from Prometheus metrics and Loki logs.
// A deterministic analyzer always runs; when an Anthropic API key is set,
// Claude reads the analyzer's snapshot, drills down with the same query
// tools, and writes the explanation. The tools are also served over MCP.
package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"
)

// Prom is a minimal Prometheus HTTP API client.
type Prom struct {
	Base string
	HTTP *http.Client
}

// Sample is one labelled value of an instant query.
type Sample struct {
	Labels map[string]string `json:"labels"`
	Value  float64           `json:"value"`
}

// Point is one value of a range query.
type Point struct {
	T time.Time `json:"t"`
	V float64   `json:"v"`
}

// Series is one labelled range-query result.
type Series struct {
	Labels map[string]string `json:"labels"`
	Points []Point           `json:"points"`
}

type promResponse struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string            `json:"resultType"`
		Result     []json.RawMessage `json:"result"`
	} `json:"data"`
}

func (p *Prom) get(ctx context.Context, path string, q url.Values) (promResponse, error) {
	var out promResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Base+path+"?"+q.Encode(), nil)
	if err != nil {
		return out, err
	}
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, fmt.Errorf("prometheus: %w", err)
	}
	if out.Status != "success" {
		return out, fmt.Errorf("prometheus: %s", out.Error)
	}
	return out, nil
}

func parseValue(v []any) (time.Time, float64) {
	if len(v) != 2 {
		return time.Time{}, 0
	}
	ts, _ := v[0].(float64)
	s, _ := v[1].(string)
	f, _ := strconv.ParseFloat(s, 64)
	return time.Unix(0, int64(ts*1e9)), f
}

// Query runs an instant query at time at.
func (p *Prom) Query(ctx context.Context, q string, at time.Time) ([]Sample, error) {
	r, err := p.get(ctx, "/api/v1/query", url.Values{"query": {q}, "time": {strconv.FormatInt(at.Unix(), 10)}})
	if err != nil {
		return nil, err
	}
	var out []Sample
	for _, raw := range r.Data.Result {
		var item struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		_, v := parseValue(item.Value)
		out = append(out, Sample{Labels: item.Metric, Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Value > out[j].Value })
	return out, nil
}

// QueryRange runs a range query.
func (p *Prom) QueryRange(ctx context.Context, q string, start, end time.Time, step time.Duration) ([]Series, error) {
	r, err := p.get(ctx, "/api/v1/query_range", url.Values{
		"query": {q},
		"start": {strconv.FormatInt(start.Unix(), 10)},
		"end":   {strconv.FormatInt(end.Unix(), 10)},
		"step":  {strconv.Itoa(int(step.Seconds()))},
	})
	if err != nil {
		return nil, err
	}
	var out []Series
	for _, raw := range r.Data.Result {
		var item struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		}
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		s := Series{Labels: item.Metric}
		for _, v := range item.Values {
			t, f := parseValue(v)
			s.Points = append(s.Points, Point{T: t, V: f})
		}
		out = append(out, s)
	}
	return out, nil
}

// Loki is a minimal Loki HTTP API client.
type Loki struct {
	Base string
	HTTP *http.Client
}

// LogLine is one log entry.
type LogLine struct {
	T      time.Time         `json:"t"`
	Labels map[string]string `json:"labels"`
	Line   string            `json:"line"`
}

// QueryRange returns up to limit log lines for a LogQL query, newest first.
func (l *Loki) QueryRange(ctx context.Context, q string, start, end time.Time, limit int) ([]LogLine, error) {
	v := url.Values{
		"query":     {q},
		"start":     {strconv.FormatInt(start.UnixNano(), 10)},
		"end":       {strconv.FormatInt(end.UnixNano(), 10)},
		"limit":     {strconv.Itoa(limit)},
		"direction": {"backward"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.Base+"/loki/api/v1/query_range?"+v.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := l.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var body struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
				Values [][2]string       `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("loki: %w (HTTP %d)", err, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("loki: HTTP %d", resp.StatusCode)
	}
	var out []LogLine
	for _, s := range body.Data.Result {
		for _, v := range s.Values {
			ns, _ := strconv.ParseInt(v[0], 10, 64)
			out = append(out, LogLine{T: time.Unix(0, ns), Labels: s.Stream, Line: v[1]})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].T.After(out[j].T) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
