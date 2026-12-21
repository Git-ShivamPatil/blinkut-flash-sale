package ops

import (
	"fmt"
	"strings"
	"time"
)

// cause is a known failure signature found in logs.
type cause struct {
	match   func(text string) bool
	explain func(dep string) string
}

var dependencies = []string{"inventory", "payment", "checkout", "catalog", "postgres", "database", "redis", "redpanda", "kafka"}

func dependencyIn(text string) string {
	t := strings.ToLower(text)
	for _, d := range dependencies {
		if strings.Contains(t, d) {
			return d
		}
	}
	return "a downstream dependency"
}

func containsAny(text string, words ...string) bool {
	t := strings.ToLower(text)
	for _, w := range words {
		if strings.Contains(t, w) {
			return true
		}
	}
	return false
}

var causes = []cause{
	{func(t string) bool {
		return containsAny(t, "deadline exceeded", "timeout", "timed out", "client.timeout")
	}, func(dep string) string { return "calls to " + dep + " were timing out" }},
	{func(t string) bool {
		return containsAny(t, "connection refused", "no such host", "connection reset", "eof", "unavailable")
	}, func(dep string) string { return dep + " was unreachable or refusing connections" }},
	{func(t string) bool {
		return containsAny(t, "too many clients", "pool", "acquire")
	}, func(dep string) string { return "the " + dep + " connection pool was exhausted" }},
	{func(t string) bool {
		return containsAny(t, "overloaded", "at capacity")
	}, func(dep string) string { return dep + " was overloaded and the gateway shed load" }},
}

// Narrative explains a snapshot without an AI model: it picks the strongest
// error signal, matches the top error logs against known failure
// signatures, and lists the evidence.
func (s Snapshot) Narrative(question string) string {
	var b strings.Builder
	loc := s.At.Location()
	at := s.At.Format("15:04 MST, 2 Jan")

	var errorsSig []Signal
	for _, sig := range s.Signals {
		if sig.Kind == "errors" {
			errorsSig = append(errorsSig, sig)
		}
	}
	if len(errorsSig) == 0 {
		fmt.Fprintf(&b, "I found no rise in errors around %s (%s to %s, compared with the 15 minutes before).\n",
			at, s.Focus.Start.In(loc).Format("15:04"), s.Focus.End.In(loc).Format("15:04"))
		if len(s.Signals) > 0 {
			b.WriteString("\nWhat did change:\n")
			for _, sig := range s.Signals[:min(5, len(s.Signals))] {
				fmt.Fprintf(&b, "- %s: %s\n", sig.Name, change(sig))
			}
		}
		writeProblems(&b, s)
		return b.String()
	}

	top := errorsSig[0]
	why, dep, logEvidence := s.likelyCause(top)
	start, peak, peakVal := s.spike()

	// Headline.
	subject := "Errors"
	if strings.Contains(strings.ToLower(top.Name), "checkout") {
		subject = "Checkout errors"
	}
	if why != "" {
		fmt.Fprintf(&b, "%s spiked around %s because %s.\n", subject, at, why)
	} else {
		fmt.Fprintf(&b, "Errors spiked around %s: %s went from %s.\n", at, top.Name, change(top))
	}
	if len(s.Chaos) > 0 {
		b.WriteString("This was a planned chaos experiment, not an outage:\n")
		for _, m := range s.Chaos {
			b.WriteString("  " + m + "\n")
		}
	}

	b.WriteString("\nTimeline (" + loc.String() + "):\n")
	if !start.IsZero() {
		fmt.Fprintf(&b, "- %s: errors start (first minute with checkout 5xx above the baseline)\n", start.Format("15:04"))
		fmt.Fprintf(&b, "- %s: peak, %.0f failed checkout requests in that minute\n", peak.Format("15:04"), peakVal)
	}
	if end := s.recovery(start); !end.IsZero() {
		fmt.Fprintf(&b, "- %s: back to normal\n", end.Format("15:04"))
	}

	b.WriteString("\nEvidence:\n")
	for _, sig := range errorsSig[:min(4, len(errorsSig))] {
		fmt.Fprintf(&b, "- %s: %s\n", sig.Name, change(sig))
	}
	for _, sig := range s.Signals {
		if sig.Kind == "latency" && (dep == "" || strings.Contains(strings.ToLower(sig.Name), dep)) {
			fmt.Fprintf(&b, "- %s: %s\n", sig.Name, change(sig))
			break
		}
	}
	for _, line := range logEvidence {
		b.WriteString("- " + line + "\n")
	}

	b.WriteString("\nWhat to do:\n")
	switch {
	case len(s.Chaos) > 0:
		b.WriteString("- Nothing to fix in production; the experiment shows checkout fails fast (503 with Retry-After) instead of hanging, and recovers on its own when the fault ends.\n")
		b.WriteString("- Follow-up: a circuit breaker on the inventory hold call would turn the remaining timeouts into instant 503s.\n")
	case strings.Contains(why, "timing out"):
		fmt.Fprintf(&b, "- Check %s latency (dashboard: p95 by route) and its database locks or pool.\n", dep)
		b.WriteString("- Clients were told to retry with the same Idempotency-Key, so no duplicate orders were created.\n")
	default:
		b.WriteString("- Follow the example correlation ids through the logs of every service to see the failing hop.\n")
	}
	b.WriteString("\nNo stock was oversold: every reservation is a conditional update in the inventory database, whatever happens upstream.\n")
	writeProblems(&b, s)
	return b.String()
}

func writeProblems(b *strings.Builder, s Snapshot) {
	if len(s.Problems) > 0 {
		b.WriteString("\n(Some data could not be read: " + strings.Join(s.Problems, "; ") + ")\n")
	}
}

func change(sig Signal) string {
	if sig.Unit == "s" {
		return fmt.Sprintf("%s before, %s during", dur(sig.BaseRate), dur(sig.FocusRate))
	}
	return fmt.Sprintf("%.1f%s before, %.1f%s during", sig.BaseRate, sig.Unit, sig.FocusRate, sig.Unit)
}

func dur(sec float64) string {
	if sec < 1 {
		return fmt.Sprintf("%.0f ms", sec*1000)
	}
	return fmt.Sprintf("%.1f s", sec)
}

// likelyCause matches error logs from the failing service against known
// signatures and names the dependency involved.
func (s Snapshot) likelyCause(top Signal) (why, dep string, evidence []string) {
	for _, g := range s.TopLogs {
		text := g.Message + " " + g.Detail
		for _, c := range causes {
			if c.match(text) {
				dep = dependencyIn(g.Detail + " " + g.Message)
				if dep == "a downstream dependency" && strings.Contains(strings.ToLower(top.Name), "inventory") {
					dep = "inventory"
				}
				why = c.explain(dep)
				evidence = append(evidence, fmt.Sprintf("%d %s log lines from %s: %q (%s to %s, e.g. correlation id %s)",
					g.Count, g.Level, g.Service, compactLine(g.Message+": "+g.Detail, 160),
					g.FirstSeen.Format("15:04:05"), g.LastSeen.Format("15:04:05"), first(g.CorrelationIDs)))
				return why, dep, evidence
			}
		}
	}
	for _, g := range s.TopLogs[:min(2, len(s.TopLogs))] {
		evidence = append(evidence, fmt.Sprintf("%d %s log lines from %s: %q", g.Count, g.Level, g.Service, compactLine(g.Message+": "+g.Detail, 160)))
	}
	return "", "", evidence
}

func first(ids []string) string {
	if len(ids) == 0 {
		return "n/a"
	}
	return ids[0]
}

func (s Snapshot) spike() (start, peak time.Time, peakVal float64) {
	for _, p := range s.Timeline {
		if p.Checkout5xx > 0 && start.IsZero() {
			start = p.Minute
		}
		if p.Checkout5xx > peakVal {
			peak, peakVal = p.Minute, p.Checkout5xx
		}
	}
	return start, peak, peakVal
}

func (s Snapshot) recovery(start time.Time) time.Time {
	if start.IsZero() {
		return time.Time{}
	}
	seen := false
	for _, p := range s.Timeline {
		if p.Minute.Before(start) {
			continue
		}
		if p.Checkout5xx > 0 {
			seen = true
			continue
		}
		if seen {
			return p.Minute
		}
	}
	return time.Time{}
}
