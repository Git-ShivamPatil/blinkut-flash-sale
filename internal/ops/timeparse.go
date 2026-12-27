package ops

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	clockRe = regexp.MustCompile(`(?i)\b([01]?\d|2[0-3])[:.]([0-5]\d)(?::([0-5]\d))?\s*(am|pm)?\b`)
	dateRe  = regexp.MustCompile(`\b(\d{4})-(\d{2})-(\d{2})\b`)
	isoRe   = regexp.MustCompile(`\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?(\.\d+)?(Z|[+-]\d{2}:?\d{2})\b`)
	agoRe   = regexp.MustCompile(`(?i)\b(?:last|past)\s+(\d+)\s*(minute|min|hour|hr)s?\b`)
)

// ResolveTime finds the moment a question asks about. A bare clock time
// ("20:03", "8:03 pm") means today in loc; if that is still in the future it
// means yesterday. A date (YYYY-MM-DD), "yesterday", an RFC 3339 timestamp or
// "in the last N minutes" are understood too. Without any, it is now.
func ResolveTime(question string, now time.Time, loc *time.Location) (time.Time, string) {
	now = now.In(loc)
	if m := isoRe.FindString(question); m != "" {
		if t, err := time.Parse(time.RFC3339, normalizeOffset(m)); err == nil {
			return t.In(loc), "timestamp in the question"
		}
	}
	if m := agoRe.FindStringSubmatch(question); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := time.Minute
		if strings.HasPrefix(strings.ToLower(m[2]), "h") {
			unit = time.Hour
		}
		return now.Add(-time.Duration(n) * unit / 2), "middle of the last " + m[1] + " " + m[2] + "s"
	}
	m := clockRe.FindStringSubmatch(question)
	if m == nil {
		return now, "now (no time in the question)"
	}
	h, _ := strconv.Atoi(m[1])
	mi, _ := strconv.Atoi(m[2])
	s := 0
	if m[3] != "" {
		s, _ = strconv.Atoi(m[3])
	}
	switch strings.ToLower(m[4]) {
	case "pm":
		if h < 12 {
			h += 12
		}
	case "am":
		if h == 12 {
			h = 0
		}
	}
	y, mo, d := now.Date()
	how := "today"
	if dm := dateRe.FindStringSubmatch(question); dm != nil {
		yy, _ := strconv.Atoi(dm[1])
		mm, _ := strconv.Atoi(dm[2])
		dd, _ := strconv.Atoi(dm[3])
		y, mo, d, how = yy, time.Month(mm), dd, "the date in the question"
	} else if strings.Contains(strings.ToLower(question), "yesterday") {
		y, mo, d = now.AddDate(0, 0, -1).Date()
		how = "yesterday"
	}
	t := time.Date(y, mo, d, h, mi, s, 0, loc)
	if how == "today" && t.After(now) {
		t = t.AddDate(0, 0, -1)
		how = "the most recent " + t.Format("15:04") + " (yesterday)"
	}
	return t, how
}

// maxSpan bounds "the last N hours" so one question cannot ask Prometheus
// and Loki for weeks of data.
const maxSpan = 24 * time.Hour

// ResolveFocus is ResolveTime plus the window to examine. "The last N
// minutes" means that whole span, up to now; any other moment gets the
// default five minutes around it.
func ResolveFocus(question string, now time.Time, loc *time.Location) (time.Time, string, Window) {
	at, how := ResolveTime(question, now, loc)
	if isoRe.FindString(question) == "" {
		if m := agoRe.FindStringSubmatch(question); m != nil {
			n, _ := strconv.Atoi(m[1])
			unit := time.Minute
			if strings.HasPrefix(strings.ToLower(m[2]), "h") {
				unit = time.Hour
			}
			if span := time.Duration(n) * unit; span > 0 {
				span = min(span, maxSpan)
				end := now.In(loc)
				return end.Add(-span / 2), "the last " + m[1] + " " + m[2] + "s", Window{Start: end.Add(-span), End: end}
			}
		}
	}
	return at, how, DefaultFocus(at)
}

func normalizeOffset(s string) string {
	// Accept +0530 as well as +05:30.
	if n := len(s); n > 5 && (s[n-5] == '+' || s[n-5] == '-') && !strings.Contains(s[n-5:], ":") {
		return s[:n-2] + ":" + s[n-2:]
	}
	return s
}
