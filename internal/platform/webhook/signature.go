// Package webhook signs and verifies payment webhooks:
//
//	X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
//
// The signature covers the timestamp, so an attacker cannot replay an old
// body with a fresh time, and the tolerance window bounds replays of the
// whole header.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Header is the signature header name.
const Header = "X-Signature"

// DefaultTolerance is how far the signed time may be from now.
const DefaultTolerance = 5 * time.Minute

// Errors returned by Verify.
var (
	ErrMissing   = errors.New("missing signature header")
	ErrMalformed = errors.New("malformed signature header")
	ErrStale     = errors.New("signature timestamp outside the tolerance window")
	ErrMismatch  = errors.New("signature does not match")
)

// Sign returns the header value for body signed at time t.
func Sign(secret string, t time.Time, body []byte) string {
	ts := strconv.FormatInt(t.Unix(), 10)
	return "t=" + ts + ",v1=" + compute(secret, ts, body)
}

func compute(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks header against body. Several v1 entries are allowed (for
// secret rotation); one valid entry is enough. Comparison is constant-time.
func Verify(secret, header string, body []byte, now time.Time, tolerance time.Duration) error {
	if strings.TrimSpace(header) == "" {
		return ErrMissing
	}
	var ts string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "t":
			ts = strings.TrimSpace(v)
		case "v1":
			sigs = append(sigs, strings.ToLower(strings.TrimSpace(v)))
		}
	}
	if ts == "" || len(sigs) == 0 {
		return ErrMalformed
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrMalformed
	}
	if d := now.Sub(time.Unix(unix, 0)); d > tolerance || d < -tolerance {
		return ErrStale
	}
	want := []byte(compute(secret, ts, body))
	for _, s := range sigs {
		if hmac.Equal([]byte(s), want) {
			return nil
		}
	}
	return ErrMismatch
}
