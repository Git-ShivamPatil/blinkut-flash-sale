package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"
)

const secret = "whsec_aiopen_r2_test"

// The exact recipe from the brief, computed independently of Sign.
func briefSignature(t int64, body string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", t, body)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestVerify(t *testing.T) {
	now := time.Unix(1_766_400_000, 0)
	body := []byte(`{"type":"payment.succeeded","order_id":"o1"}`)
	good := fmt.Sprintf("t=%d,v1=%s", now.Unix(), briefSignature(now.Unix(), string(body)))

	cases := []struct {
		name   string
		header string
		body   []byte
		now    time.Time
		want   error
	}{
		{"valid", good, body, now, nil},
		{"valid with spaces and upper-case hex", fmt.Sprintf(" t=%d , v1=%s ", now.Unix(), upper(briefSignature(now.Unix(), string(body)))), body, now, nil},
		{"rotation: second v1 valid", fmt.Sprintf("t=%d,v1=%s,v1=%s", now.Unix(), "00ff", briefSignature(now.Unix(), string(body))), body, now, nil},
		{"Sign matches the brief", Sign(secret, now, body), body, now, nil},
		{"body changed", good, []byte(`{"type":"payment.succeeded","order_id":"o2"}`), now, ErrMismatch},
		{"one byte of whitespace added", good, append(append([]byte{}, body...), ' '), now, ErrMismatch},
		{"wrong secret", Sign("other", now, body), body, now, ErrMismatch},
		{"timestamp swapped", fmt.Sprintf("t=%d,v1=%s", now.Unix()+1, briefSignature(now.Unix(), string(body))), body, now, ErrMismatch},
		{"too old", good, body, now.Add(6 * time.Minute), ErrStale},
		{"from the future", good, body, now.Add(-6 * time.Minute), ErrStale},
		{"missing", "", body, now, ErrMissing},
		{"no v1", fmt.Sprintf("t=%d", now.Unix()), body, now, ErrMalformed},
		{"no t", "v1=abcd", body, now, ErrMalformed},
		{"t not a number", "t=abc,v1=abcd", body, now, ErrMalformed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := Verify(secret, c.header, c.body, c.now, DefaultTolerance)
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func upper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'a' && c <= 'f' {
			b[i] = c - 32
		}
	}
	return string(b)
}
