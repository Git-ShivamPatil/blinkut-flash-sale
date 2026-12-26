package notification

import (
	"context"
	"errors"
	"testing"
)

type recordingSender struct{ got []Message }

func (r *recordingSender) Send(_ context.Context, m Message) error {
	r.got = append(r.got, m)
	return nil
}

func TestFlakySenderFailsTheConfiguredShareAndPassesTheRest(t *testing.T) {
	inner := &recordingSender{}
	rolls := []float64{0.05, 0.5, 0.2, 0.9}
	i := 0
	s := FlakySender{Next: inner, FailRate: func() float64 { return 0.25 }, roll: func() float64 { i++; return rolls[i-1] }}
	var failed int
	for range rolls {
		if err := s.Send(context.Background(), Message{OrderID: "o1", Kind: "order_confirmed"}); err != nil {
			failed++
		}
	}
	if failed != 2 || len(inner.got) != 2 {
		t.Fatalf("failed %d, delivered %d; want 2 and 2 (rolls under 0.25 fail)", failed, len(inner.got))
	}
}

func TestFlakySenderWithoutARateIsTransparent(t *testing.T) {
	inner := &recordingSender{}
	s := FlakySender{Next: inner}
	if err := s.Send(context.Background(), Message{OrderID: "o1"}); err != nil || len(inner.got) != 1 {
		t.Fatalf("err %v, delivered %d", err, len(inner.got))
	}
}

// Any Sender can stand in for another: the worker only relies on "nil means
// on its way, an error means try again".
func TestSendersShareOneContract(t *testing.T) {
	for name, s := range map[string]Sender{
		"log":           LogSender{Channel: "push"},
		"flaky, rate 0": FlakySender{Next: LogSender{}, FailRate: func() float64 { return 0 }},
		"flaky, rate 1": FlakySender{Next: LogSender{}, FailRate: func() float64 { return 1 }},
	} {
		err := s.Send(context.Background(), Message{OrderID: "o1", Kind: "order_confirmed", Text: "hi"})
		if name == "flaky, rate 1" {
			if err == nil || errors.Is(err, context.Canceled) {
				t.Fatalf("%s: want an injected failure, got %v", name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}
