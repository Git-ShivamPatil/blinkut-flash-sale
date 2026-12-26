package notification

import (
	"context"
	"fmt"
	"math/rand/v2"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/logx"
)

// Message is one notification for one customer.
type Message struct {
	OrderID string
	Kind    string // order_confirmed, order_cancelled, refund_started
	UserID  string
	Text    string
}

// Sender delivers a message. The worker decides what to send and makes sure
// it is sent at most once; a Sender only knows how. Adding SMS, email or a
// real push provider means writing a new Sender, not changing the worker
// (open for extension, closed for modification). Every Sender must honour
// the same contract, so any of them can stand in for another: return nil
// only once the message is on its way, and an error otherwise, so the
// worker retries it.
type Sender interface {
	Send(ctx context.Context, m Message) error
}

// LogSender "delivers" by writing a structured log line: the demo channel.
type LogSender struct {
	Channel string // shown in the log, for example "push"
}

// Send writes the message to the log.
func (s LogSender) Send(ctx context.Context, m Message) error {
	logx.From(ctx).Info("notification sent", "channel", s.Channel, "order_id", m.OrderID, "kind", m.Kind, "user_id", m.UserID, "text", m.Text)
	return nil
}

// FlakySender fails a share of sends before passing the rest to Next. It is
// a decorator for chaos drills and dead-letter demos: wrapped around any
// Sender, it changes nothing else about it.
type FlakySender struct {
	Next     Sender
	FailRate func() float64 // read on every send, so a drill can change it live
	roll     func() float64 // random source; tests replace it
}

// Send fails with the configured probability, else delegates.
func (s FlakySender) Send(ctx context.Context, m Message) error {
	roll := s.roll
	if roll == nil {
		roll = rand.Float64
	}
	if s.FailRate != nil {
		if rate := s.FailRate(); rate > 0 && roll() < rate {
			return fmt.Errorf("notification provider unavailable (injected)")
		}
	}
	return s.Next.Send(ctx, m)
}
