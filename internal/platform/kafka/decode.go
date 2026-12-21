package kafka

import (
	"encoding/json"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/events"
)

// Decode parses a record value into an envelope and checks the fields every
// consumer relies on.
func Decode(rec *kgo.Record) (events.Envelope, error) {
	var env events.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		return env, fmt.Errorf("%w: %v", ErrPermanent, err)
	}
	if env.EventID == "" || env.EventType == "" {
		return env, fmt.Errorf("%w: event_id and event_type are required", ErrPermanent)
	}
	return env, nil
}
