// Command dlq-replay lists dead letters and re-publishes them to the topic
// they came from, once the cause of the failure is fixed.
//
//	dlq-replay -topic order.events.v1.dlq -list
//	dlq-replay -topic order.events.v1.dlq -group notification-worker
//	dlq-replay -topic order.events.v1.dlq -group notification-worker -dry-run
//
// Replaying is safe: every consumer is idempotent, so groups that had
// already processed the event skip it. Each dead letter is replayed once per
// target group: progress is stored in the consumer group
// "dlq-replayer.<group>".
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func main() {
	brokers := flag.String("brokers", envOr("KAFKA_BROKERS", "localhost:19092"), "Kafka/Redpanda brokers")
	topic := flag.String("topic", "", "dead-letter topic, for example order.events.v1.dlq")
	group := flag.String("group", "", "only dead letters from this consumer group")
	list := flag.Bool("list", false, "print dead letters and exit")
	dry := flag.Bool("dry-run", false, "show what would be replayed")
	limit := flag.Int("limit", 1000, "maximum records to handle")
	flag.Parse()
	if *topic == "" || !strings.HasSuffix(*topic, ".dlq") {
		fmt.Fprintln(os.Stderr, "-topic must be a .dlq topic")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if *list {
		if err := listDeadLetters(ctx, *brokers, *topic, *limit); err != nil {
			fmt.Fprintln(os.Stderr, "list:", err)
			os.Exit(1)
		}
		return
	}
	if *group == "" {
		fmt.Fprintln(os.Stderr, "-group is required to replay (dead letters belong to one consumer group)")
		os.Exit(2)
	}
	n, err := replay(ctx, *brokers, *topic, *group, *limit, *dry)
	if err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
	verb := "replayed"
	if *dry {
		verb = "would replay"
	}
	fmt.Printf("%s %d dead letter(s) from %s for group %s\n", verb, n, *topic, *group)
}

// endOffsets returns the current end of every partition, so a run stops at
// the records that existed when it started.
func endOffsets(ctx context.Context, cl *kgo.Client, topic string) (map[int32]int64, error) {
	ends, err := kadm.NewClient(cl).ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out, nil
}

func done(pos, ends map[int32]int64) bool {
	for p, end := range ends {
		if pos[p] < end {
			return false
		}
	}
	return true
}

func listDeadLetters(ctx context.Context, brokers, topic string, limit int) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer cl.Close()
	ends, err := endOffsets(ctx, cl, topic)
	if err != nil {
		return err
	}
	pos := map[int32]int64{}
	count := 0
	for !done(pos, ends) && count < limit {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		fetches.EachRecord(func(r *kgo.Record) {
			pos[r.Partition] = r.Offset + 1
			count++
			fmt.Printf("%s  group=%s  type=%s  event=%s  attempts=%s\n    from %s[%s]@%s: %s\n",
				header(r, "dlq.failed_at"), header(r, "dlq.consumer_group"), header(r, "event_type"),
				header(r, "event_id"), header(r, "dlq.attempts"), header(r, "dlq.original_topic"),
				header(r, "dlq.original_partition"), header(r, "dlq.original_offset"), header(r, "dlq.error"))
		})
	}
	fmt.Printf("%d dead letter(s) in %s\n", count, topic)
	return nil
}

func replay(ctx context.Context, brokers, topic, group string, limit int, dry bool) (int, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup("dlq-replayer."+group), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(),
		kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	ends, err := endOffsets(ctx, cl, topic)
	if err != nil {
		return 0, err
	}
	committed, err := kadm.NewClient(cl).FetchOffsets(ctx, "dlq-replayer."+group)
	pos := map[int32]int64{}
	if err == nil {
		committed.Each(func(o kadm.OffsetResponse) {
			if o.Topic == topic {
				pos[o.Partition] = o.At
			}
		})
	}
	replayed := 0
	for !done(pos, ends) && replayed < limit {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return replayed, err
		}
		var out []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			pos[r.Partition] = r.Offset + 1
			if header(r, "dlq.consumer_group") != group {
				return
			}
			target := header(r, "dlq.original_topic")
			var hs []kgo.RecordHeader
			for _, h := range r.Headers {
				if !strings.HasPrefix(h.Key, "dlq.") {
					hs = append(hs, h)
				}
			}
			hs = append(hs, kgo.RecordHeader{Key: "replayed_from", Value: []byte(fmt.Sprintf("%s@%d", topic, r.Offset))})
			out = append(out, &kgo.Record{Topic: target, Key: r.Key, Value: r.Value, Headers: hs})
			fmt.Printf("replay %s event=%s -> %s\n", header(r, "event_type"), header(r, "event_id"), target)
		})
		if dry {
			replayed += len(out)
			continue
		}
		if len(out) > 0 {
			if err := cl.ProduceSync(ctx, out...).FirstErr(); err != nil {
				return replayed, err
			}
			replayed += len(out)
		}
		if err := cl.CommitUncommittedOffsets(ctx); err != nil {
			return replayed, err
		}
	}
	return replayed, nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
