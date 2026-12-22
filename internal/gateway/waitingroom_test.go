package gateway

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Git-ShivamPatil/blinkut-flash-sale/internal/platform/rediskeys"
)

func testRoom(t *testing.T, rate, burst float64) (*WaitingRoom, string) {
	t.Helper()
	url := os.Getenv("TEST_REDIS_URL")
	if url == "" {
		t.Skip("TEST_REDIS_URL not set; skipping Redis test")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	t.Cleanup(func() { rdb.Close() })
	product := fmt.Sprintf("wr-test-%d", time.Now().UnixNano())
	rdb.SAdd(context.Background(), rediskeys.FlashProducts, product)
	t.Cleanup(func() { rdb.SRem(context.Background(), rediskeys.FlashProducts, product) })
	return NewWaitingRoom(rdb, rate, burst, time.Minute), product
}

// A brand-new room admits its first burst at once (a cold room used to
// queue its very first visitor), then queues the rest in arrival order.
func TestWaitingRoomColdStartAndOrder(t *testing.T) {
	wr, product := testRoom(t, 10, 5)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if a := wr.Admit(ctx, "s1", product, fmt.Sprintf("u%d", i)); !a.Admitted {
			t.Fatalf("visitor %d of a new room was queued: %+v", i, a)
		}
	}
	a6 := wr.Admit(ctx, "s1", product, "u6")
	a7 := wr.Admit(ctx, "s1", product, "u7")
	if a6.Admitted || a7.Admitted || a6.Position >= a7.Position || a6.RetryAfter < 1 {
		t.Fatalf("want u6 and u7 queued in order with Retry-After: %+v %+v", a6, a7)
	}
	// Retrying keeps the ticket (and the place).
	if again := wr.Admit(ctx, "s1", product, "u7"); again.Ticket != a7.Ticket {
		t.Fatalf("u7 lost its place: %+v then %+v", a7, again)
	}
	time.Sleep(300 * time.Millisecond) // 10/s: about 3 more admitted
	if a := wr.Admit(ctx, "s1", product, "u6"); !a.Admitted {
		t.Fatalf("u6 should be admitted after waiting: %+v", a)
	}
}

func TestWaitingRoomIgnoresNonFlashProducts(t *testing.T) {
	wr, _ := testRoom(t, 1, 1)
	for i := 0; i < 50; i++ {
		if a := wr.Admit(context.Background(), "s1", "not-flash", fmt.Sprintf("u%d", i)); !a.Admitted {
			t.Fatal("non-flash product queued")
		}
	}
}
