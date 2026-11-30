package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/cyd01/eventgateway/pkg/core"
)

func TestSQLiteDeliveryQueueLeasesAndRetriesDurably(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deliveries.db")
	persistence, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	queue := persistence.(DeliveryQueue)
	ctx := context.Background()
	event := testQueuedEvent()
	if err := queue.EnqueueDelivery(ctx, "http", event); err != nil {
		t.Fatal(err)
	}
	if err := queue.EnqueueDelivery(ctx, "http", event); err != nil {
		t.Fatal(err)
	}

	first, err := queue.ClaimDelivery(ctx, "http", 5*time.Second)
	if err != nil || first == nil {
		t.Fatalf("ClaimDelivery() = %v, %v; want a job", first, err)
	}
	if first.Attempts != 1 || string(first.Event.Payload) != `{"n":9007199254740993}` {
		t.Fatalf("first claimed job = %#v; attempt or payload was not preserved", first)
	}
	if duplicate, err := queue.ClaimDelivery(ctx, "http", time.Second); err != nil || duplicate != nil {
		t.Fatalf("ClaimDelivery() while lease active = %v, %v; want no job", duplicate, err)
	}
	if err := queue.CompleteDelivery(ctx, first.ID, "stale-token"); err == nil {
		t.Fatal("CompleteDelivery() with stale token returned nil, want lease error")
	}

	nextAttempt := time.Now().Add(2 * time.Second)
	if err := queue.RetryDelivery(ctx, first.ID, first.LeaseToken, nextAttempt, "temporary error"); err != nil {
		t.Fatal(err)
	}
	if early, err := queue.ClaimDelivery(ctx, "http", time.Second); err != nil || early != nil {
		t.Fatalf("ClaimDelivery() before next attempt = %v, %v; want no job", early, err)
	}
	time.Sleep(time.Until(nextAttempt) + 10*time.Millisecond)

	if err := persistence.Close(); err != nil {
		t.Fatal(err)
	}
	persistence, err = OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	queue = persistence.(DeliveryQueue)
	second, err := queue.ClaimDelivery(ctx, "http", time.Second)
	if err != nil || second == nil {
		t.Fatalf("ClaimDelivery() after reopening = %v, %v; want the retried job", second, err)
	}
	if second.ID != first.ID || second.Attempts != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("second claimed job = %#v; want same job, incremented attempt, new token", second)
	}
	if err := queue.CompleteDelivery(ctx, second.ID, second.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if remaining, err := queue.ClaimDelivery(ctx, "http", time.Second); err != nil || remaining != nil {
		t.Fatalf("ClaimDelivery() after completion = %v, %v; want no job", remaining, err)
	}
}

func TestRedisDeliveryQueueLeasesAndRetries(t *testing.T) {
	server := miniredis.RunT(t)
	persistence, err := OpenRedis("redis://" + server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	queue := persistence.(DeliveryQueue)
	ctx := context.Background()
	event := testQueuedEvent()
	if err := queue.EnqueueDelivery(ctx, "http", event); err != nil {
		t.Fatal(err)
	}
	if err := queue.EnqueueDelivery(ctx, "http", event); err != nil {
		t.Fatal(err)
	}

	first, err := queue.ClaimDelivery(ctx, "http", time.Second)
	if err != nil || first == nil {
		t.Fatalf("ClaimDelivery() = %v, %v; want a job", first, err)
	}
	if first.Attempts != 1 || string(first.Event.Payload) != `{"n":9007199254740993}` {
		t.Fatalf("claimed job = %#v; attempt or payload was not preserved", first)
	}
	if err := queue.RetryDelivery(ctx, first.ID, first.LeaseToken, time.Now().Add(30*time.Millisecond), "temporary error"); err != nil {
		t.Fatal(err)
	}
	if early, err := queue.ClaimDelivery(ctx, "http", time.Second); err != nil || early != nil {
		t.Fatalf("ClaimDelivery() before next attempt = %v, %v; want no job", early, err)
	}
	time.Sleep(40 * time.Millisecond)
	second, err := queue.ClaimDelivery(ctx, "http", time.Second)
	if err != nil || second == nil {
		t.Fatalf("ClaimDelivery() after retry delay = %v, %v; want a job", second, err)
	}
	if second.ID != first.ID || second.Attempts != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("second claimed job = %#v; want same job, incremented attempt, new token", second)
	}
	if err := queue.CompleteDelivery(ctx, second.ID, second.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if remaining, err := queue.ClaimDelivery(ctx, "http", time.Second); err != nil || remaining != nil {
		t.Fatalf("ClaimDelivery() after completion = %v, %v; want no job", remaining, err)
	}
}

func testQueuedEvent() core.Event {
	return core.Event{
		ID: "queue-test-event", Topic: "orders.created", Timestamp: time.Now().UTC(),
		Payload: json.RawMessage(`{"n":9007199254740993}`),
	}
}
