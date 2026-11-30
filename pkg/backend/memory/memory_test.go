package memory

import (
	"context"
	"testing"
	"time"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestSubscribeReplaysAndReceivesExactTopic(t *testing.T) {
	client := New(Config{Name: "memory", RetentionMinutes: 5})
	ctx := context.Background()
	if err := client.Publish(ctx, core.Event{ID: "old", Topic: "orders.created", Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}

	var received []string
	if err := client.Subscribe(ctx, "orders.created", func(_ context.Context, event core.Event) error {
		received = append(received, event.ID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(received) != 1 || received[0] != "old" {
		t.Fatalf("subscription replay = %v, want [old]", received)
	}
	if err := client.Publish(ctx, core.Event{ID: "different", Topic: "orders.updated", Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if err := client.Publish(ctx, core.Event{ID: "new", Topic: "orders.created", Timestamp: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if len(received) != 2 || received[1] != "new" {
		t.Fatalf("subscription deliveries = %v, want [old new]", received)
	}
}

func TestPublishPrunesExpiredEvents(t *testing.T) {
	client := New(Config{Name: "memory", RetentionMinutes: 1})
	ctx := context.Background()
	if err := client.Publish(ctx, core.Event{ID: "expired", Timestamp: time.Now().Add(-2 * time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err := client.Publish(ctx, core.Event{ID: "current", Timestamp: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := client.PendingEvents(); got != 1 {
		t.Fatalf("PendingEvents() = %d, want 1 after pruning", got)
	}
}
