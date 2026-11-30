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

func TestSQLiteStorePersistsFiltersAndDeduplicatesEvents(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()

	events := []core.Event{
		{ID: "old", Topic: "orders.created", Timestamp: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), Payload: json.RawMessage(`{"n":1}`)},
		{ID: "new", Topic: "orders.created", Timestamp: time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC), Payload: json.RawMessage(`{"n":2}`)},
		{ID: "other", Topic: "orders.updated", Timestamp: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC), Payload: json.RawMessage(`{"n":3}`)},
	}
	for _, event := range events {
		if err := store.SaveEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SaveEvent(ctx, core.Event{ID: "new", Topic: "ignored", Timestamp: time.Now()}); err != nil {
		t.Fatal(err)
	}

	exists, err := store.HasEvent(ctx, "new")
	if err != nil || !exists {
		t.Fatalf("HasEvent(new) = %v, %v; want true, nil", exists, err)
	}
	exists, err = store.HasEvent(ctx, "missing")
	if err != nil || exists {
		t.Fatalf("HasEvent(missing) = %v, %v; want false, nil", exists, err)
	}
	got, err := store.GetEvents(ctx, "orders.created", "2026-12-01T10:00:00Z", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "new" || string(got[0].Payload) != `{"n":2}` {
		t.Fatalf("GetEvents() = %#v, want only the newer matching event", got)
	}
	if err := store.SaveDelivery(ctx, "new", core.Delivery{Backend: "sink", Status: "published"}); err != nil {
		t.Fatal(err)
	}
}

func TestSQLitePruneRemovesExpiredEvents(t *testing.T) {
	store, err := OpenSQLite(filepath.Join(t.TempDir(), "prune.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	if err := store.SaveEvent(ctx, core.Event{ID: "old", Topic: "orders", Timestamp: time.Now().AddDate(0, 0, -3)}); err != nil {
		t.Fatal(err)
	}
	if err := store.Prune(ctx, 1); err != nil {
		t.Fatal(err)
	}
	exists, err := store.HasEvent(ctx, "old")
	if err != nil || exists {
		t.Fatalf("expired event exists=%v, err=%v; want absent", exists, err)
	}
}

func TestNullStoreIsNoOp(t *testing.T) {
	store, err := OpenNull()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()
	if err := store.SaveEvent(ctx, core.Event{ID: "event", Topic: "orders"}); err != nil {
		t.Fatal(err)
	}
	if exists, err := store.HasEvent(ctx, "event"); err != nil || exists {
		t.Fatalf("HasEvent() = %v, %v; want false, nil", exists, err)
	}
	if events, err := store.GetEvents(ctx, "", "", 10); err != nil || len(events) != 0 {
		t.Fatalf("GetEvents() = %v, %v; want empty, nil", events, err)
	}
}

func TestRedisStorePersistsFiltersDeduplicatesAndPrunesEvents(t *testing.T) {
	server := miniredis.RunT(t)
	store, err := OpenRedis("redis://" + server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := context.Background()

	now := time.Now().UTC()
	events := []core.Event{
		{ID: "old", Topic: "orders.created", Timestamp: now.AddDate(0, 0, -20), Payload: json.RawMessage(`{"n":1}`)},
		{ID: "new", Topic: "orders.created", Timestamp: now.AddDate(0, 0, -1), Payload: json.RawMessage(`{"n":2}`)},
		{ID: "other", Topic: "orders.updated", Timestamp: now, Payload: json.RawMessage(`{"n":3}`)},
	}
	for _, event := range events {
		if err := store.SaveEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SaveEvent(ctx, core.Event{ID: "new", Topic: "ignored", Timestamp: time.Now()}); err != nil {
		t.Fatal(err)
	}

	exists, err := store.HasEvent(ctx, "new")
	if err != nil || !exists {
		t.Fatalf("HasEvent(new) = %v, %v; want true, nil", exists, err)
	}
	got, err := store.GetEvents(ctx, "orders.created", events[0].Timestamp.Format(time.RFC3339Nano), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "new" || string(got[0].Payload) != `{"n":2}` {
		t.Fatalf("GetEvents() = %#v, want only the newer matching event", got)
	}
	if err := store.SaveDelivery(ctx, "new", core.Delivery{Backend: "sink", Status: "published"}); err != nil {
		t.Fatal(err)
	}

	if err := store.Prune(ctx, 10); err != nil {
		t.Fatal(err)
	}
	exists, err = store.HasEvent(ctx, "old")
	if err != nil || exists {
		t.Fatalf("expired event exists=%v, err=%v; want absent", exists, err)
	}
	got, err = store.GetEvents(ctx, "orders.created", "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != "new" {
		t.Fatalf("GetEvents() after prune = %#v, want the retained event", got)
	}
}
