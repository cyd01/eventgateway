package core

import (
	"encoding/json"
	"testing"
	"time"
)

func TestEventJSONRoundTrip(t *testing.T) {
	want := Event{
		ID:        "event-1",
		Topic:     "orders.created",
		Key:       "order-1",
		Timestamp: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
		Source:    "api",
		Headers:   map[string]string{"trace": "trace-1"},
		Payload:   json.RawMessage(`{"total":12}`),
	}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var got Event
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != want.ID || got.Topic != want.Topic || got.Key != want.Key || !got.Timestamp.Equal(want.Timestamp) || got.Source != want.Source {
		t.Fatalf("round trip metadata mismatch: got %#v", got)
	}
	if string(got.Payload) != string(want.Payload) || got.Headers["trace"] != "trace-1" {
		t.Fatalf("round trip content mismatch: got %#v", got)
	}
}

func TestOptionalEventFieldsAreOmitted(t *testing.T) {
	body, err := json.Marshal(Event{ID: "event-1", Topic: "orders.created"})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"key", "source", "headers"} {
		if _, ok := fields[key]; ok {
			t.Errorf("optional field %q was not omitted", key)
		}
	}
}
