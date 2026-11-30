package nats

import (
	"encoding/json"
	"testing"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestDecodeEventEnvelope(t *testing.T) {
	want := core.Event{ID: "event-1", Topic: "orders.created", Payload: json.RawMessage(`{"id":1}`)}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got := decodeEvent("fallback.subject", body)
	if got.ID != want.ID || got.Topic != want.Topic || string(got.Payload) != string(want.Payload) {
		t.Fatalf("decodeEvent() = %#v, want envelope fields", got)
	}
}

func TestDecodeEventRawJSONUsesSubject(t *testing.T) {
	got := decodeEvent("orders.created", []byte(`{"id":1}`))
	if got.Topic != "orders.created" || string(got.Payload) != `{"id":1}` || got.ID == "" {
		t.Fatalf("decodeEvent() = %#v, want generated event with raw JSON payload", got)
	}
}
