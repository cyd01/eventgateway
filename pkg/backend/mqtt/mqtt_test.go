package mqtt

import (
	"encoding/json"
	"testing"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestDecodeEventEnvelope(t *testing.T) {
	want := core.Event{ID: "event-1", Topic: "sensors.temperature", Payload: json.RawMessage(`22`)}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got := decodeEvent("fallback/topic", body)
	if got.ID != want.ID || got.Topic != want.Topic || string(got.Payload) != "22" {
		t.Fatalf("decodeEvent() = %#v, want envelope fields", got)
	}
}

func TestDecodeEventRawJSONUsesBrokerTopic(t *testing.T) {
	got := decodeEvent("sensors/temperature", []byte(`{"value":22}`))
	if got.Topic != "sensors/temperature" || string(got.Payload) != `{"value":22}` || got.ID == "" {
		t.Fatalf("decodeEvent() = %#v, want generated event with raw JSON payload", got)
	}
}
