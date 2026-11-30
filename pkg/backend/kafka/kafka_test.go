package kafka

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestDecodeEventEnvelopeUsesRecordMetadataAsFallback(t *testing.T) {
	want := core.Event{ID: "event-1", Topic: "orders.created", Payload: json.RawMessage(`{"id":1}`)}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got := decodeEvent("record.topic", []byte("record-key"), body)
	if got.ID != want.ID || got.Topic != want.Topic || got.Key != "record-key" {
		t.Fatalf("decodeEvent() = %#v, want envelope and key metadata", got)
	}
}

func TestDecodeEventRawJSONUsesRecordMetadata(t *testing.T) {
	got := decodeEvent("orders.created", []byte("order-1"), []byte(`{"id":1}`))
	if got.Topic != "orders.created" || got.Key != "order-1" || string(got.Payload) != `{"id":1}` || got.ID == "" {
		t.Fatalf("decodeEvent() = %#v, want generated event with topic, key, and raw payload", got)
	}
}

func TestSubscribeRequiresConsumerGroup(t *testing.T) {
	client := New(Config{Name: "kafka", Brokers: []string{"localhost:9092"}})
	err := client.Subscribe(context.Background(), "orders", func(context.Context, core.Event) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "consumer group is required") {
		t.Fatalf("Subscribe() error = %v, want consumer group validation error", err)
	}
}
