package rabbitmq

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/cyd01/eventgateway/pkg/core"
)

func TestQueueNameIsStableAndTopicSpecific(t *testing.T) {
	client := New(Config{Name: "orders"})
	first := client.queueName("orders.*")
	if first != client.queueName("orders.*") {
		t.Fatal("queue name changed for the same topic pattern")
	}
	if first == client.queueName("orders.#") {
		t.Fatal("different topic patterns produced the same queue name")
	}
}

func TestDecodeEventEnvelope(t *testing.T) {
	want := core.Event{ID: "event-1", Topic: "orders.created"}
	body, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	got := decodeEvent("orders.created", body)
	if got.ID != want.ID || got.Topic != want.Topic {
		t.Fatalf("decodeEvent() = %#v, want ID %q and topic %q", got, want.ID, want.Topic)
	}
}

func TestDecodeEventUsesRoutingKeyForRawBody(t *testing.T) {
	got := decodeEvent("orders.created", []byte(`{"raw":true}`))
	if got.Topic != "orders.created" {
		t.Fatalf("decodeEvent() topic = %q, want routing key", got.Topic)
	}
	if string(got.Payload) != `{"raw":true}` {
		t.Fatalf("decodeEvent() payload = %s, want original body", got.Payload)
	}
}

func TestForceTLSRequiresAMQPSURL(t *testing.T) {
	client := New(Config{Name: "secured", URL: "amqp://localhost:5672/", ForceTLS: true})
	err := client.Connect(context.Background())
	if err == nil || !strings.Contains(err.Error(), "requires an amqps:// URL") {
		t.Fatalf("Connect() error = %v, want force_tls URL validation error", err)
	}
}
