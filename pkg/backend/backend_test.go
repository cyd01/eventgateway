package backend_test

import (
	"testing"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/backend/kafka"
	"github.com/cyd01/eventgateway/pkg/backend/mail"
	"github.com/cyd01/eventgateway/pkg/backend/memory"
	"github.com/cyd01/eventgateway/pkg/backend/mqtt"
	"github.com/cyd01/eventgateway/pkg/backend/nats"
	"github.com/cyd01/eventgateway/pkg/backend/rabbitmq"
)

func TestBackendConstructorsImplementContract(t *testing.T) {
	tests := []struct {
		name   string
		client backend.Backend
	}{
		{name: "memory", client: memory.New(memory.Config{Name: "memory"})},
		{name: "mqtt", client: mqtt.New(mqtt.Config{Name: "mqtt"})},
		{name: "nats", client: nats.New(nats.Config{Name: "nats"})},
		{name: "kafka", client: kafka.New(kafka.Config{Name: "kafka"})},
		{name: "mail", client: mail.New(mail.Config{Name: "mail"})},
		{name: "rabbitmq", client: rabbitmq.New(rabbitmq.Config{Name: "rabbitmq"})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := test.client.Name(); got != test.name {
				t.Fatalf("Name() = %q, want %q", got, test.name)
			}
		})
	}
}
