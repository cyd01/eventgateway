package backend

import (
	"context"

	"github.com/cyd01/eventgateway/pkg/core"
)

type MessageHandler func(context.Context, core.Event) error

type Backend interface {
	Name() string
	Connect(context.Context) error
	Publish(context.Context, core.Event) error
	Subscribe(context.Context, string, MessageHandler) error
	Close() error
}

type MetricsBackend interface {
	PendingEvents() int
}

type TopicProvider interface {
	Topics() []string
}

type AsyncPublisher interface {
	IsAsync() bool
}
