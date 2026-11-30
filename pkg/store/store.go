package store

import (
	"context"

	"github.com/cyd01/eventgateway/pkg/core"
)

type Store interface {
	Close() error
	HasEvent(ctx context.Context, id string) (bool, error)
	SaveEvent(ctx context.Context, e core.Event) error
	SaveDelivery(ctx context.Context, eventID string, d core.Delivery) error
	GetEvents(ctx context.Context, topic, after string, limit int) ([]core.Event, error)
	Prune(ctx context.Context, days int) error
}
