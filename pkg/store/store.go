package store

import (
	"context"
	"time"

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

type DeliveryQueue interface {
	EnqueueDelivery(ctx context.Context, backend string, event core.Event) error
	ClaimDelivery(ctx context.Context, backend string, lease time.Duration) (*DeliveryJob, error)
	CompleteDelivery(ctx context.Context, id, leaseToken string) error
	RetryDelivery(ctx context.Context, id, leaseToken string, nextAttempt time.Time, lastError string) error
}

type DeliveryJob struct {
	ID         string
	Backend    string
	Event      core.Event
	Attempts   int
	LeaseToken string
}
