package store

import (
	"context"

	"github.com/cyd01/eventgateway/pkg/core"
)

type NullStore struct{}

func OpenNull() (Store, error) {
	return &NullStore{}, nil
}

func (s *NullStore) Close() error {
	return nil
}

func (s *NullStore) HasEvent(ctx context.Context, id string) (bool, error) {
	return false, nil
}

func (s *NullStore) SaveEvent(ctx context.Context, e core.Event) error {
	return nil
}

func (s *NullStore) SaveDelivery(ctx context.Context, eventID string, d core.Delivery) error {
	return nil
}

func (s *NullStore) GetEvents(ctx context.Context, topic, after string, limit int) ([]core.Event, error) {
	return []core.Event{}, nil
}

func (s *NullStore) Prune(ctx context.Context, days int) error {
	return nil
}
