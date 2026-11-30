package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/google/uuid"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MongoDBStore struct {
	client *mongo.Client
	db     *mongo.Database
}

var _ DeliveryQueue = (*MongoDBStore)(nil)

func OpenMongoDB(uri, dbName string) (Store, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}

	db := client.Database(dbName)
	indexes := db.Collection("outbound_deliveries").Indexes()
	_, err = indexes.CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "backend", Value: 1}, {Key: "event_id", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	if err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("create outbound delivery index: %w", err)
	}
	_, err = indexes.CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{{Key: "backend", Value: 1}, {Key: "available_at", Value: 1}, {Key: "lease_until", Value: 1}},
	})
	if err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("create outbound delivery scheduling index: %w", err)
	}

	return &MongoDBStore{
		client: client,
		db:     db,
	}, nil
}

func (s *MongoDBStore) Close() error {
	return s.client.Disconnect(context.Background())
}

func (s *MongoDBStore) HasEvent(ctx context.Context, id string) (bool, error) {
	count, err := s.db.Collection("events").CountDocuments(ctx, bson.M{"id": id})
	if err != nil {
		return false, err
	}
	return count > 0, nil
}

func (s *MongoDBStore) SaveEvent(ctx context.Context, e core.Event) error {
	_, err := s.db.Collection("events").UpdateOne(
		ctx,
		bson.M{"id": e.ID},
		bson.M{"$set": e},
		options.Update().SetUpsert(true),
	)
	return err
}

func (s *MongoDBStore) SaveDelivery(ctx context.Context, eventID string, d core.Delivery) error {
	_, err := s.db.Collection("deliveries").InsertOne(ctx, bson.M{
		"event_id":   eventID,
		"backend":    d.Backend,
		"status":     d.Status,
		"error":      d.Error,
		"created_at": time.Now().UTC(),
	})
	return err
}

func (s *MongoDBStore) GetEvents(ctx context.Context, topic, after string, limit int) ([]core.Event, error) {
	if limit < 1 || limit > 500 {
		limit = 100
	}

	filter := bson.M{}
	if topic != "" {
		filter["topic"] = topic
	}
	if after != "" {
		// Note: This assumes 'after' is in a format compatible with BSON dates or strings.
		// For simplicity, we'll match as a string if that's how it's stored.
		filter["event_time"] = bson.M{"$gt": after}
	}

	opts := options.Find().SetLimit(int64(limit)).SetSort(bson.D{{Key: "event_time", Value: 1}, {Key: "id", Value: 1}})
	cursor, err := s.db.Collection("events").Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var out []core.Event
	if err := cursor.All(ctx, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *MongoDBStore) Prune(ctx context.Context, days int) error {
	if days <= 0 {
		return nil
	}
	cutoff := time.Now().UTC().AddDate(0, 0, -days)
	// Assuming event_time is stored as a time.Time in MongoDB
	_, err := s.db.Collection("events").DeleteMany(ctx, bson.M{
		"event_time": bson.M{"$lt": cutoff},
	})
	return err
}

func (s *MongoDBStore) EnqueueDelivery(ctx context.Context, backend string, event core.Event) error {
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = s.db.Collection("outbound_deliveries").UpdateOne(ctx,
		bson.M{"backend": backend, "event_id": event.ID},
		bson.M{"$setOnInsert": bson.M{
			"_id":          uuid.NewString(),
			"backend":      backend,
			"event_id":     event.ID,
			"event_json":   string(eventJSON),
			"attempts":     0,
			"available_at": time.Now().UTC(),
		}},
		options.Update().SetUpsert(true),
	)
	if mongo.IsDuplicateKeyError(err) {
		return nil
	}
	return err
}

func (s *MongoDBStore) ClaimDelivery(ctx context.Context, backend string, lease time.Duration) (*DeliveryJob, error) {
	if lease <= 0 {
		return nil, fmt.Errorf("delivery lease must be positive")
	}
	now := time.Now().UTC()
	token := uuid.NewString()
	var document struct {
		ID         string `bson:"_id"`
		Backend    string `bson:"backend"`
		EventJSON  string `bson:"event_json"`
		Attempts   int    `bson:"attempts"`
		LeaseToken string `bson:"lease_token"`
	}
	err := s.db.Collection("outbound_deliveries").FindOneAndUpdate(
		ctx,
		bson.M{
			"backend":      backend,
			"available_at": bson.M{"$lte": now},
			"$or": bson.A{
				bson.M{"lease_until": bson.M{"$exists": false}},
				bson.M{"lease_until": nil},
				bson.M{"lease_until": bson.M{"$lte": now}},
			},
		},
		bson.M{"$inc": bson.M{"attempts": 1}, "$set": bson.M{
			"lease_until": now.Add(lease),
			"lease_token": token,
		}},
		options.FindOneAndUpdate().SetSort(bson.D{{Key: "available_at", Value: 1}, {Key: "_id", Value: 1}}).SetReturnDocument(options.After),
	).Decode(&document)
	if err == mongo.ErrNoDocuments {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var event core.Event
	if err := json.Unmarshal([]byte(document.EventJSON), &event); err != nil {
		return nil, fmt.Errorf("decode queued event: %w", err)
	}
	return &DeliveryJob{
		ID: document.ID, Backend: document.Backend, Event: event,
		Attempts: document.Attempts, LeaseToken: document.LeaseToken,
	}, nil
}

func (s *MongoDBStore) CompleteDelivery(ctx context.Context, id, leaseToken string) error {
	result, err := s.db.Collection("outbound_deliveries").DeleteOne(ctx, bson.M{"_id": id, "lease_token": leaseToken})
	if err != nil {
		return err
	}
	if result.DeletedCount == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return nil
}

func (s *MongoDBStore) RetryDelivery(ctx context.Context, id, leaseToken string, nextAttempt time.Time, lastError string) error {
	result, err := s.db.Collection("outbound_deliveries").UpdateOne(
		ctx,
		bson.M{"_id": id, "lease_token": leaseToken},
		bson.M{"$set": bson.M{
			"available_at": nextAttempt.UTC(),
			"lease_until":  nil,
			"lease_token":  nil,
			"last_error":   lastError,
		}},
	)
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return nil
}
