package store

import (
	"context"
	"time"

	"github.com/cyd01/eventgateway/pkg/core"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MongoDBStore struct {
	client *mongo.Client
	db     *mongo.Database
}

func OpenMongoDB(uri, dbName string) (Store, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, nil); err != nil {
		return nil, err
	}

	return &MongoDBStore{
		client: client,
		db:     client.Database(dbName),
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
