package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	redisKeyPrefix     = "eventgateway:"
	redisTimeKeyFormat = "2006-01-02T15:04:05.000000000Z"
)

type RedisStore struct {
	client *redis.Client
}

var _ DeliveryQueue = (*RedisStore)(nil)

var saveRedisEvent = redis.NewScript(`
if redis.call("SET", KEYS[1], ARGV[1], "NX") then
  redis.call("ZADD", KEYS[2], 0, ARGV[2])
  redis.call("ZADD", KEYS[3], 0, ARGV[2])
  return 1
end
return 0
`)

var pruneRedisEvents = redis.NewScript(`
local members = redis.call("ZRANGEBYLEX", KEYS[1], "-", "(" .. ARGV[1] .. "|", "LIMIT", 0, 500)
for _, member in ipairs(members) do
  local id = string.sub(member, tonumber(ARGV[3]))
  local eventKey = ARGV[2] .. "event:" .. id
  local eventData = redis.call("GET", eventKey)
  if eventData then
    local event = cjson.decode(eventData)
    redis.call("ZREM", ARGV[2] .. "topic:" .. event.topic, member)
  end
  redis.call("DEL", eventKey, ARGV[2] .. "deliveries:" .. id)
  redis.call("ZREM", KEYS[1], member)
end
return #members
`)

var enqueueRedisDelivery = redis.NewScript(`
if redis.call("EXISTS", KEYS[3]) == 1 then
  return 0
end
redis.call("SET", KEYS[2], ARGV[1])
redis.call("SET", KEYS[3], ARGV[2])
redis.call("ZADD", KEYS[1], ARGV[3], ARGV[4])
return 1
`)

var claimRedisDelivery = redis.NewScript(`
local ids = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, 1)
if #ids == 0 then
  return nil
end
local jobKey = ARGV[2] .. ids[1]
local jobJSON = redis.call("GET", jobKey)
if not jobJSON then
  redis.call("ZREM", KEYS[1], ids[1])
  return nil
end
local job = cjson.decode(jobJSON)
job.attempts = job.attempts + 1
job.lease_token = ARGV[3]
job.lease_until_ms = tonumber(ARGV[4])
local encoded = cjson.encode(job)
redis.call("SET", jobKey, encoded)
redis.call("ZADD", KEYS[1], ARGV[4], ids[1])
return encoded
`)

var completeRedisDelivery = redis.NewScript(`
local jobJSON = redis.call("GET", KEYS[2])
if not jobJSON then
  return 0
end
local job = cjson.decode(jobJSON)
if job.lease_token ~= ARGV[1] then
  return 0
end
redis.call("ZREM", KEYS[1], ARGV[2])
redis.call("DEL", KEYS[2])
if redis.call("GET", KEYS[3]) == ARGV[2] then
  redis.call("DEL", KEYS[3])
end
return 1
`)

var retryRedisDelivery = redis.NewScript(`
local jobJSON = redis.call("GET", KEYS[2])
if not jobJSON then
  return 0
end
local job = cjson.decode(jobJSON)
if job.lease_token ~= ARGV[1] then
  return 0
end
job.available_at_ms = tonumber(ARGV[2])
job.lease_until_ms = nil
job.lease_token = ""
job.last_error = ARGV[3]
redis.call("SET", KEYS[2], cjson.encode(job))
redis.call("ZADD", KEYS[1], ARGV[2], ARGV[4])
return 1
`)

type redisDeliveryJob struct {
	ID               string `json:"id"`
	Backend          string `json:"backend"`
	EventID          string `json:"event_id"`
	EventJSON        string `json:"event_json"`
	Attempts         int    `json:"attempts"`
	AvailableAtMS    int64  `json:"available_at_ms"`
	LeaseUntilMS     int64  `json:"lease_until_ms,omitempty"`
	LeaseToken       string `json:"lease_token"`
	LastError        string `json:"last_error,omitempty"`
	DeduplicationKey string `json:"deduplication_key"`
}

func OpenRedis(rawURL string) (Store, error) {
	options, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse Redis URL: %w", err)
	}
	client := redis.NewClient(options)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	return &RedisStore{client: client}, nil
}

func (s *RedisStore) Close() error {
	return s.client.Close()
}

func (s *RedisStore) HasEvent(ctx context.Context, id string) (bool, error) {
	exists, err := s.client.Exists(ctx, redisEventKey(id)).Result()
	return exists > 0, err
}

func (s *RedisStore) SaveEvent(ctx context.Context, e core.Event) error {
	eventJSON, err := json.Marshal(e)
	if err != nil {
		return err
	}
	member := redisEventMember(e.Timestamp, e.ID)
	_, err = saveRedisEvent.Run(
		ctx,
		s.client,
		[]string{redisEventKey(e.ID), redisEventIndexKey(), redisTopicIndexKey(e.Topic)},
		string(eventJSON),
		member,
	).Result()
	return err
}

func (s *RedisStore) SaveDelivery(ctx context.Context, eventID string, d core.Delivery) error {
	record, err := json.Marshal(struct {
		Delivery  core.Delivery `json:"delivery"`
		CreatedAt time.Time     `json:"created_at"`
	}{Delivery: d, CreatedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	return s.client.RPush(ctx, redisDeliveryKey(eventID), record).Err()
}

func (s *RedisStore) GetEvents(ctx context.Context, topic, after string, limit int) ([]core.Event, error) {
	if limit < 1 || limit > 500 {
		limit = 100
	}

	min := "-"
	if after != "" {
		afterTime, err := time.Parse(time.RFC3339Nano, after)
		if err != nil {
			return nil, fmt.Errorf("parse event cursor: %w", err)
		}
		min = "(" + redisTimeKey(afterTime) + "|\xff"
	}
	indexKey := redisEventIndexKey()
	if topic != "" {
		indexKey = redisTopicIndexKey(topic)
	}
	members, err := s.client.ZRangeByLex(ctx, indexKey, &redis.ZRangeBy{
		Min: min, Max: "+", Count: int64(limit),
	}).Result()
	if err != nil {
		return nil, err
	}
	if len(members) == 0 {
		return []core.Event{}, nil
	}

	keys := make([]string, len(members))
	for i, member := range members {
		if len(member) <= len(redisTimeKeyFormat)+1 {
			return nil, fmt.Errorf("invalid Redis event index member %q", member)
		}
		keys[i] = redisEventKey(member[len(redisTimeKeyFormat)+1:])
	}
	values, err := s.client.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	events := make([]core.Event, 0, len(values))
	for _, value := range values {
		if value == nil {
			continue
		}
		eventJSON, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected Redis event value type %T", value)
		}
		var event core.Event
		if err := json.Unmarshal([]byte(eventJSON), &event); err != nil {
			return nil, fmt.Errorf("decode Redis event: %w", err)
		}
		events = append(events, event)
	}
	return events, nil
}

func (s *RedisStore) Prune(ctx context.Context, days int) error {
	if days <= 0 {
		return nil
	}
	cutoff := redisTimeKey(time.Now().UTC().AddDate(0, 0, -days))
	for {
		removed, err := pruneRedisEvents.Run(
			ctx,
			s.client,
			[]string{redisEventIndexKey()},
			cutoff,
			redisKeyPrefix,
			len(redisTimeKeyFormat)+2,
		).Int()
		if err != nil {
			return err
		}
		if removed < 500 {
			return nil
		}
	}
}

func (s *RedisStore) EnqueueDelivery(ctx context.Context, backend string, event core.Event) error {
	jobID := uuid.NewString()
	deduplicationKey := redisDeliveryDeduplicationKey(backend, event.ID)
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}
	job := redisDeliveryJob{
		ID: jobID, Backend: backend, EventID: event.ID, EventJSON: string(eventJSON),
		AvailableAtMS: time.Now().UTC().UnixMilli(), DeduplicationKey: deduplicationKey,
	}
	jobJSON, err := json.Marshal(job)
	if err != nil {
		return err
	}
	_, err = enqueueRedisDelivery.Run(
		ctx,
		s.client,
		[]string{redisDeliveryQueueKey(backend), redisQueuedDeliveryKey(jobID), deduplicationKey},
		string(jobJSON),
		jobID,
		job.AvailableAtMS,
		jobID,
	).Result()
	return err
}

func (s *RedisStore) ClaimDelivery(ctx context.Context, backend string, lease time.Duration) (*DeliveryJob, error) {
	if lease <= 0 {
		return nil, fmt.Errorf("delivery lease must be positive")
	}
	now := time.Now().UTC()
	token := uuid.NewString()
	result, err := claimRedisDelivery.Run(
		ctx,
		s.client,
		[]string{redisDeliveryQueueKey(backend)},
		now.UnixMilli(),
		redisKeyPrefix+"outbound:job:",
		token,
		now.Add(lease).UnixMilli(),
	).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, nil
	}
	jobJSON, ok := result.(string)
	if !ok {
		return nil, fmt.Errorf("unexpected Redis queued delivery value type %T", result)
	}
	var job redisDeliveryJob
	if err := json.Unmarshal([]byte(jobJSON), &job); err != nil {
		return nil, fmt.Errorf("decode Redis queued delivery: %w", err)
	}
	var event core.Event
	if err := json.Unmarshal([]byte(job.EventJSON), &event); err != nil {
		return nil, fmt.Errorf("decode queued event: %w", err)
	}
	return &DeliveryJob{
		ID: job.ID, Backend: job.Backend, Event: event,
		Attempts: job.Attempts, LeaseToken: job.LeaseToken,
	}, nil
}

func (s *RedisStore) CompleteDelivery(ctx context.Context, id, leaseToken string) error {
	job, err := s.readDeliveryJob(ctx, id)
	if err != nil {
		return err
	}
	result, err := completeRedisDelivery.Run(
		ctx,
		s.client,
		[]string{redisDeliveryQueueKey(job.Backend), redisQueuedDeliveryKey(id), job.DeduplicationKey},
		leaseToken,
		id,
	).Int()
	if err != nil {
		return err
	}
	if result == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return nil
}

func (s *RedisStore) RetryDelivery(ctx context.Context, id, leaseToken string, nextAttempt time.Time, lastError string) error {
	job, err := s.readDeliveryJob(ctx, id)
	if err != nil {
		return err
	}
	result, err := retryRedisDelivery.Run(
		ctx,
		s.client,
		[]string{redisDeliveryQueueKey(job.Backend), redisQueuedDeliveryKey(id)},
		leaseToken,
		nextAttempt.UTC().UnixMilli(),
		lastError,
		id,
	).Int()
	if err != nil {
		return err
	}
	if result == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return nil
}

func (s *RedisStore) readDeliveryJob(ctx context.Context, id string) (redisDeliveryJob, error) {
	jobJSON, err := s.client.Get(ctx, redisQueuedDeliveryKey(id)).Result()
	if err != nil {
		return redisDeliveryJob{}, err
	}
	var job redisDeliveryJob
	if err := json.Unmarshal([]byte(jobJSON), &job); err != nil {
		return redisDeliveryJob{}, fmt.Errorf("decode Redis queued delivery: %w", err)
	}
	return job, nil
}

func redisEventKey(id string) string {
	return redisKeyPrefix + "event:" + id
}

func redisDeliveryKey(id string) string {
	return redisKeyPrefix + "deliveries:" + id
}

func redisDeliveryQueueKey(backend string) string {
	hash := sha256.Sum256([]byte(backend))
	return redisKeyPrefix + "outbound:queue:" + hex.EncodeToString(hash[:])
}

func redisQueuedDeliveryKey(id string) string {
	return redisKeyPrefix + "outbound:job:" + id
}

func redisDeliveryDeduplicationKey(backend, eventID string) string {
	hash := sha256.Sum256([]byte(backend + "\x00" + eventID))
	return redisKeyPrefix + "outbound:dedupe:" + hex.EncodeToString(hash[:])
}

func redisEventIndexKey() string {
	return redisKeyPrefix + "events"
}

func redisTopicIndexKey(topic string) string {
	return redisKeyPrefix + "topic:" + topic
}

func redisTimeKey(timestamp time.Time) string {
	return timestamp.UTC().Format(redisTimeKeyFormat)
}

func redisEventMember(timestamp time.Time, id string) string {
	return redisTimeKey(timestamp) + "|" + id
}
