package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/google/uuid"

	_ "modernc.org/sqlite"
)

type SQLiteStore struct{ db *sql.DB }

var _ DeliveryQueue = (*SQLiteStore)(nil)

func OpenSQLite(path string) (Store, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, err
		}
	}
	db, e := sql.Open("sqlite", path)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	s := &SQLiteStore{db}
	if _, e = db.Exec(`PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, topic TEXT NOT NULL, event_time TEXT NOT NULL, source TEXT, event_json BLOB NOT NULL); CREATE INDEX IF NOT EXISTS idx_events_topic_time ON events(topic,event_time); CREATE TABLE IF NOT EXISTS routes(name TEXT PRIMARY KEY, config_json BLOB NOT NULL, enabled INTEGER NOT NULL); CREATE TABLE IF NOT EXISTS subscriptions(id TEXT PRIMARY KEY, config_json BLOB NOT NULL, created_at TEXT NOT NULL); CREATE TABLE IF NOT EXISTS deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL, backend TEXT NOT NULL, status TEXT NOT NULL, error TEXT, created_at TEXT NOT NULL, FOREIGN KEY(event_id) REFERENCES events(id)); CREATE INDEX IF NOT EXISTS idx_deliveries_event ON deliveries(event_id);`); e != nil {
		db.Close()
		return nil, e
	}
	if _, e = db.Exec(`CREATE TABLE IF NOT EXISTS outbound_deliveries(id TEXT PRIMARY KEY, event_id TEXT NOT NULL, backend TEXT NOT NULL, event_json BLOB NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, available_at TEXT NOT NULL, lease_until TEXT, lease_token TEXT, last_error TEXT, UNIQUE(event_id,backend)); CREATE INDEX IF NOT EXISTS idx_outbound_deliveries_due ON outbound_deliveries(backend,available_at,lease_until);`); e != nil {
		db.Close()
		return nil, e
	}
	return s, nil
}
func (s *SQLiteStore) Close() error { return s.db.Close() }

func (s *SQLiteStore) HasEvent(ctx context.Context, id string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM events WHERE id=? LIMIT 1`, id).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
func (s *SQLiteStore) SaveEvent(ctx context.Context, e core.Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT OR IGNORE INTO events(id,topic,event_time,source,event_json) VALUES(?,?,?,?,?)`, e.ID, e.Topic, e.Timestamp.UTC().Format(time.RFC3339Nano), e.Source, b)
	return err
}
func (s *SQLiteStore) SaveDelivery(ctx context.Context, eventID string, d core.Delivery) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO deliveries(event_id,backend,status,error,created_at) VALUES(?,?,?,?,?)`, eventID, d.Backend, d.Status, d.Error, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}
func (s *SQLiteStore) GetEvents(ctx context.Context, topic, after string, limit int) ([]core.Event, error) {
	if limit < 1 || limit > 500 {
		limit = 100
	}
	q := `SELECT event_json FROM events WHERE (?='' OR topic=?) AND (?='' OR event_time>?) ORDER BY event_time,id LIMIT ?`
	rows, err := s.db.QueryContext(ctx, q, topic, topic, after, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []core.Event{}
	for rows.Next() {
		var b []byte
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		var e core.Event
		if err = json.Unmarshal(b, &e); err != nil {
			return nil, fmt.Errorf("decode event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
func (s *SQLiteStore) Prune(ctx context.Context, days int) error {
	if days <= 0 {
		return nil
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM events WHERE event_time < ?`, time.Now().UTC().AddDate(0, 0, -days).Format(time.RFC3339Nano))
	return err
}

func (s *SQLiteStore) EnqueueDelivery(ctx context.Context, backend string, event core.Event) error {
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT OR IGNORE INTO outbound_deliveries(id,event_id,backend,event_json,available_at) VALUES(?,?,?,?,?)`,
		uuid.NewString(), event.ID, backend, eventJSON, queueTimestamp(time.Now()))
	return err
}

func (s *SQLiteStore) ClaimDelivery(ctx context.Context, backend string, lease time.Duration) (*DeliveryJob, error) {
	if lease <= 0 {
		return nil, fmt.Errorf("delivery lease must be positive")
	}
	now := time.Now().UTC()
	token := uuid.NewString()
	var job DeliveryJob
	var eventJSON []byte
	err := s.db.QueryRowContext(ctx, `
		UPDATE outbound_deliveries
		SET attempts=attempts+1, lease_until=?, lease_token=?
		WHERE id=(
			SELECT id FROM outbound_deliveries
			WHERE backend=? AND available_at<=? AND (lease_until IS NULL OR lease_until<=?)
			ORDER BY available_at,id LIMIT 1
		)
		RETURNING id,backend,event_json,attempts`,
		queueTimestamp(now.Add(lease)), token, backend, queueTimestamp(now), queueTimestamp(now),
	).Scan(&job.ID, &job.Backend, &eventJSON, &job.Attempts)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(eventJSON, &job.Event); err != nil {
		return nil, fmt.Errorf("decode queued event: %w", err)
	}
	job.LeaseToken = token
	return &job, nil
}

func (s *SQLiteStore) CompleteDelivery(ctx context.Context, id, leaseToken string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM outbound_deliveries WHERE id=? AND lease_token=?`, id, leaseToken)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err == nil && rows == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return err
}

func (s *SQLiteStore) RetryDelivery(ctx context.Context, id, leaseToken string, nextAttempt time.Time, lastError string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE outbound_deliveries
		SET available_at=?, lease_until=NULL, lease_token=NULL, last_error=?
		WHERE id=? AND lease_token=?`,
		queueTimestamp(nextAttempt), lastError, id, leaseToken,
	)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err == nil && rows == 0 {
		return fmt.Errorf("delivery lease %q is no longer active", id)
	}
	return err
}

func queueTimestamp(value time.Time) string {
	return value.UTC().Format("2006-01-02T15:04:05.000000000Z")
}
