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

	_ "modernc.org/sqlite"
)

type SQLiteStore struct{ db *sql.DB }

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
