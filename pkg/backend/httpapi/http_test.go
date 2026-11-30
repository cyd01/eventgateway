package httpapi

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/store"
)

func TestBackendRetriesTransientResponsesAndSendsEnvelope(t *testing.T) {
	var requests atomic.Int32
	delivered := make(chan core.Event, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization header = %q, want configured value", got)
		}
		if got := r.Header.Get("Idempotency-Key"); got != "event-1" {
			t.Errorf("Idempotency-Key = %q, want event ID", got)
		}
		var event core.Event
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Errorf("decode request body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if requests.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		delivered <- event
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	persistence, err := store.OpenSQLite(filepath.Join(t.TempDir(), "deliveries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	b := New(Config{
		Name: "upstream", URL: server.URL, Headers: map[string]string{"Authorization": "Bearer test-token"},
		Timeout: time.Second, RetryInitialDelay: 10 * time.Millisecond, RetryMaxDelay: 20 * time.Millisecond,
	}, persistence)
	if err := b.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	event := core.Event{
		ID: "event-1", Topic: "orders.created", Timestamp: time.Now().UTC(),
		Source: "gateway", Headers: map[string]string{"trace": "trace-1"},
		Payload: json.RawMessage(`{"amount":3}`),
	}
	if err := persistence.SaveEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-delivered:
		if got.ID != event.ID || got.Topic != event.Topic || got.Source != event.Source ||
			string(got.Payload) != string(event.Payload) || got.Headers["trace"] != "trace-1" {
			t.Fatalf("delivered envelope = %#v, want %#v", got, event)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("event was not delivered after retry")
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("upstream request count = %d, want one retry after initial 503", got)
	}
}

func TestBackendRejectsNonHTTPSWhenTLSIsRequired(t *testing.T) {
	persistence, err := store.OpenSQLite(filepath.Join(t.TempDir(), "deliveries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	b := New(Config{Name: "upstream", URL: "http://example.test", ForceTLS: true}, persistence)
	if err := b.Connect(context.Background()); err == nil {
		t.Fatal("Connect() error = nil, want force_tls validation error")
	}
}

func TestBackendRequiresPersistentQueue(t *testing.T) {
	persistence, err := store.OpenNull()
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	b := New(Config{Name: "upstream", URL: "http://example.test"}, persistence)
	if err := b.Connect(context.Background()); err == nil {
		t.Fatal("Connect() error = nil, want durable queue requirement")
	}
}

func TestBackendDoesNotRetryPermanentClientErrors(t *testing.T) {
	var requests atomic.Int32
	received := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		select {
		case received <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	persistence, err := store.OpenSQLite(filepath.Join(t.TempDir(), "deliveries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	b := New(Config{
		Name: "upstream", URL: server.URL, Timeout: time.Second,
		RetryInitialDelay: 10 * time.Millisecond, RetryMaxDelay: 20 * time.Millisecond,
	}, persistence)
	if err := b.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	event := core.Event{
		ID: "bad-event", Topic: "invalid", Payload: json.RawMessage(`{}`),
	}
	if err := persistence.SaveEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	select {
	case <-received:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream did not receive the event")
	}
	time.Sleep(400 * time.Millisecond)
	if got := requests.Load(); got != 1 {
		t.Fatalf("upstream request count = %d, want no retry for HTTP 400", got)
	}
}

func TestBackendUsesConfiguredCAForHTTPS(t *testing.T) {
	delivered := make(chan struct{}, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered <- struct{}{}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	certificatePEM := pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: server.TLS.Certificates[0].Certificate[0],
	})
	if err := os.WriteFile(caFile, certificatePEM, 0600); err != nil {
		t.Fatal(err)
	}
	persistence, err := store.OpenSQLite(filepath.Join(t.TempDir(), "deliveries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	b := New(Config{
		Name: "secure-upstream", URL: server.URL, ForceTLS: true, Timeout: time.Second,
		RetryInitialDelay: 10 * time.Millisecond, RetryMaxDelay: 20 * time.Millisecond,
		TLS: configTLS(caFile),
	}, persistence)
	if err := b.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	event := core.Event{
		ID: "secure-event", Topic: "secure", Payload: json.RawMessage(`{}`),
	}
	if err := persistence.SaveEvent(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("HTTPS event was not delivered using the configured CA")
	}
}

func configTLS(caFile string) config.TLSConfig {
	return config.TLSConfig{CAFile: caFile, MinVersion: "TLS1.2"}
}
