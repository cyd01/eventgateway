package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/router"
)

type recordingBackend struct {
	name     string
	events   []core.Event
	pubError error
}

type asyncRecordingBackend struct {
	*recordingBackend
}

func (*asyncRecordingBackend) IsAsync() bool { return true }

func (b *recordingBackend) Name() string                  { return b.name }
func (b *recordingBackend) Connect(context.Context) error { return nil }
func (b *recordingBackend) Publish(_ context.Context, event core.Event) error {
	b.events = append(b.events, event)
	return b.pubError
}
func (b *recordingBackend) Subscribe(context.Context, string, backend.MessageHandler) error {
	return nil
}
func (b *recordingBackend) Close() error { return nil }

type recordingStore struct {
	events map[string]core.Event
}

func newRecordingStore() *recordingStore {
	return &recordingStore{events: make(map[string]core.Event)}
}
func (s *recordingStore) Close() error { return nil }
func (s *recordingStore) HasEvent(_ context.Context, id string) (bool, error) {
	_, ok := s.events[id]
	return ok, nil
}
func (s *recordingStore) SaveEvent(_ context.Context, event core.Event) error {
	s.events[event.ID] = event
	return nil
}
func (s *recordingStore) SaveDelivery(context.Context, string, core.Delivery) error { return nil }
func (s *recordingStore) GetEvents(context.Context, string, string, int) ([]core.Event, error) {
	return nil, nil
}
func (s *recordingStore) Prune(context.Context, int) error { return nil }

func TestIngestDeduplicatesAndPreventsRoutingLoops(t *testing.T) {
	ctx := context.Background()
	store := newRecordingStore()
	sink := &recordingBackend{name: "sink"}
	source := &recordingBackend{name: "source"}
	srv := New(store, map[string]backend.Backend{"source": source, "sink": sink}, &router.Router{
		Rules: []router.Rule{{From: "source", Topic: "orders.*", To: []string{"sink"}, Enabled: true}},
	})
	event := core.Event{ID: "event-1", Topic: "orders.created", Payload: []byte(`{"id":1}`)}
	if err := srv.Ingest(ctx, event, "source"); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("first ingest published %d times, want 1", len(sink.events))
	}
	forwarded := sink.events[0]
	if forwarded.Source != "source" || forwarded.Headers["x-event-gateway-path"] != "source" || forwarded.Timestamp.IsZero() {
		t.Fatalf("ingested event metadata not populated: %#v", forwarded)
	}
	if err := srv.Ingest(ctx, event, "source"); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("duplicate event was forwarded; publish count = %d", len(sink.events))
	}

	loopEvent := core.Event{
		ID: "event-2", Topic: "orders.created",
		Headers: map[string]string{"x-event-gateway-path": "source,sink"},
	}
	if err := srv.Ingest(ctx, loopEvent, "source"); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("event loop was forwarded; publish count = %d", len(sink.events))
	}
}

func TestTopicMatchSupportsDotAndSlashPatterns(t *testing.T) {
	tests := []struct {
		pattern string
		topic   string
		want    bool
	}{
		{"orders.*", "orders.created", true},
		{"orders.>", "orders.created.v2", true},
		{"sensors/+/temperature", "sensors/kitchen/temperature", true},
		{"sensors/+/temperature", "sensors/kitchen/humidity", false},
		{"exact", "different", false},
	}
	for _, test := range tests {
		t.Run(test.pattern+"/"+test.topic, func(t *testing.T) {
			if got := topicMatch(test.pattern, test.topic); got != test.want {
				t.Fatalf("topicMatch(%q, %q) = %v, want %v", test.pattern, test.topic, got, test.want)
			}
		})
	}
}

func TestIngestReturnsStoreErrors(t *testing.T) {
	ctx := context.Background()
	brokenStore := &errorStore{recordingStore: newRecordingStore(), err: errors.New("store unavailable")}
	srv := New(brokenStore, nil, &router.Router{})
	if err := srv.Ingest(ctx, core.Event{ID: "event", Topic: "orders"}, "source"); err == nil {
		t.Fatal("Ingest() error = nil, want store error")
	}
}

type errorStore struct {
	*recordingStore
	err error
}

func (s *errorStore) HasEvent(context.Context, string) (bool, error) { return false, s.err }

func TestIngestPreservesProvidedTimestamp(t *testing.T) {
	provided := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	store := newRecordingStore()
	srv := New(store, nil, &router.Router{})
	if err := srv.Ingest(context.Background(), core.Event{ID: "event", Topic: "orders", Timestamp: provided}, ""); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(store.events["event"].Timestamp, provided) {
		t.Fatalf("stored timestamp = %v, want %v", store.events["event"].Timestamp, provided)
	}
}

func TestHealthIncludesSubscriptionCounts(t *testing.T) {
	first := &recordingBackend{name: "first"}
	second := &recordingBackend{name: "second"}
	srv := New(newRecordingStore(), map[string]backend.Backend{
		"first": first, "second": second,
	}, &router.Router{})

	for _, body := range []string{
		`{"backend":"first","topic":"orders"}`,
		`{"backend":"first","topic":"payments"}`,
		`{"backend":"second","topic":"alerts"}`,
	} {
		recorder := httptest.NewRecorder()
		srv.createSub(recorder, httptest.NewRequest("POST", "/api/v1/subscriptions", strings.NewReader(body)))
		if recorder.Code != 201 {
			t.Fatalf("createSub() status = %d, want 201; body: %s", recorder.Code, recorder.Body)
		}
	}

	recorder := httptest.NewRecorder()
	srv.health(recorder, httptest.NewRequest("GET", "/health", nil))
	var response struct {
		BackendDetails map[string]map[string]int `json:"backend_details"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if got := response.BackendDetails["first"]["subscriptions"]; got != 2 {
		t.Errorf("first backend subscriptions = %d, want 2", got)
	}
	if got := response.BackendDetails["second"]["subscriptions"]; got != 1 {
		t.Errorf("second backend subscriptions = %d, want 1", got)
	}
}

func TestPublishPropagatesCorrelationIDToEventHeaders(t *testing.T) {
	b := &recordingBackend{name: "backend"}
	srv := New(newRecordingStore(), map[string]backend.Backend{"backend": b}, &router.Router{})
	request := httptest.NewRequest("POST", "/api/v1/events", strings.NewReader(
		`{"topic":"orders.created","backend":"backend","headers":{"X-Correlation-Id":"event-id"},"payload":{"id":1}}`,
	))
	request.Header.Set(correlationIDHeader, "request-id")
	recorder := httptest.NewRecorder()

	srv.Handler(nil).ServeHTTP(recorder, request)

	if recorder.Code != 202 {
		t.Fatalf("publish() status = %d, want 202; body: %s", recorder.Code, recorder.Body)
	}

	if got := recorder.Header().Get(correlationIDHeader); got != "request-id" {
		t.Errorf("response correlation ID = %q, want %q", got, "request-id")
	}
	if len(b.events) != 1 {
		t.Fatalf("backend received %d events, want 1", len(b.events))
	}
	if got := b.events[0].Headers[correlationIDHeader]; got != "request-id" {
		t.Errorf("event correlation ID = %q, want %q", got, "request-id")
	}
}

func TestPublishReportsAsyncDeliveryAsQueued(t *testing.T) {
	b := &asyncRecordingBackend{recordingBackend: &recordingBackend{name: "upstream"}}
	srv := New(newRecordingStore(), map[string]backend.Backend{"upstream": b}, &router.Router{})
	request := httptest.NewRequest("POST", "/api/v1/events", strings.NewReader(
		`{"topic":"orders.created","backend":"upstream","payload":{"id":1}}`,
	))
	recorder := httptest.NewRecorder()
	srv.Handler(nil).ServeHTTP(recorder, request)
	if recorder.Code != 202 {
		t.Fatalf("publish() status = %d, want 202; body: %s", recorder.Code, recorder.Body)
	}
	var result core.PublishResult
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Deliveries) != 1 || result.Deliveries[0].Status != "queued" {
		t.Fatalf("deliveries = %#v; want one queued delivery", result.Deliveries)
	}
}
