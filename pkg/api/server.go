package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"
	"github.com/cyd01/eventgateway/pkg/router"
	"github.com/cyd01/eventgateway/pkg/store"

	"github.com/google/uuid"
)

type subscriber struct {
	ch      chan core.Event
	topic   string
	backend string
}
type Server struct {
	Store       store.Store
	Backends    map[string]backend.Backend
	Router      *router.Router
	mu          sync.Mutex
	subscribers map[string]subscriber
}

func New(s store.Store, b map[string]backend.Backend, r *router.Router) *Server {
	return &Server{Store: s, Backends: b, Router: r, subscribers: map[string]subscriber{}}
}

func (s *Server) Handler(tlsConfig *config.TLSConfig) http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /health", s.health)
	m.HandleFunc("POST /api/v1/events", s.publish)
	m.HandleFunc("GET /api/v1/events", s.events)
	m.HandleFunc("POST /api/v1/subscriptions", s.createSub)
	m.HandleFunc("GET /api/v1/subscriptions/{id}/events", s.pull)
	m.HandleFunc("GET /api/v1/subscriptions/{id}/stream", s.stream)
	m.HandleFunc("DELETE /api/v1/subscriptions/{id}", s.deleteSub)
	return CorrelationID("uuidv7", Logging(m))
}

// MakeTLSConfig creates a tls.Config from the provided TLSConfig.
func MakeTLSConfig(cfg *config.TLSConfig) (*tls.Config, error) {
	return helper.BuildTLSConfigForDownstream(
		cfg.Insecure,
		cfg.CertFile,
		cfg.KeyFile,
		cfg.CAFile,
		cfg.CRLFile,
		cfg.OCSPURL,
		cfg.MinVersion,
		cfg.KeyPassphrase,
	)
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	backendStats := make(map[string]any)
	subscriptionCounts := make(map[string]int)
	s.mu.Lock()
	for _, sub := range s.subscribers {
		subscriptionCounts[sub.backend]++
	}
	s.mu.Unlock()
	for name, b := range s.Backends {
		stats := map[string]any{"subscriptions": subscriptionCounts[name]}
		if mb, ok := b.(backend.MetricsBackend); ok {
			stats["pending_events"] = mb.PendingEvents()
		}
		if tp, ok := b.(backend.TopicProvider); ok {
			stats["topics"] = tp.Topics()
		}
		backendStats[name] = stats
	}
	write(w, 200, map[string]any{
		"status":          "ok",
		"backends":        len(s.Backends),
		"backend_details": backendStats,
	})
}

func (s *Server) publish(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Topic   string            `json:"topic"`
		Key     string            `json:"key"`
		Headers map[string]string `json:"headers"`
		Payload json.RawMessage   `json:"payload"`
		Backend string            `json:"backend,omitempty"`
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.Topic == "" || len(in.Payload) == 0 {
		http.Error(w, "invalid event: topic and payload are required", 400)
		return
	}
	e := core.Event{ID: uuid.NewString(), Topic: in.Topic, Key: in.Key, Headers: in.Headers, Payload: in.Payload, Timestamp: time.Now().UTC(), Source: "rest"}
	if correlationID := r.Header.Get(correlationIDHeader); correlationID != "" {
		if e.Headers == nil {
			e.Headers = map[string]string{}
		}
		e.Headers[correlationIDHeader] = correlationID
	}
	if err := s.Store.SaveEvent(r.Context(), e); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	targets := s.Router.Destinations(e, "")
	if in.Backend != "" {
		targets = []string{in.Backend}
	}
	result := core.PublishResult{Event: e, Deliveries: []core.Delivery{}}
	for _, name := range targets {
		b, ok := s.Backends[name]
		if !ok {
			result.Deliveries = append(result.Deliveries, core.Delivery{Backend: name, Status: "error", Error: "unknown backend"})
			continue
		}
		err := b.Publish(r.Context(), e)
		d := core.Delivery{Backend: name, Status: "published"}
		if async, ok := b.(backend.AsyncPublisher); ok && async.IsAsync() {
			d.Status = "queued"
		}
		if err != nil {
			d.Status = "error"
			d.Error = err.Error()
		}
		if err := s.Store.SaveDelivery(r.Context(), e.ID, d); err != nil {
			log.Printf("save delivery history for event %q and backend %q: %v", e.ID, name, err)
		}
		result.Deliveries = append(result.Deliveries, d)
	}
	s.broadcast(e)
	write(w, 202, result)
}
func (s *Server) Ingest(ctx context.Context, e core.Event, ingress string) error {
	if e.ID == "" {
		e.ID = uuid.NewString()
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	}
	if e.Source == "" {
		e.Source = ingress
	}
	exists, err := s.Store.HasEvent(ctx, e.ID)
	if err != nil {
		return err
	}
	if exists {
		return nil
	} // Event ID deduplication also prevents broker routing loops.
	if e.Headers == nil {
		e.Headers = map[string]string{}
	}
	path := e.Headers["x-event-gateway-path"]
	if path == "" {
		path = ingress
	} else if ingress != "" {
		path += "," + ingress
	}
	e.Headers["x-event-gateway-path"] = path
	if err := s.Store.SaveEvent(ctx, e); err != nil {
		return err
	}
	for _, name := range s.Router.Destinations(e, ingress) {
		if ingress != "" && strings.Contains(","+path+",", ","+name+",") {
			continue
		}
		b, ok := s.Backends[name]
		if !ok {
			continue
		}
		err := b.Publish(ctx, e)
		d := core.Delivery{Backend: name, Status: "published"}
		if async, ok := b.(backend.AsyncPublisher); ok && async.IsAsync() {
			d.Status = "queued"
		}
		if err != nil {
			d.Status = "error"
			d.Error = err.Error()
		}
		if err := s.Store.SaveDelivery(ctx, e.ID, d); err != nil {
			log.Printf("save delivery history for event %q and backend %q: %v", e.ID, name, err)
		}
	}
	s.broadcast(e)
	return nil
}
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	es, err := s.Store.GetEvents(r.Context(), r.URL.Query().Get("topic"), r.URL.Query().Get("after"), limit)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	write(w, 200, map[string]any{"events": es, "count": len(es)})
}
func (s *Server) createSub(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Backend string `json:"backend"`
		Topic   string `json:"topic"`
		Buffer  int    `json:"buffer"`
	}
	if json.NewDecoder(r.Body).Decode(&in) != nil || in.Backend == "" || in.Topic == "" {
		http.Error(w, "backend and topic are required", 400)
		return
	}
	b, ok := s.Backends[in.Backend]
	if !ok {
		http.Error(w, "unknown backend", 404)
		return
	}
	if in.Buffer < 1 || in.Buffer > 10000 {
		in.Buffer = 256
	}
	id := uuid.NewString()
	ch := make(chan core.Event, in.Buffer)
	s.mu.Lock()
	s.subscribers[id] = subscriber{ch: ch, topic: in.Topic, backend: in.Backend}
	s.mu.Unlock()
	err := b.Subscribe(context.Background(), in.Topic, func(ctx context.Context, e core.Event) error { return s.Ingest(ctx, e, in.Backend) })
	if err != nil {
		s.mu.Lock()
		delete(s.subscribers, id)
		s.mu.Unlock()
		http.Error(w, err.Error(), 502)
		return
	}
	write(w, 201, map[string]string{"id": id, "backend": in.Backend, "topic": in.Topic, "status": "active"})
}
func (s *Server) broadcast(e core.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sub := range s.subscribers {
		if !topicMatch(sub.topic, e.Topic) {
			continue
		}
		select {
		case sub.ch <- e:
		default:
		}
	}
}
func (s *Server) pull(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	sub, exists := s.subscribers[id]
	s.mu.Unlock()
	if !exists {
		http.Error(w, "subscription not found", 404)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 500 {
		limit = 50
	}
	out := []core.Event{}
	for len(out) < limit {
		select {
		case e := <-sub.ch:
			out = append(out, e)
		default:
			write(w, 200, map[string]any{"events": out, "count": len(out)})
			return
		}
	}
	write(w, 200, map[string]any{"events": out, "count": len(out)})
}
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	sub, exists := s.subscribers[id]
	s.mu.Unlock()
	if !exists {
		http.Error(w, "subscription not found", 404)
		return
	}
	f, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	for {
		select {
		case <-r.Context().Done():
			return
		case e, ok := <-sub.ch:
			if !ok {
				return
			}
			b, _ := json.Marshal(e)
			fmt.Fprintf(w, "id: %s\ndata: %s\n\n", e.ID, b)
			f.Flush()
		}
	}
}
func (s *Server) deleteSub(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	if sub, ok := s.subscribers[id]; ok {
		delete(s.subscribers, id)
		close(sub.ch)
	} else {
		s.mu.Unlock()
		http.Error(w, "subscription not found", 404)
		return
	}
	s.mu.Unlock()
	write(w, 200, map[string]string{"status": "deleted"})
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var _ = strings.TrimSpace

func topicMatch(pattern, topic string) bool {
	if pattern == topic || pattern == "#" || pattern == ">" {
		return true
	}
	sep := "."
	if strings.Contains(pattern, "/") || strings.Contains(topic, "/") {
		sep = "/"
	}
	p, t := strings.Split(pattern, sep), strings.Split(topic, sep)
	for i := 0; i < len(p); i++ {
		if p[i] == ">" || p[i] == "#" {
			return true
		}
		if i >= len(t) {
			return false
		}
		if p[i] != "*" && p[i] != "+" && p[i] != t[i] {
			return false
		}
	}
	return len(p) == len(t)
}
