package memory

import (
	"context"
	"sync"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/core"
)

type Config struct {
	Name             string
	RetentionMinutes int
}

type Client struct {
	cfg      Config
	mu       sync.RWMutex
	events   []core.Event
	handlers []handlerEntry
}

type handlerEntry struct {
	topic   string
	handler backend.MessageHandler
}

func New(cfg Config) *Client {
	return &Client{
		cfg:    cfg,
		events: make([]core.Event, 0),
	}
}

func (c *Client) Name() string { return c.cfg.Name }

func (c *Client) PendingEvents() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.events)
}

func (c *Client) Connect(ctx context.Context) error {
	return nil
}

func (c *Client) Publish(ctx context.Context, e core.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.events = append(c.events, e)

	// Cleanup old events
	retention := time.Duration(c.cfg.RetentionMinutes) * time.Minute
	cutoff := time.Now().Add(-retention)

	i := 0
	for i < len(c.events) && c.events[i].Timestamp.Before(cutoff) {
		i++
	}
	if i > 0 {
		c.events = c.events[i:]
	}

	// Trigger handlers
	for _, entry := range c.handlers {
		if entry.topic == e.Topic {
			_ = entry.handler(ctx, e)
		}
	}

	return nil
}

func (c *Client) Subscribe(ctx context.Context, topic string, h backend.MessageHandler) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. Replay existing events for this topic
	//cutoff := time.Now().Add(-time.Duration(c.cfg.RetentionMinutes) * time.Minute)
	for _, e := range c.events {
		if e.Topic == topic {
			_ = h(ctx, e)
		}
	}

	// 2. Register new handler for future events
	c.handlers = append(c.handlers, handlerEntry{topic: topic, handler: h})

	// In a real scenario, we might want to launch a goroutine that watches
	// for new events and calls the handlers.
	// This in-memory backend calls handlers directly from Publish.
	return nil
}

func (c *Client) Close() error {
	return nil
}
