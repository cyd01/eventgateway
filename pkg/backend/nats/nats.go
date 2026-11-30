package nats

import (
	"context"
	"encoding/json"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"

	"github.com/google/uuid"
	nats "github.com/nats-io/nats.go"
)

type Config struct {
	Name     string
	URL      string
	ForceTLS bool
	TLS      config.TLSConfig
}
type Client struct {
	cfg  Config
	c    *nats.Conn
	subs []*nats.Subscription
}

func New(cfg Config) *Client   { return &Client{cfg: cfg} }
func (c *Client) Name() string { return c.cfg.Name }
func (c *Client) Connect(ctx context.Context) error {
	opts := []nats.Option{nats.Name("event-gateway-" + c.cfg.Name), nats.MaxReconnects(-1)}
	if c.cfg.ForceTLS {
		tlsCfg, err := helper.BuildTLSConfigForDownstream(
			c.cfg.TLS.Insecure,
			c.cfg.TLS.CertFile,
			c.cfg.TLS.KeyFile,
			c.cfg.TLS.CAFile,
			"",
			"",
			c.cfg.TLS.MinVersion,
			c.cfg.TLS.KeyPassphrase,
		)
		if err != nil {
			return err
		}
		opts = append(opts, nats.Secure(tlsCfg))
	}
	nc, e := nats.Connect(c.cfg.URL, opts...)
	c.c = nc
	return e
}
func (c *Client) Publish(ctx context.Context, e core.Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return c.c.Publish(e.Topic, b)
}
func (c *Client) Subscribe(ctx context.Context, subject string, h backend.MessageHandler) error {
	s, err := c.c.Subscribe(subject, func(m *nats.Msg) {
		e := decodeEvent(m.Subject, m.Data)
		e.Source = c.Name()
		_ = h(ctx, e)
	})
	if err == nil {
		c.subs = append(c.subs, s)
	}
	return err
}

func decodeEvent(subject string, data []byte) core.Event {
	var event core.Event
	if err := json.Unmarshal(data, &event); err != nil || (event.ID == "" && event.Topic == "" && event.Payload == nil) {
		event = core.Event{ID: uuid.NewString(), Topic: subject, Timestamp: time.Now().UTC(), Payload: append(json.RawMessage(nil), data...)}
	}
	if event.Topic == "" {
		event.Topic = subject
	}
	return event
}

func (c *Client) Close() error {
	if c.c != nil {
		c.c.Drain()
		c.c.Close()
	}
	return nil
}
