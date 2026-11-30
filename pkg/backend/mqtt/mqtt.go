package mqtt

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
)

type Config struct {
	Name     string
	URL      string
	ClientID string
	QoS      byte
	ForceTLS bool
	TLS      config.TLSConfig
}
type Client struct {
	cfg Config
	c   mqtt.Client
}

func New(cfg Config) *Client   { return &Client{cfg: cfg} }
func (c *Client) Name() string { return c.cfg.Name }
func (c *Client) Connect(ctx context.Context) error {
	opts := mqtt.NewClientOptions().AddBroker(c.cfg.URL).SetClientID(c.cfg.ClientID).SetAutoReconnect(true).SetConnectRetry(true)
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
		opts.SetTLSConfig(tlsCfg)
	}
	c.c = mqtt.NewClient(opts)
	t := c.c.Connect()
	if !t.WaitTimeout(15 * time.Second) {
		return fmt.Errorf("mqtt connection timeout")
	}
	return t.Error()
}
func (c *Client) Publish(ctx context.Context, e core.Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	t := c.c.Publish(e.Topic, c.cfg.QoS, false, b)
	if !t.WaitTimeout(15 * time.Second) {
		return fmt.Errorf("mqtt publish timeout")
	}
	return t.Error()
}
func (c *Client) Subscribe(ctx context.Context, topic string, h backend.MessageHandler) error {
	t := c.c.Subscribe(topic, c.cfg.QoS, func(_ mqtt.Client, m mqtt.Message) {
		e := decodeEvent(m.Topic(), m.Payload())
		e.Source = c.Name()
		_ = h(ctx, e)
	})
	if !t.WaitTimeout(15 * time.Second) {
		return fmt.Errorf("mqtt subscribe timeout")
	}
	return t.Error()
}

func decodeEvent(topic string, payload []byte) core.Event {
	var event core.Event
	if err := json.Unmarshal(payload, &event); err != nil || (event.ID == "" && event.Topic == "" && event.Payload == nil) {
		event = core.Event{ID: uuid.NewString(), Topic: topic, Timestamp: time.Now().UTC(), Payload: append(json.RawMessage(nil), payload...)}
	}
	if event.Topic == "" {
		event.Topic = topic
	}
	return event
}

func (c *Client) Close() error {
	if c.c != nil && c.c.IsConnected() {
		c.c.Disconnect(250)
	}
	return nil
}
