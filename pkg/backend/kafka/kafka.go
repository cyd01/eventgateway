package kafka

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Name, Group string
	Brokers     []string
	Topics      []string
	ForceTLS    bool
	TLS         config.TLSConfig
}
type Client struct {
	cfg                Config
	producer, consumer *kgo.Client
}

func New(cfg Config) *Client   { return &Client{cfg: cfg} }
func (c *Client) Name() string { return c.cfg.Name }
func (c *Client) Connect(ctx context.Context) error {
	opts := []kgo.Opt{kgo.SeedBrokers(c.cfg.Brokers...)}
	if c.cfg.ForceTLS {
		tlsCfg, err := helper.BuildTLSConfigForDownstream(
			c.cfg.TLS.Insecure,
			c.cfg.TLS.CertFile,
			c.cfg.TLS.KeyFile,
			c.cfg.TLS.CAFile,
			c.cfg.TLS.CRLFile,
			c.cfg.TLS.OCSPURL,
			c.cfg.TLS.MinVersion,
			c.cfg.TLS.KeyPassphrase,
		)
		if err != nil {
			return err
		}
		opts = append(opts, kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
			d := &net.Dialer{}
			conn, err := d.DialContext(ctx, network, host)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(conn, tlsCfg)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				tlsConn.Close()
				return nil, err
			}
			return tlsConn, nil
		}))
	}
	p, e := kgo.NewClient(opts...)
	if e != nil {
		return e
	}
	c.producer = p
	return nil
}
func (c *Client) Publish(ctx context.Context, e core.Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	r := &kgo.Record{Topic: e.Topic, Key: []byte(e.Key), Value: b}
	return c.producer.ProduceSync(ctx, r).FirstErr()
}
func (c *Client) Subscribe(ctx context.Context, topic string, h backend.MessageHandler) error {
	if c.cfg.Group == "" {
		return fmt.Errorf("kafka backend %s: consumer group is required", c.Name())
	}
	if c.consumer != nil {
		return fmt.Errorf("kafka backend %s: only one configured subscription loop is supported", c.Name())
	}
	opts := []kgo.Opt{kgo.SeedBrokers(c.cfg.Brokers...), kgo.ConsumerGroup(c.cfg.Group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit()}
	if c.cfg.ForceTLS {
		tlsCfg, err := helper.BuildTLSConfigForDownstream(
			c.cfg.TLS.Insecure,
			c.cfg.TLS.CertFile,
			c.cfg.TLS.KeyFile,
			c.cfg.TLS.CAFile,
			"",
			c.cfg.TLS.OCSPURL,
			c.cfg.TLS.MinVersion,
			c.cfg.TLS.KeyPassphrase,
		)
		if err != nil {
			return err
		}
		opts = append(opts, kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
			d := &net.Dialer{}
			conn, err := d.DialContext(ctx, network, host)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(conn, tlsCfg)
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				tlsConn.Close()
				return nil, err
			}
			return tlsConn, nil
		}))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	c.consumer = cl
	go func() {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(t string, p int32, e error) { _ = e })
		fetches.EachRecord(func(r *kgo.Record) {
			e := decodeEvent(r.Topic, r.Key, r.Value)
			e.Source = c.Name()
			if h(ctx, e) == nil {
				cl.CommitRecords(ctx, r)
			}
		})
		if ctx.Err() != nil {
			return
		}
	}()
	return nil
}

func decodeEvent(topic string, key, value []byte) core.Event {
	var event core.Event
	if err := json.Unmarshal(value, &event); err != nil || (event.ID == "" && event.Topic == "" && event.Payload == nil) {
		event = core.Event{ID: uuid.NewString(), Topic: topic, Key: string(key), Timestamp: time.Now().UTC(), Payload: append(json.RawMessage(nil), value...)}
	}
	if event.Topic == "" {
		event.Topic = topic
	}
	if event.Key == "" {
		event.Key = string(key)
	}
	return event
}

func (c *Client) Close() error {
	if c.consumer != nil {
		c.consumer.Close()
	}
	if c.producer != nil {
		c.producer.Close()
	}
	return nil
}
