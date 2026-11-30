package rabbitmq

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Config struct {
	Name, URL, Exchange, QueuePrefix string
	ForceTLS                         bool
	TLS                              config.TLSConfig
}

type Client struct {
	cfg           Config
	conn          *amqp.Connection
	publisher     *amqp.Channel
	confirms      <-chan amqp.Confirmation
	subscriptions []*amqp.Channel
	publishMu     sync.Mutex
	subMu         sync.Mutex
}

func New(cfg Config) *Client {
	if cfg.Exchange == "" {
		cfg.Exchange = "eventgateway"
	}
	if cfg.QueuePrefix == "" {
		cfg.QueuePrefix = "eventgateway." + cfg.Name
	}
	return &Client{cfg: cfg}
}

func (c *Client) Name() string { return c.cfg.Name }

func (c *Client) Connect(ctx context.Context) error {
	var conn *amqp.Connection
	var err error
	if c.cfg.ForceTLS {
		parsedURL, parseErr := url.Parse(c.cfg.URL)
		if parseErr != nil {
			return fmt.Errorf("rabbitmq backend %s: parse URL: %w", c.Name(), parseErr)
		}
		if parsedURL.Scheme != "amqps" {
			return fmt.Errorf("rabbitmq backend %s: force_tls requires an amqps:// URL", c.Name())
		}
		tlsConfig, tlsErr := helper.BuildTLSConfigForDownstream(
			c.cfg.TLS.Insecure,
			c.cfg.TLS.CertFile,
			c.cfg.TLS.KeyFile,
			c.cfg.TLS.CAFile,
			c.cfg.TLS.CRLFile,
			c.cfg.TLS.OCSPURL,
			c.cfg.TLS.MinVersion,
			c.cfg.TLS.KeyPassphrase,
		)
		if tlsErr != nil {
			return fmt.Errorf("rabbitmq backend %s: configure TLS: %w", c.Name(), tlsErr)
		}
		if tlsConfig.ServerName == "" {
			tlsConfig.ServerName = parsedURL.Hostname()
		}
		conn, err = amqp.DialTLS(c.cfg.URL, tlsConfig)
	} else {
		conn, err = amqp.Dial(c.cfg.URL)
	}
	if err != nil {
		return fmt.Errorf("rabbitmq backend %s: connect: %w", c.Name(), err)
	}
	c.conn = conn

	channel, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("rabbitmq backend %s: open publisher channel: %w", c.Name(), err)
	}
	if err := channel.ExchangeDeclare(c.cfg.Exchange, "topic", true, false, false, false, nil); err != nil {
		channel.Close()
		conn.Close()
		return fmt.Errorf("rabbitmq backend %s: declare exchange: %w", c.Name(), err)
	}
	if err := channel.Confirm(false); err != nil {
		channel.Close()
		conn.Close()
		return fmt.Errorf("rabbitmq backend %s: enable publisher confirms: %w", c.Name(), err)
	}
	c.publisher = channel
	c.confirms = channel.NotifyPublish(make(chan amqp.Confirmation, 1))
	return nil
}

func (c *Client) Publish(ctx context.Context, event core.Event) error {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()

	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if c.publisher == nil {
		return fmt.Errorf("rabbitmq backend %s: not connected", c.Name())
	}
	if err := c.publisher.PublishWithContext(ctx, c.cfg.Exchange, event.Topic, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    event.ID,
		Timestamp:    event.Timestamp,
		Headers:      stringHeaders(event.Headers),
		Body:         body,
	}); err != nil {
		return err
	}
	confirmation, ok := <-c.confirms
	if !ok {
		return fmt.Errorf("rabbitmq backend %s: publisher channel closed before confirmation", c.Name())
	}
	if !confirmation.Ack {
		return fmt.Errorf("rabbitmq backend %s: broker negatively acknowledged publication", c.Name())
	}
	return nil
}

func (c *Client) Subscribe(ctx context.Context, topic string, handler backend.MessageHandler) error {
	if c.conn == nil {
		return fmt.Errorf("rabbitmq backend %s: not connected", c.Name())
	}
	channel, err := c.conn.Channel()
	if err != nil {
		return err
	}
	queueName := c.queueName(topic)
	queue, err := channel.QueueDeclare(queueName, true, false, false, false, nil)
	if err != nil {
		channel.Close()
		return err
	}
	if err := channel.QueueBind(queue.Name, topic, c.cfg.Exchange, false, nil); err != nil {
		channel.Close()
		return err
	}
	deliveries, err := channel.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		channel.Close()
		return err
	}
	c.subMu.Lock()
	c.subscriptions = append(c.subscriptions, channel)
	c.subMu.Unlock()
	go func() {
		defer channel.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case delivery, ok := <-deliveries:
				if !ok {
					return
				}
				event := decodeEvent(delivery.RoutingKey, delivery.Body)
				event.Source = c.Name()
				if handler(ctx, event) == nil {
					_ = delivery.Ack(false)
				} else {
					_ = delivery.Nack(false, true)
				}
			}
		}
	}()
	return nil
}

func (c *Client) queueName(topic string) string {
	hash := sha256.Sum256([]byte(topic))
	return fmt.Sprintf("%s.%x", c.cfg.QueuePrefix, hash[:8])
}

func decodeEvent(topic string, body []byte) core.Event {
	var event core.Event
	if err := json.Unmarshal(body, &event); err != nil || (event.ID == "" && event.Topic == "" && event.Payload == nil) {
		return core.Event{Topic: topic, Timestamp: time.Now().UTC(), Payload: append(json.RawMessage(nil), body...)}
	}
	if event.Topic == "" {
		event.Topic = topic
	}
	return event
}

func stringHeaders(headers map[string]string) amqp.Table {
	if len(headers) == 0 {
		return nil
	}
	table := make(amqp.Table, len(headers))
	for key, value := range headers {
		table[key] = value
	}
	return table
}

func (c *Client) Close() error {
	c.subMu.Lock()
	subscriptions := c.subscriptions
	c.subscriptions = nil
	c.subMu.Unlock()
	for _, channel := range subscriptions {
		_ = channel.Close()
	}
	if c.publisher != nil {
		_ = c.publisher.Close()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
