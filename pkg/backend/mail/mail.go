package mail

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"mime"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"
)

type Config struct {
	Name, URL, From    string
	To                 []string
	Username, Password string
	SubjectPrefix      string
	ForceTLS           bool
	TLS                config.TLSConfig
}

type Client struct {
	cfg        Config
	scheme     string
	host       string
	address    string
	from       *mail.Address
	recipients []*mail.Address
	tlsConfig  *tls.Config
}

func New(cfg Config) *Client { return &Client{cfg: cfg} }

func (c *Client) Name() string { return c.cfg.Name }

func (c *Client) Connect(_ context.Context) error {
	parsedURL, err := url.Parse(c.cfg.URL)
	if err != nil {
		return fmt.Errorf("mail backend %s: parse URL: %w", c.Name(), err)
	}
	if parsedURL.Scheme != "smtp" && parsedURL.Scheme != "smtps" {
		return fmt.Errorf("mail backend %s: URL scheme must be smtp or smtps", c.Name())
	}
	if parsedURL.Hostname() == "" || parsedURL.User != nil || parsedURL.Path != "" && parsedURL.Path != "/" || parsedURL.RawQuery != "" || parsedURL.Fragment != "" {
		return fmt.Errorf("mail backend %s: URL must contain only an SMTP host and optional port", c.Name())
	}
	port := parsedURL.Port()
	if port == "" {
		if parsedURL.Scheme == "smtps" {
			port = "465"
		} else {
			port = "25"
		}
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return fmt.Errorf("mail backend %s: invalid SMTP port %q", c.Name(), port)
	}
	if c.cfg.From == "" || len(c.cfg.To) == 0 {
		return fmt.Errorf("mail backend %s: from and at least one recipient are required", c.Name())
	}
	from, err := mail.ParseAddress(c.cfg.From)
	if err != nil {
		return fmt.Errorf("mail backend %s: invalid sender address: %w", c.Name(), err)
	}
	recipients := make([]*mail.Address, 0, len(c.cfg.To))
	for _, value := range c.cfg.To {
		address, err := mail.ParseAddress(value)
		if err != nil {
			return fmt.Errorf("mail backend %s: invalid recipient address %q: %w", c.Name(), value, err)
		}
		recipients = append(recipients, address)
	}
	if c.cfg.Username == "" && c.cfg.Password != "" {
		return fmt.Errorf("mail backend %s: username is required when password is set", c.Name())
	}

	tlsConfig, err := helper.BuildTLSConfigForUpstream(
		c.cfg.TLS.Insecure,
		parsedURL.Hostname(),
		c.cfg.TLS.CAFile,
		c.cfg.TLS.CertFile,
		c.cfg.TLS.KeyFile,
		c.cfg.TLS.KeyPassphrase,
	)
	if err != nil {
		return fmt.Errorf("mail backend %s: configure TLS: %w", c.Name(), err)
	}
	tlsConfig.MinVersion = tls.VersionTLS12
	if c.cfg.TLS.MinVersion != "" {
		tlsConfig.MinVersion, err = helper.ParseTLSVersion(c.cfg.TLS.MinVersion)
		if err != nil {
			return fmt.Errorf("mail backend %s: configure TLS: %w", c.Name(), err)
		}
	}
	c.scheme = parsedURL.Scheme
	c.host = parsedURL.Hostname()
	c.address = net.JoinHostPort(c.host, port)
	c.from = from
	c.recipients = recipients
	c.tlsConfig = tlsConfig
	return nil
}

func (c *Client) Publish(ctx context.Context, event core.Event) error {
	if c.tlsConfig == nil {
		return fmt.Errorf("mail backend %s: not connected", c.Name())
	}
	body, err := c.message(event)
	if err != nil {
		return err
	}
	conn, err := (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, "tcp", c.address)
	if err != nil {
		return fmt.Errorf("mail backend %s: connect to SMTP server: %w", c.Name(), err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stopCancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopCancel()

	if c.scheme == "smtps" {
		tlsConn := tls.Client(conn, c.tlsConfig.Clone())
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("mail backend %s: SMTPS handshake: %w", c.Name(), err)
		}
		conn = tlsConn
	}
	client, err := smtp.NewClient(conn, c.host)
	if err != nil {
		return fmt.Errorf("mail backend %s: SMTP greeting: %w", c.Name(), err)
	}
	defer client.Close()

	if c.scheme == "smtp" {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(c.tlsConfig.Clone()); err != nil {
				return fmt.Errorf("mail backend %s: STARTTLS: %w", c.Name(), err)
			}
		} else if c.cfg.ForceTLS || c.cfg.Username != "" {
			return fmt.Errorf("mail backend %s: SMTP server does not support required STARTTLS", c.Name())
		}
	}
	if c.cfg.Username != "" {
		if err := client.Auth(smtp.PlainAuth("", c.cfg.Username, c.cfg.Password, c.host)); err != nil {
			return fmt.Errorf("mail backend %s: SMTP authentication: %w", c.Name(), err)
		}
	}
	if err := client.Mail(c.from.Address); err != nil {
		return fmt.Errorf("mail backend %s: set sender: %w", c.Name(), err)
	}
	for _, recipient := range c.recipients {
		if err := client.Rcpt(recipient.Address); err != nil {
			return fmt.Errorf("mail backend %s: set recipient %q: %w", c.Name(), recipient.Address, err)
		}
	}
	writer, err := client.Data()
	if err != nil {
		return fmt.Errorf("mail backend %s: start message data: %w", c.Name(), err)
	}
	if _, err := writer.Write(body); err != nil {
		_ = writer.Close()
		return fmt.Errorf("mail backend %s: write message: %w", c.Name(), err)
	}
	if err := writer.Close(); err != nil {
		return fmt.Errorf("mail backend %s: submit message: %w", c.Name(), err)
	}
	return nil
}

func (c *Client) Subscribe(context.Context, string, backend.MessageHandler) error {
	return fmt.Errorf("mail backend %s: SMTP is outbound-only and does not support subscriptions", c.Name())
}

func (c *Client) message(event core.Event) ([]byte, error) {
	if !json.Valid(event.Payload) {
		return nil, fmt.Errorf("mail backend %s: event payload must be valid JSON", c.Name())
	}
	subject := event.Topic
	if c.cfg.SubjectPrefix != "" {
		subject = c.cfg.SubjectPrefix + " " + subject
	}
	subject = strings.Join(strings.Fields(strings.NewReplacer("\r", " ", "\n", " ").Replace(subject)), " ")

	var message bytes.Buffer
	fmt.Fprintf(&message, "From: %s\r\n", c.from.String())
	to := make([]string, len(c.recipients))
	for i, recipient := range c.recipients {
		to[i] = recipient.String()
	}
	fmt.Fprintf(&message, "To: %s\r\n", strings.Join(to, ", "))
	fmt.Fprintf(&message, "Subject: %s\r\n", mime.QEncoding.Encode("UTF-8", subject))
	message.WriteString("MIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n")
	encoder := quotedprintable.NewWriter(&message)
	if _, err := encoder.Write(event.Payload); err != nil {
		return nil, err
	}
	if err := encoder.Close(); err != nil {
		return nil, err
	}
	return message.Bytes(), nil
}

func (c *Client) Close() error { return nil }
