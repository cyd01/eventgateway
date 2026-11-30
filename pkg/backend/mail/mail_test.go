package mail

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"mime/quotedprintable"
	"net"
	"net/http/httptest"
	"net/mail"
	"net/textproto"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
)

func TestPublishSendsEventOverSMTP(t *testing.T) {
	endpoint, messages := startTestSMTPServer(t, false, false)
	client := New(testConfig(endpoint, false))
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := core.Event{ID: "event-1", Topic: "alerts.critical", Payload: json.RawMessage(`{"level":"high"}`)}
	if err := client.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	assertDeliveredPayload(t, messages, event)
}

func TestPublishUsesRequiredSTARTTLS(t *testing.T) {
	endpoint, messages := startTestSMTPServer(t, true, false)
	client := New(testConfig(endpoint, true))
	client.cfg.TLS.Insecure = true
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := core.Event{ID: "starttls-event", Topic: "alerts.starttls", Payload: json.RawMessage(`{"secure":true}`)}
	if err := client.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	assertDeliveredPayload(t, messages, event)
}

func TestPublishRejectsSMTPWithoutRequiredSTARTTLS(t *testing.T) {
	endpoint, _ := startTestSMTPServer(t, false, false)
	client := New(testConfig(endpoint, true))
	client.cfg.TLS.Insecure = true
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := client.Publish(context.Background(), core.Event{ID: "insecure-event", Topic: "alerts.insecure", Payload: json.RawMessage(`{}`)})
	if err == nil || !strings.Contains(err.Error(), "does not support required STARTTLS") {
		t.Fatalf("Publish() error = %v, want required STARTTLS error", err)
	}
}

func TestPublishUsesImplicitSMTPS(t *testing.T) {
	endpoint, messages := startTestSMTPServer(t, false, true)
	client := New(testConfig(endpoint, false))
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := core.Event{ID: "smtps-event", Topic: "alerts.smtps", Payload: json.RawMessage(`{"secure":true}`)}
	if err := client.Publish(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	assertDeliveredPayload(t, messages, event)
}

func TestConnectValidatesAddressAndScheme(t *testing.T) {
	tests := []struct {
		name   string
		config Config
	}{
		{name: "unsupported scheme", config: Config{URL: "http://localhost", From: "sender@example.com", To: []string{"ops@example.com"}}},
		{name: "missing recipient", config: Config{URL: "smtp://localhost", From: "sender@example.com"}},
		{name: "invalid sender", config: Config{URL: "smtp://localhost", From: "bad address", To: []string{"ops@example.com"}}},
		{name: "invalid recipient", config: Config{URL: "smtp://localhost", From: "sender@example.com", To: []string{"bad address"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := New(test.config).Connect(context.Background()); err == nil {
				t.Fatal("Connect() error = nil, want configuration error")
			}
		})
	}
}

func TestSubscribeIsNotSupported(t *testing.T) {
	client := New(Config{Name: "outbound-mail"})
	err := client.Subscribe(context.Background(), "alerts.*", nil)
	if err == nil || !strings.Contains(err.Error(), "outbound-only") {
		t.Fatalf("Subscribe() error = %v, want outbound-only error", err)
	}
}

func TestMessageSanitizesTopicInSubject(t *testing.T) {
	client := New(Config{SubjectPrefix: "gateway"})
	client.from = &mail.Address{Address: "sender@example.com"}
	client.recipients = []*mail.Address{{Address: "ops@example.com"}}
	message, err := client.message(core.Event{Topic: "alerts\r\nBcc: attacker@example.com", Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(message, []byte("\r\nBcc: attacker@example.com\r\n")) {
		t.Fatalf("message contains injected header: %s", message)
	}
	if !bytes.Contains(message, []byte("Subject: gateway alerts Bcc: attacker@example.com\r\n")) {
		t.Fatalf("sanitized subject missing: %s", message)
	}
}

func testConfig(endpoint string, forceTLS bool) Config {
	return Config{
		Name: "mail-test", URL: endpoint, From: "Event Gateway <gateway@example.com>",
		To: []string{"Operations <ops@example.com>"}, SubjectPrefix: "[event]", ForceTLS: forceTLS,
		TLS: config.TLSConfig{Insecure: true},
	}
}

func startTestSMTPServer(t *testing.T, startTLS, implicitTLS bool) (string, <-chan []byte) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var certificate tls.Certificate
	if startTLS || implicitTLS {
		certServer := httptest.NewTLSServer(nil)
		certificate = certServer.TLS.Certificates[0]
		certServer.Close()
	}
	if implicitTLS {
		listener = tls.NewListener(listener, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
	}
	t.Cleanup(func() { _ = listener.Close() })

	messages := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		serveTestSMTP(conn, startTLS, implicitTLS, certificate, messages)
	}()
	parsed, err := url.Parse("smtp://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if implicitTLS {
		parsed.Scheme = "smtps"
	}
	return parsed.String(), messages
}

func serveTestSMTP(conn net.Conn, startTLS, implicitTLS bool, certificate tls.Certificate, messages chan<- []byte) {
	defer conn.Close()
	secure := implicitTLS
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	writeResponse := func(response string) bool {
		if _, err := fmt.Fprint(writer, response); err != nil {
			return false
		}
		return writer.Flush() == nil
	}
	if !writeResponse("220 localhost ESMTP\r\n") {
		return
	}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		command := strings.ToUpper(strings.TrimSpace(line))
		switch {
		case strings.HasPrefix(command, "EHLO "), strings.HasPrefix(command, "HELO "):
			if startTLS && !secure {
				if !writeResponse("250-localhost\r\n250-STARTTLS\r\n250 SIZE 1048576\r\n") {
					return
				}
			} else if !writeResponse("250-localhost\r\n250 SIZE 1048576\r\n") {
				return
			}
		case command == "STARTTLS":
			if !startTLS || secure || !writeResponse("220 Ready to start TLS\r\n") {
				return
			}
			tlsConn := tls.Server(conn, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})
			if tlsConn.Handshake() != nil {
				return
			}
			conn, secure = tlsConn, true
			reader, writer = bufio.NewReader(conn), bufio.NewWriter(conn)
		case strings.HasPrefix(command, "MAIL FROM:") || strings.HasPrefix(command, "RCPT TO:"):
			if !writeResponse("250 OK\r\n") {
				return
			}
		case command == "DATA":
			if !writeResponse("354 End data with <CR><LF>.<CR><LF>\r\n") {
				return
			}
			var message bytes.Buffer
			for {
				dataLine, readErr := reader.ReadString('\n')
				if readErr != nil {
					return
				}
				if dataLine == ".\r\n" {
					break
				}
				message.WriteString(dataLine)
			}
			messages <- message.Bytes()
			if !writeResponse("250 Message accepted\r\n") {
				return
			}
		case command == "QUIT":
			_ = writeResponse("221 Bye\r\n")
			return
		default:
			if !writeResponse("250 OK\r\n") {
				return
			}
		}
	}
}

func assertDeliveredPayload(t *testing.T, messages <-chan []byte, want core.Event) {
	t.Helper()
	var message []byte
	select {
	case message = <-messages:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SMTP message")
	}
	reader := textproto.NewReader(bufio.NewReader(bytes.NewReader(message)))
	header, err := reader.ReadMIMEHeader()
	if err != nil {
		t.Fatal(err)
	}
	if got := header.Get("To"); !strings.Contains(got, "ops@example.com") {
		t.Errorf("To header = %q, want configured recipient", got)
	}
	if got := header.Get("Subject"); !strings.Contains(got, "alerts.") {
		t.Errorf("Subject header = %q, want event topic", got)
	}
	if got := header.Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	encoded, err := io.ReadAll(reader.R)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := io.ReadAll(quotedPrintableReader(bytes.NewReader(encoded)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.TrimSpace(decoded), want.Payload) {
		t.Fatalf("mail body = %s, want payload %s", decoded, want.Payload)
	}
}

func quotedPrintableReader(reader io.Reader) io.Reader {
	return quotedprintable.NewReader(reader)
}
