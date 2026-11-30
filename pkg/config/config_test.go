package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAppliesDefaultsAndLoadsRabbitMQTLS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	data := []byte("server: {}\ndatabase: {}\nbackends:\n  rabbitmq:\n    - name: secure-rabbit\n      url: amqps://localhost:5671/\n      force_tls: true\n      tls:\n        ca_file: /etc/certs/ca.pem\n        min_version: TLS1.2\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Listen != ":8080" || cfg.Database.Path != "./data/events.db" || cfg.Database.RetentionDays != 30 {
		t.Fatalf("unexpected defaults: listen=%q path=%q retention=%d", cfg.Server.Listen, cfg.Database.Path, cfg.Database.RetentionDays)
	}
	if len(cfg.Backends.RabbitMQ) != 1 {
		t.Fatalf("loaded %d RabbitMQ backends, want 1", len(cfg.Backends.RabbitMQ))
	}
	rabbit := cfg.Backends.RabbitMQ[0]
	if rabbit.Name != "secure-rabbit" || !rabbit.ForceTLS || rabbit.TLS == nil {
		t.Fatalf("RabbitMQ TLS configuration was not loaded: %#v", rabbit)
	}
	if rabbit.TLS.CAFile != "/etc/certs/ca.pem" || rabbit.TLS.MinVersion != "TLS1.2" {
		t.Fatalf("unexpected RabbitMQ TLS fields: %#v", rabbit.TLS)
	}
}

func TestLoadReturnsErrorForMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml"), false); err == nil {
		t.Fatal("Load() error = nil, want missing-file error")
	}
}

func TestLoadMailBackendConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mail.yaml")
	data := []byte("backends:\n  mail:\n    - name: alerts\n      url: smtp://smtp.example.test:587\n      from: gateway@example.test\n      to: [ops@example.test]\n      username: gateway\n      password: secret\n      subject_prefix: '[event]'\n      force_tls: true\n      tls:\n        min_version: TLS1.2\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Backends.Mail) != 1 {
		t.Fatalf("loaded %d mail backends, want 1", len(cfg.Backends.Mail))
	}
	mail := cfg.Backends.Mail[0]
	if mail.Name != "alerts" || mail.URL != "smtp://smtp.example.test:587" || mail.From != "gateway@example.test" {
		t.Fatalf("unexpected mail backend config: %#v", mail)
	}
	if len(mail.To) != 1 || mail.To[0] != "ops@example.test" || mail.Username != "gateway" || mail.Password != "secret" {
		t.Fatalf("mail recipients or credentials were not loaded: %#v", mail)
	}
	if !mail.ForceTLS || mail.TLS == nil || mail.TLS.MinVersion != "TLS1.2" || mail.SubjectPrefix != "[event]" {
		t.Fatalf("mail TLS/subject configuration was not loaded: %#v", mail)
	}
}

func TestExpandEnv(t *testing.T) {
	t.Setenv("EVENTGATEWAY_TEST_VALUE", "expanded")
	got := string(ExpandEnv([]byte("value: ${EVENTGATEWAY_TEST_VALUE}")))
	if got != "value: expanded" {
		t.Fatalf("ExpandEnv() = %q, want expanded value", got)
	}
}
