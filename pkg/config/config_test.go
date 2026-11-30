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

func TestLoadRedisDatabaseConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "redis.yaml")
	data := []byte("database:\n  type: redis\n  redis_url: redis://localhost:6379/2\n  retention_days: 7\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Database.Type != "redis" || cfg.Database.RedisURL != "redis://localhost:6379/2" || cfg.Database.RetentionDays != 7 {
		t.Fatalf("unexpected Redis database configuration: %#v", cfg.Database)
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

func TestLoadHTTPBackendConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "http.yaml")
	data := []byte(`backends:
  http:
    - name: fulfillment-api
      url: https://api.example.test/events
      method: POST
      headers:
        Authorization: Bearer ${API_TOKEN}
      timeout: 8s
      workers: 3
      retry_initial_delay: 2s
      retry_max_delay: 5m
      force_tls: true
      tls:
        cert_file: /certs/client.pem
        key_file: /certs/client-key.pem
        key_passphrase: secret
        min_version: TLS1.3
        ca_file: /certs/ca.pem
        crl_file: /certs/crl.pem
        ocsp_url: https://ocsp.example.test
`)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Backends.HTTP) != 1 {
		t.Fatalf("loaded %d HTTP backends, want 1", len(cfg.Backends.HTTP))
	}
	http := cfg.Backends.HTTP[0]
	if http.Name != "fulfillment-api" || http.URL != "https://api.example.test/events" ||
		http.Method != "POST" || http.Timeout != "8s" || http.Workers != 3 ||
		http.RetryInitialDelay != "2s" || http.RetryMaxDelay != "5m" || !http.ForceTLS {
		t.Fatalf("unexpected HTTP backend configuration: %#v", http)
	}
	if http.Headers["Authorization"] != "Bearer ${API_TOKEN}" {
		t.Fatalf("HTTP headers = %#v, want the literal environment reference", http.Headers)
	}
	if http.TLS == nil || http.TLS.CertFile != "/certs/client.pem" ||
		http.TLS.KeyFile != "/certs/client-key.pem" || http.TLS.KeyPassphrase != "secret" ||
		http.TLS.MinVersion != "TLS1.3" || http.TLS.CAFile != "/certs/ca.pem" ||
		http.TLS.CRLFile != "/certs/crl.pem" || http.TLS.OCSPURL != "https://ocsp.example.test" {
		t.Fatalf("HTTP TLS configuration was not fully loaded: %#v", http.TLS)
	}
}

func TestExpandEnv(t *testing.T) {
	t.Setenv("EVENTGATEWAY_TEST_VALUE", "expanded")
	got := string(ExpandEnv([]byte("value: ${EVENTGATEWAY_TEST_VALUE}")))
	if got != "value: expanded" {
		t.Fatalf("ExpandEnv() = %q, want expanded value", got)
	}
}
