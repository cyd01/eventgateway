package config

import (
	"os"
	"time"

	"github.com/cyd01/eventgateway/pkg/helper"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server struct {
		Listen string     `yaml:"listen" json:"listen"`
		TLS    *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
	} `yaml:"server" json:"server"`
	Database struct {
		Type          string     `yaml:"type" json:"type"`
		Path          string     `yaml:"path" json:"path"`
		MongoURI      string     `yaml:"mongo_uri" json:"mongo_uri"`
		MongoDB       string     `yaml:"mongo_db" json:"mongo_db"`
		RedisURL      string     `yaml:"redis_url" json:"redis_url" sensitive:"true"`
		RetentionDays int        `yaml:"retention_days" json:"retention_days"`
		ForceTLS      bool       `yaml:"force_tls" json:"force_tls"`
		TLS           *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
	} `yaml:"database" json:"database"`
	Backends struct {
		// MQTT Configuration
		MQTT []struct {
			Name      string     `yaml:"name" json:"name"`
			URL       string     `yaml:"url" json:"url"`
			ClientID  string     `yaml:"client_id" json:"client_id"`
			QoS       byte       `yaml:"qos" json:"qos"`
			Subscribe []string   `yaml:"subscribe" json:"subscribe"`
			ForceTLS  bool       `yaml:"force_tls" json:"force_tls"`
			TLS       *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"mqtt" json:"mqtt"`
		// NATS Configuration
		NATS []struct {
			Name      string     `yaml:"name" json:"name"`
			URL       string     `yaml:"url" json:"url"`
			Subscribe []string   `yaml:"subscribe" json:"subscribe"`
			ForceTLS  bool       `yaml:"force_tls" json:"force_tls"`
			TLS       *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"nats" json:"nats"`
		// Kafka Configuration
		Kafka []struct {
			Name      string     `yaml:"name" json:"name"`
			Brokers   []string   `yaml:"brokers" json:"brokers"`
			Group     string     `yaml:"group" json:"group"`
			Subscribe []string   `yaml:"subscribe" json:"subscribe"`
			ForceTLS  bool       `yaml:"force_tls" json:"force_tls"`
			TLS       *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"kafka" json:"kafka"`
		RabbitMQ []struct {
			Name        string     `yaml:"name" json:"name"`
			URL         string     `yaml:"url" json:"url"`
			Exchange    string     `yaml:"exchange" json:"exchange"`
			QueuePrefix string     `yaml:"queue_prefix" json:"queue_prefix"`
			Subscribe   []string   `yaml:"subscribe" json:"subscribe"`
			ForceTLS    bool       `yaml:"force_tls" json:"force_tls"`
			TLS         *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"rabbitmq" json:"rabbitmq"`
		Mail []struct {
			Name          string     `yaml:"name" json:"name"`
			URL           string     `yaml:"url" json:"url"`
			From          string     `yaml:"from" json:"from"`
			To            []string   `yaml:"to" json:"to"`
			Username      string     `yaml:"username" json:"username"`
			Password      string     `yaml:"password,omitempty" json:"password,omitempty" sensitive:"true"`
			SubjectPrefix string     `yaml:"subject_prefix" json:"subject_prefix"`
			ForceTLS      bool       `yaml:"force_tls" json:"force_tls"`
			TLS           *TLSConfig `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"mail" json:"mail"`
		Memory []struct {
			Name             string   `yaml:"name" json:"name"`
			Subscribe        []string `yaml:"subscribe" json:"subscribe"`
			RetentionMinutes int      `yaml:"retention_minutes" json:"retention_minutes"`
		} `yaml:"memory" json:"memory"`
		HTTP []struct {
			Name              string            `yaml:"name" json:"name"`
			URL               string            `yaml:"url" json:"url"`
			Method            string            `yaml:"method,omitempty" json:"method,omitempty"`
			Headers           map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
			Timeout           string            `yaml:"timeout,omitempty" json:"timeout,omitempty"`
			Workers           int               `yaml:"workers,omitempty" json:"workers,omitempty"`
			RetryInitialDelay string            `yaml:"retry_initial_delay,omitempty" json:"retry_initial_delay,omitempty"`
			RetryMaxDelay     string            `yaml:"retry_max_delay,omitempty" json:"retry_max_delay,omitempty"`
			ForceTLS          bool              `yaml:"force_tls" json:"force_tls"`
			TLS               *TLSConfig        `yaml:"tls,omitempty" json:"tls,omitempty"`
		} `yaml:"http" json:"http"`
	} `yaml:"backends" json:"backends"`
	Routes []struct {
		Name    string   `yaml:"name" json:"name"`
		From    string   `yaml:"from" json:"from"`
		Topic   string   `yaml:"topic" json:"topic"`
		To      []string `yaml:"to" json:"to"`
		Enabled bool     `yaml:"enabled" json:"enabled"`
	} `yaml:"routes" json:"routes"`
}

type TLSConfig struct {
	Insecure      bool   `yaml:"insecure" json:"insecure"`
	CertFile      string `yaml:"cert_file" json:"cert_file"`
	KeyFile       string `yaml:"key_file" json:"key_file"`
	KeyPassphrase string `yaml:"key_passphrase,omitempty" json:"key_passphrase,omitempty" sensitive:"true"`
	MinVersion    string `yaml:"min_version,omitempty" json:"min_version,omitempty"`
	CAFile        string `yaml:"ca_file,omitempty" json:"ca_file,omitempty"`
	CRLFile       string `yaml:"crl_file,omitempty" json:"crl_file,omitempty"`
	OCSPURL       string `yaml:"ocsp_url,omitempty" json:"ocsp_url,omitempty"`
}

func Load(path string, expand bool) (Config, error) {
	var c Config
	b, e := helper.ReadFile(path)
	if e != nil {
		return c, e
	}
	if expand {
		b = ExpandEnv(b)
	}

	e = yaml.Unmarshal(b, &c)
	if c.Server.Listen == "" {
		c.Server.Listen = ":8080"
	}
	if c.Database.Path == "" {
		c.Database.Path = "./data/events.db"
	}
	if c.Database.RetentionDays == 0 {
		c.Database.RetentionDays = 30
	}
	return c, e
}

var _ = time.Second

// ExpandEnv remplace les variables $VAR ou ${VAR} par leur valeur.
// Si la variable n'existe pas, elle est remplacée par une chaîne vide.
func ExpandEnv(data []byte) []byte {
	return []byte(os.Expand(string(data), func(k string) string {
		return os.Getenv(k)
	}))
}
