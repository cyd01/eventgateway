package eventgateway

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cyd01/eventgateway/pkg/api"
	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/backend/httpapi"
	"github.com/cyd01/eventgateway/pkg/backend/kafka"
	"github.com/cyd01/eventgateway/pkg/backend/mail"
	"github.com/cyd01/eventgateway/pkg/backend/memory"
	"github.com/cyd01/eventgateway/pkg/backend/mqtt"
	"github.com/cyd01/eventgateway/pkg/backend/nats"
	"github.com/cyd01/eventgateway/pkg/backend/rabbitmq"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/router"
	"github.com/cyd01/eventgateway/pkg/store"
)

func Main() {
	resetApplicationFlags()
	configFile := flag.String("config", initFromEnv("", "CONFIG", "EVENTGATEWAY_CONFIG", "PROXY_CONFIG"), "configuration file")
	configExpand := flag.Bool("config-expand", false, "expand environment variables in configuration")

	flag.Parse()

	if *configFile == "" {
		if existsfile("/etc/eventgateway/config.yaml") {
			*configFile = "/etc/eventgateway/config.yaml"
		} else if existsfile("~/.eventgatewayrc") {
			*configFile = "~/.eventgatewayrc"
		} else if existsfile("./eventgatewayrc") {
			*configFile = "./eventgatewayrc"
		} else {
			log.Fatal("missing -config flag")
		}
	}

	Start(*configFile, *configExpand)
}

func Start(configFile string, expand bool) {
	cfg, err := config.Load(configFile, expand)
	must(err)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var st store.Store
	switch cfg.Database.Type {
	case "mongodb":
		st, err = store.OpenMongoDB(cfg.Database.MongoURI, cfg.Database.MongoDB)
	case "redis":
		st, err = store.OpenRedis(cfg.Database.RedisURL)
	case "null":
		st, err = store.OpenNull()
	default:
		st, err = store.OpenSQLite(cfg.Database.Path)
	}
	must(err)
	defer st.Close()
	if cfg.Database.Type != "null" {
		must(st.Prune(ctx, cfg.Database.RetentionDays))
	}
	backends := map[string]backend.Backend{}
	closeAll := func() {
		for _, b := range backends {
			_ = b.Close()
		}
	}
	defer closeAll()
	for _, x := range cfg.Backends.MQTT {
		b := mqtt.New(mqtt.Config{Name: x.Name, URL: x.URL, ClientID: x.ClientID, QoS: x.QoS})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.NATS {
		b := nats.New(nats.Config{Name: x.Name, URL: x.URL})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.Kafka {
		b := kafka.New(kafka.Config{Name: x.Name, Group: x.Group, Brokers: x.Brokers})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.RabbitMQ {
		var tlsConfig config.TLSConfig
		if x.TLS != nil {
			tlsConfig = *x.TLS
		}
		b := rabbitmq.New(rabbitmq.Config{
			Name: x.Name, URL: x.URL, Exchange: x.Exchange, QueuePrefix: x.QueuePrefix,
			ForceTLS: x.ForceTLS, TLS: tlsConfig,
		})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.Mail {
		var tlsConfig config.TLSConfig
		if x.TLS != nil {
			tlsConfig = *x.TLS
		}
		b := mail.New(mail.Config{
			Name: x.Name, URL: x.URL, From: x.From, To: x.To,
			Username: x.Username, Password: x.Password, SubjectPrefix: x.SubjectPrefix,
			ForceTLS: x.ForceTLS, TLS: tlsConfig,
		})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.Memory {
		b := memory.New(memory.Config{Name: x.Name, RetentionMinutes: x.RetentionMinutes})
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	for _, x := range cfg.Backends.HTTP {
		timeout := parseDuration(x.Timeout, 10*time.Second)
		retryInitialDelay := parseDuration(x.RetryInitialDelay, time.Second)
		retryMaxDelay := parseDuration(x.RetryMaxDelay, time.Minute)
		var tlsConfig config.TLSConfig
		if x.TLS != nil {
			tlsConfig = *x.TLS
		}
		b := httpapi.New(httpapi.Config{
			Name: x.Name, URL: x.URL, Method: x.Method, Headers: x.Headers,
			Timeout: timeout, Workers: x.Workers,
			RetryInitialDelay: retryInitialDelay, RetryMaxDelay: retryMaxDelay,
			ForceTLS: x.ForceTLS, TLS: tlsConfig,
		}, st)
		must(b.Connect(ctx))
		backends[x.Name] = b
	}
	rr := &router.Router{}
	for _, r := range cfg.Routes {
		rr.Rules = append(rr.Rules, router.Rule{Name: r.Name, From: r.From, Topic: r.Topic, To: r.To, Enabled: r.Enabled})
	}
	srv := api.New(st, backends, rr)
	// Static ingress subscriptions are established at startup. Runtime subscriptions can also be created through REST.
	for _, x := range cfg.Backends.MQTT {
		b := backends[x.Name]
		for _, topic := range x.Subscribe {
			must(b.Subscribe(ctx, topic, func(c context.Context, e core.Event) error { return srv.Ingest(c, e, x.Name) }))
		}
	}
	for _, x := range cfg.Backends.NATS {
		b := backends[x.Name]
		for _, topic := range x.Subscribe {
			must(b.Subscribe(ctx, topic, func(c context.Context, e core.Event) error { return srv.Ingest(c, e, x.Name) }))
		}
	}
	for _, x := range cfg.Backends.Kafka {
		b := backends[x.Name]
		for _, topic := range x.Subscribe {
			must(b.Subscribe(ctx, topic, func(c context.Context, e core.Event) error { return srv.Ingest(c, e, x.Name) }))
		}
	}
	for _, x := range cfg.Backends.RabbitMQ {
		b := backends[x.Name]
		for _, topic := range x.Subscribe {
			must(b.Subscribe(ctx, topic, func(c context.Context, e core.Event) error { return srv.Ingest(c, e, x.Name) }))
		}
	}
	for _, x := range cfg.Backends.Memory {
		b := backends[x.Name]
		for _, topic := range x.Subscribe {
			must(b.Subscribe(ctx, topic, func(c context.Context, e core.Event) error { return srv.Ingest(c, e, x.Name) }))
		}
	}
	h := srv.Handler(cfg.Server.TLS)
	httpSrv := &http.Server{Addr: cfg.Server.Listen, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("event-gateway listening on %s", cfg.Server.Listen)
		if cfg.Server.TLS != nil {
			tlsConfig, err := api.MakeTLSConfig(cfg.Server.TLS)
			if err != nil {
				log.Fatalf("failed to create TLS config: %v", err)
			}
			httpSrv.TLSConfig = tlsConfig
			if e := httpSrv.ListenAndServeTLS("", ""); e != nil && e != http.ErrServerClosed {
				log.Fatal(e)
			}
		} else {
			if e := httpSrv.ListenAndServe(); e != nil && e != http.ErrServerClosed {
				log.Fatal(e)
			}
		}
	}()
	<-ctx.Done()
	shutdown, c := context.WithTimeout(context.Background(), 10*time.Second)
	defer c()
	_ = httpSrv.Shutdown(shutdown)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func parseDuration(value string, fallback time.Duration) time.Duration {
	if value == "" {
		return fallback
	}
	duration, err := time.ParseDuration(value)
	must(err)
	return duration
}

func resetApplicationFlags() {
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
}

func initFromEnv(def string, args ...string) string {
	for _, v := range args {
		if len(os.Getenv(v)) > 0 {
			return os.Getenv(v)
		}
	}
	return def
}

func existsfile(path string) bool {
	fi, err := os.Stat(path)
	if err != nil {
		return false
	}
	if !fi.Mode().IsRegular() {
		return false
	}
	return true
}
