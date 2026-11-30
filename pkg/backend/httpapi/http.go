package httpapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/cyd01/eventgateway/pkg/backend"
	"github.com/cyd01/eventgateway/pkg/config"
	"github.com/cyd01/eventgateway/pkg/core"
	"github.com/cyd01/eventgateway/pkg/helper"
	"github.com/cyd01/eventgateway/pkg/store"
)

type Config struct {
	Name              string
	URL               string
	Method            string
	Headers           map[string]string
	Timeout           time.Duration
	Workers           int
	RetryInitialDelay time.Duration
	RetryMaxDelay     time.Duration
	ForceTLS          bool
	TLS               config.TLSConfig
}

type Backend struct {
	cfg    Config
	store  store.Store
	queue  store.DeliveryQueue
	client *http.Client
	wake   chan struct{}

	mu        sync.Mutex
	cancel    context.CancelFunc
	connected bool
	workers   sync.WaitGroup
}

var _ backend.Backend = (*Backend)(nil)
var _ backend.AsyncPublisher = (*Backend)(nil)

func New(cfg Config, persistence store.Store) *Backend {
	if cfg.Method == "" {
		cfg.Method = http.MethodPost
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.RetryInitialDelay <= 0 {
		cfg.RetryInitialDelay = time.Second
	}
	if cfg.RetryMaxDelay <= 0 {
		cfg.RetryMaxDelay = time.Minute
	}
	queue, _ := persistence.(store.DeliveryQueue)
	return &Backend{cfg: cfg, store: persistence, queue: queue, wake: make(chan struct{}, cfg.Workers)}
}

func (b *Backend) Name() string {
	return b.cfg.Name
}

func (b *Backend) IsAsync() bool {
	return true
}

func (b *Backend) Connect(parent context.Context) error {
	if b.cfg.Name == "" {
		return fmt.Errorf("HTTP backend name is required")
	}
	if b.store == nil || b.queue == nil {
		return fmt.Errorf("HTTP backend %q requires a durable delivery queue", b.cfg.Name)
	}
	if b.cfg.RetryInitialDelay > b.cfg.RetryMaxDelay {
		return fmt.Errorf("HTTP backend %q retry initial delay exceeds its maximum delay", b.cfg.Name)
	}
	target, err := url.ParseRequestURI(b.cfg.URL)
	if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return fmt.Errorf("HTTP backend %q requires an absolute http or https URL", b.cfg.Name)
	}
	if target.User != nil {
		return fmt.Errorf("HTTP backend %q URL must not contain credentials; configure authorization headers instead", b.cfg.Name)
	}
	if b.cfg.ForceTLS && target.Scheme != "https" {
		return fmt.Errorf("HTTP backend %q has force_tls enabled but its URL is not HTTPS", b.cfg.Name)
	}
	if target.Scheme != "https" && (b.cfg.TLS.CAFile != "" || b.cfg.TLS.CertFile != "" || b.cfg.TLS.KeyFile != "" || b.cfg.TLS.CRLFile != "" || b.cfg.TLS.OCSPURL != "" || b.cfg.TLS.MinVersion != "" || b.cfg.TLS.Insecure) {
		return fmt.Errorf("HTTP backend %q has TLS options configured for a non-HTTPS URL", b.cfg.Name)
	}
	if !isValidHTTPMethod(b.cfg.Method) {
		return fmt.Errorf("HTTP backend %q has invalid method %q", b.cfg.Name, b.cfg.Method)
	}
	if b.cfg.Workers < 1 {
		return fmt.Errorf("HTTP backend %q must have at least one worker", b.cfg.Name)
	}

	var tlsConfig *tls.Config
	if target.Scheme == "https" {
		tlsConfig, err = helper.BuildTLSConfigForHTTP(
			b.cfg.TLS.Insecure, target.Hostname(), b.cfg.TLS.CAFile,
			b.cfg.TLS.CertFile, b.cfg.TLS.KeyFile, b.cfg.TLS.CRLFile,
			b.cfg.TLS.OCSPURL, b.cfg.TLS.MinVersion, b.cfg.TLS.KeyPassphrase,
		)
		if err != nil {
			return fmt.Errorf("configure TLS for HTTP backend %q: %w", b.cfg.Name, err)
		}
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: b.cfg.Timeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       tlsConfig,
		TLSHandshakeTimeout:   b.cfg.Timeout,
		ResponseHeaderTimeout: b.cfg.Timeout,
		IdleConnTimeout:       90 * time.Second,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   b.cfg.Timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.connected {
		return fmt.Errorf("HTTP backend %q is already connected", b.cfg.Name)
	}
	ctx, cancel := context.WithCancel(parent)
	b.cancel = cancel
	b.client = client
	b.connected = true
	for i := 0; i < b.cfg.Workers; i++ {
		b.workers.Add(1)
		go b.runWorker(ctx)
	}
	return nil
}

func (b *Backend) Publish(ctx context.Context, event core.Event) error {
	b.mu.Lock()
	connected := b.connected
	b.mu.Unlock()
	if !connected {
		return fmt.Errorf("HTTP backend %q is not connected", b.cfg.Name)
	}
	if err := b.queue.EnqueueDelivery(ctx, b.cfg.Name, event); err != nil {
		return fmt.Errorf("enqueue event for HTTP backend %q: %w", b.cfg.Name, err)
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
	return nil
}

func (b *Backend) Subscribe(context.Context, string, backend.MessageHandler) error {
	return fmt.Errorf("HTTP backend %q is outbound-only", b.cfg.Name)
}

func (b *Backend) Close() error {
	b.mu.Lock()
	cancel := b.cancel
	b.cancel = nil
	b.connected = false
	b.mu.Unlock()
	if cancel != nil {
		cancel()
		b.workers.Wait()
	}
	if b.client != nil {
		if transport, ok := b.client.Transport.(*http.Transport); ok {
			transport.CloseIdleConnections()
		}
	}
	return nil
}

func (b *Backend) runWorker(ctx context.Context) {
	defer b.workers.Done()
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	for {
		job, err := b.queue.ClaimDelivery(ctx, b.cfg.Name, b.cfg.Timeout+15*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("HTTP backend %q: claim delivery: %v", b.cfg.Name, err)
			if !waitForWorker(ctx, poll.C, b.wake) {
				return
			}
			continue
		}
		if job == nil {
			if !waitForWorker(ctx, poll.C, b.wake) {
				return
			}
			continue
		}
		b.deliver(ctx, *job)
	}
}

func (b *Backend) deliver(ctx context.Context, job store.DeliveryJob) {
	eventJSON, err := json.Marshal(job.Event)
	if err != nil {
		b.retry(ctx, job, fmt.Errorf("encode event envelope: %w", err))
		return
	}
	request, err := http.NewRequestWithContext(ctx, b.cfg.Method, b.cfg.URL, bytes.NewReader(eventJSON))
	if err != nil {
		b.finishFailure(ctx, job, fmt.Errorf("create upstream request: %w", err))
		return
	}
	for name, value := range b.cfg.Headers {
		request.Header.Set(name, value)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", job.Event.ID)

	response, err := b.client.Do(request)
	if err != nil {
		b.retry(ctx, job, fmt.Errorf("send event to upstream: %w", err))
		return
	}
	_, readErr := io.Copy(io.Discard, io.LimitReader(response.Body, 64*1024))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil {
		log.Printf("HTTP backend %q: read upstream response: read=%v close=%v", b.cfg.Name, readErr, closeErr)
	}
	if response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
		b.finishSuccess(ctx, job)
		return
	}
	err = fmt.Errorf("upstream returned HTTP %d", response.StatusCode)
	if response.StatusCode == http.StatusRequestTimeout || response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		b.retry(ctx, job, err)
		return
	}
	b.finishFailure(ctx, job, err)
}

func (b *Backend) finishSuccess(ctx context.Context, job store.DeliveryJob) {
	if err := b.store.SaveDelivery(ctx, job.Event.ID, core.Delivery{Backend: b.cfg.Name, Status: "published"}); err != nil {
		b.retry(ctx, job, fmt.Errorf("save delivery result: %w", err))
		return
	}
	if err := b.queue.CompleteDelivery(ctx, job.ID, job.LeaseToken); err != nil {
		log.Printf("HTTP backend %q: complete delivery %q: %v", b.cfg.Name, job.Event.ID, err)
	}
}

func (b *Backend) finishFailure(ctx context.Context, job store.DeliveryJob, deliveryErr error) {
	if err := b.store.SaveDelivery(ctx, job.Event.ID, core.Delivery{Backend: b.cfg.Name, Status: "error", Error: deliveryErr.Error()}); err != nil {
		log.Printf("HTTP backend %q: save failed delivery result for %q: %v", b.cfg.Name, job.Event.ID, err)
	}
	if err := b.queue.CompleteDelivery(ctx, job.ID, job.LeaseToken); err != nil {
		log.Printf("HTTP backend %q: complete failed delivery %q: %v", b.cfg.Name, job.Event.ID, err)
	}
}

func (b *Backend) retry(ctx context.Context, job store.DeliveryJob, deliveryErr error) {
	delay := retryDelay(b.cfg.RetryInitialDelay, b.cfg.RetryMaxDelay, job.Attempts)
	retryCtx := ctx
	var cancel context.CancelFunc
	if ctx.Err() != nil {
		retryCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		delay = 0
	}
	if err := b.queue.RetryDelivery(retryCtx, job.ID, job.LeaseToken, time.Now().Add(delay), deliveryErr.Error()); err != nil {
		log.Printf("HTTP backend %q: schedule retry for delivery %q after %v: %v", b.cfg.Name, job.Event.ID, deliveryErr, err)
	}
}

func retryDelay(initial, maximum time.Duration, attempts int) time.Duration {
	delay := initial
	for i := 1; i < attempts && delay < maximum; i++ {
		if delay > maximum/2 {
			return maximum
		}
		delay *= 2
	}
	if delay > maximum {
		return maximum
	}
	return delay
}

func isValidHTTPMethod(method string) bool {
	if method == "" || strings.TrimSpace(method) != method {
		return false
	}
	for _, char := range method {
		if char <= 32 || char >= 127 || strings.ContainsRune("()<>@,;:\\\"/[]?={}", char) {
			return false
		}
	}
	return true
}

func waitForWorker(ctx context.Context, poll <-chan time.Time, wake <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-poll:
		return true
	case <-wake:
		return true
	}
}
