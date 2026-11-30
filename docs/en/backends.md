# Backends

[← Index](README.md) · [Français](../fr/backends.md)

## Backend configuration examples

Add one or more backends under the `backends` key. These are configuration fragments: when combining them, put their entries under a single `backends` key.

**MQTT** (Mosquitto from the compose file listens on `localhost:1883`):

```yaml
backends:
  mqtt:
    - name: "mqtt-local"
      url: "tcp://localhost:1883"
      client_id: "event-gateway"
      qos: 1
      subscribe:
        - "sensors/+/temperature"
```

**NATS**:

```yaml
backends:
  nats:
    - name: "nats-local"
      url: "nats://localhost:4222"
      subscribe:
        - "orders.>"
```

**Kafka-compatible broker** (the compose file starts Redpanda on `localhost:9092`):

```yaml
backends:
  kafka:
    - name: "kafka-local"
      brokers: ["localhost:9092"]
      group: "event-gateway"
      subscribe:
        - "gateway-events"
```

**RabbitMQ** (the compose file listens on `localhost:5672`; its management UI listens on `localhost:15672`):

```yaml
backends:
  rabbitmq:
    - name: "rabbitmq-local"
      url: "amqp://guest:guest@localhost:5672/"
      exchange: "eventgateway"
      queue_prefix: "eventgateway.rabbitmq-local"
      subscribe:
        - "orders.*"
```

RabbitMQ declares a durable topic exchange and durable queues. Publications are persistent and use publisher confirms; a confirm means the broker accepted the message, not that a consumer processed it. Each subscribed topic pattern gets a durable queue named from `queue_prefix` and a topic hash. Instances using the same queue prefix and pattern compete for messages; choose different prefixes for independent copies. RabbitMQ topic patterns use `*` for one word and `#` for zero or more words. Deliveries are acknowledged after local ingress handling succeeds and immediately requeued after a handler error, so repeated errors can cause repeated delivery. Handler errors are not sent to a dead-letter queue by the current implementation. Queues and broker consumers created by runtime subscriptions outlive the REST subscription buffer; deleting the REST subscription does not cancel the broker consumer. Remove unused durable queues through RabbitMQ administration. The backend does not automatically reconnect after a broker connection loss. For a TLS-enabled broker, set `force_tls: true`, use an `amqps://` URL, and configure the `tls` block; see the [configuration reference](reference.md#tls-settings).

**SMTP/SMTPS email** (outbound-only backend):

```yaml
backends:
  mail:
    - name: "smtp-alerts"
      url: "smtp://smtp.example.com:587"
      from: "Event Gateway <gateway@example.com>"
      to: ["ops@example.com"]
      username: "${SMTP_USERNAME}"
      password: "${SMTP_PASSWORD}"
      subject_prefix: "[event]"
      force_tls: true
      tls:
        min_version: "TLS1.2"
```

`smtp://` opens an SMTP connection and negotiates STARTTLS if offered by the server; `force_tls: true` requires STARTTLS. `smtps://` uses implicit TLS, typically on port 465. Credentials are only sent after TLS is established. Pass `-config-expand` to expand environment variables in YAML. Each publish opens a connection, sends the JSON payload as a plain-text email body, and puts the topic in the subject. SMTP server acceptance does not guarantee final delivery. This backend does not receive email and does not support `Subscribe`.

**HTTP API** (outbound-only, durable delivery):

```yaml
database:
  type: sqlite
  path: ./data/events.db

backends:
  http:
    - name: "fulfillment-api"
      url: "https://api.example.com/events"
      method: POST
      headers:
        Authorization: "Bearer ${API_TOKEN}"
      timeout: 10s
      workers: 2
      retry_initial_delay: 1s
      retry_max_delay: 1m
      force_tls: true
      tls:
        ca_file: "/etc/eventgateway/tls/api-ca.pem"
        cert_file: "/etc/eventgateway/tls/client.pem"
        key_file: "/etc/eventgateway/tls/client-key.pem"
        min_version: "TLS1.2"
```

The HTTP backend posts the complete event envelope as JSON, including its `payload`. Publishing enqueues the event in the configured SQLite, MongoDB, or Redis store and returns without waiting for the remote API. `database.type: null` cannot be used because it does not provide a durable queue. The API initially reports `status: "queued"`; after the destination returns a 2xx response, the delivery history records `published`.

Network errors, HTTP 408, 429, and 5xx responses are retried indefinitely with capped exponential backoff. Other non-2xx responses are recorded as delivery errors without retry. A stable `Idempotency-Key` header containing the event ID is sent on every attempt. Delivery is at-least-once: the remote API should honor that key because a process failure after remote acceptance but before local acknowledgement can produce a duplicate request. The backend is outbound-only and does not support `subscribe`.

For HTTPS, normal certificate verification is enabled by default. `force_tls: true` rejects a non-HTTPS URL. The `tls` block supports custom roots, optional client certificates and encrypted keys, minimum TLS version, CRL and OCSP verification; see the [configuration reference](reference.md#tls-settings). CRL/OCSP checks cannot be combined with `insecure: true`.
Use `-config-expand` to expand environment variables used in headers, such as `${API_TOKEN}`.

**Memory backend**:

```yaml
backends:
  memory:
    - name: "memory"
      retention_minutes: 5
```

Each configured backend initializes at startup; the mail backend validates its configuration then opens an SMTP connection for each publication. Kafka needs a consumer group when it has configured subscriptions; the current Kafka backend supports one subscription loop per backend instance. RabbitMQ creates one durable queue per subscribed topic pattern, as described above.
