# Event Gateway

Event Gateway exposes a REST and Server-Sent Events (SSE) API for publishing and consuming events through configured MQTT, NATS, Kafka, RabbitMQ, and the in-memory `memory` backend, and can send events by email over SMTP/SMTPS.

- [French documentation](../fr/README.md)
- [Project overview](../../README.md)

## Requirements and startup

- Use the Go version declared in [`go.mod`](../../go.mod).
- Docker Compose is optional; it starts local MQTT, NATS, Kafka-compatible, and RabbitMQ brokers for integration tests.

Build and run from the repository root:

```sh
go build -o eventgateway ./cmd/eventgateway
./eventgateway --config configs/config.yaml
```

Or run without building a binary:

```sh
go run ./cmd/eventgateway --config configs/config.yaml
```

The default HTTP address is `:8080`. It can be changed with `server.listen`. The `-config-expand` flag enables `$VAR` and `${VAR}` expansion in the YAML file; undefined variables become empty strings.

For local broker tests, start the services defined in the compose file:

```sh
docker compose -f deployments/docker-compose.yml up -d
```

## Configuration

Configuration is loaded at startup from YAML. The names under `backends` are used by routes and by the subscription API.

### Complete publish + subscribe example: memory backend and null storage

This self-contained configuration requires no external service. The `memory` backend retains events in process memory for five minutes. The `null` storage disables durable event history.

Save as `configs/memory-demo.yaml`:

```yaml
server:
  listen: ":8080"

database:
  type: "null"

backends:
  memory:
    - name: "memory"
      retention_minutes: 5

routes: []
```

Start the gateway in one terminal:

```sh
go run ./cmd/eventgateway --config configs/memory-demo.yaml
```

In another terminal, set a base URL and check health:

```sh
BASE=http://localhost:8080
curl -sS "$BASE/health"
```

Publish directly to the configured `memory` backend. The response includes the generated event and its delivery result:

```sh
curl -sS -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{
    "backend": "memory",
    "topic": "demo.temperature",
    "key": "room1",
    "headers": {"unit": "celsius"},
    "payload": {"value": 22.5}
  }'
```

Create a subscription *after* publishing. The `memory` backend replays the retained event to the new subscription. Copy the `id` from the response:

```sh
curl -sS -X POST "$BASE/api/v1/subscriptions" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"memory","topic":"demo.temperature","buffer":100}'
```

Pull the replayed event (replace the placeholder with that subscription ID):

```sh
curl -sS "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/events?limit=10"
```

The response contains `count: 1` and the event payload. The `memory` backend only matches exact topic strings when it publishes or replays events; use an exact topic for this example. Its retained events are lost on process restart. Retention cleanup runs during a later publish, not on a timer, so an old event can remain available for replay until another event is published.

The `memory` backend and `null` storage have different purposes:

- `backends.memory[].retention_minutes` sets the age cutoff used to clean up memory-backend events during publishing, allowing replay to a later subscription. It is not a periodic expiry timer.
- `database.type: "null"` makes the event store a no-op. Consequently, `GET /api/v1/events` returns no durable history even though the `memory` backend may still retain events.
- Subscription pull buffers are also in memory and disappear when the process exits.

### Storage choices

Use exactly one `database.type` value:

**SQLite** creates the database file and its parent directory as needed. Retention pruning runs at startup when `retention_days` is greater than zero.

```yaml
database:
  type: "sqlite"
  path: "./data/events.db"
  retention_days: 30
```

**MongoDB** requires a reachable MongoDB server:

```yaml
database:
  type: "mongodb"
  mongo_uri: "mongodb://localhost:27017"
  mongo_db: "event_gateway"
  retention_days: 30
```

**No durable history**:

```yaml
database:
  type: "null"
```

Any other or omitted `database.type` currently selects SQLite.

### Backend configuration examples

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
      force_tls: true
      tls:
        ca_file: "/etc/eventgateway/tls/rabbitmq-ca.crt"
        cert_file: "/etc/eventgateway/tls/client.crt"
        key_file: "/etc/eventgateway/tls/client.key"
        min_version: "TLS1.2"
```

RabbitMQ declares a durable topic exchange and durable queues. Publications are persistent and use publisher confirms; a confirm means the broker accepted the message, not that a consumer processed it. Each subscribed topic pattern gets a durable queue named from `queue_prefix` and a topic hash. Instances using the same queue prefix and pattern compete for messages; choose different prefixes for independent copies. RabbitMQ topic patterns use `*` for one word and `#` for zero or more words. Deliveries are acknowledged after local ingress handling succeeds and immediately requeued after a handler error, so repeated errors can cause repeated delivery. Handler errors are not sent to a dead-letter queue by the current implementation. Queues and broker consumers created by runtime subscriptions outlive the REST subscription buffer; deleting the REST subscription does not cancel the broker consumer. Remove unused durable queues through RabbitMQ administration. The backend does not automatically reconnect after a broker connection loss. For custom TLS settings, set `force_tls: true` and use an `amqps://` URL; `tls` accepts the common TLS fields such as `ca_file`, `cert_file`, `key_file`, `key_passphrase`, `min_version`, and `insecure`.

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

**Memory backend**:

```yaml
backends:
  memory:
    - name: "memory"
      retention_minutes: 5
```

Each configured backend initializes at startup; the mail backend validates its configuration then opens an SMTP connection for each publication. Kafka needs a consumer group when it has configured subscriptions; the current Kafka backend supports one subscription loop per backend instance. RabbitMQ creates one durable queue per subscribed topic pattern, as described above.

### Routing examples

Routes forward events between backends. `from: ""` matches REST-published events; otherwise `from` must be the name of the ingress backend. A route must set `enabled: true`.

```yaml
routes:
  # REST events on this topic are sent to both destinations.
  - name: "rest-to-brokers"
    from: ""
    topic: "gateway.*"
    to: ["mqtt-local", "nats-local"]
    enabled: true

  # Events received from NATS are sent to Kafka.
  - name: "nats-to-kafka"
    from: "nats-local"
    topic: "orders.>"
    to: ["kafka-local"]
    enabled: true
```

The route matcher uses dot-separated tokens unless the pattern or event topic contains `/`, in which case it uses slash-separated tokens. `*` and `+` match one token; `>` and `#` match the remainder. For example, `sensors/+/temperature` matches `sensors/room1/temperature`, while `orders.>` matches `orders.created`. Routes are loaded at startup.

## REST API

Set a base URL for the examples below:

```sh
BASE=http://localhost:8080
```

### Health

```sh
curl -i "$BASE/health"
```

The JSON response includes `status`, the configured backend count, and backend details where supported.

### Publish an event

`topic` and `payload` are required. `key`, `headers`, and `backend` are optional. Without `backend`, the gateway uses matching routes whose `from` is empty.

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{
    "topic": "gateway.demo",
    "key": "item-42",
    "headers": {"source": "curl"},
    "payload": {"hello": "world"}
  }'
```

To select one configured backend directly and bypass route selection:

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"nats-local","topic":"orders.created","payload":{"order_id":42}}'
```

Publishing returns HTTP `202` with an `event` and a `deliveries` array. A delivery can have `status: "error"`; inspect the delivery entries rather than treating `202` as proof that every destination accepted the event.

### Read stored event history

This endpoint reads from the configured database, not from a subscription buffer:

```sh
curl -sS "$BASE/api/v1/events?topic=gateway.demo&limit=20"
```

Use the event timestamp returned by a previous response as the `after` value to request later stored events:

```sh
curl -sS --get "$BASE/api/v1/events" \
  --data-urlencode 'topic=gateway.demo' \
  --data-urlencode 'after=2026-01-15T12:00:00Z' \
  --data-urlencode 'limit=20'
```

With `database.type: "null"`, this endpoint is always empty. With SQLite or MongoDB, it returns stored events. The topic filter is an exact match.

### Create, pull from, and delete a subscription

Create a runtime subscription to a configured backend:

```sh
curl -i -X POST "$BASE/api/v1/subscriptions" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"nats-local","topic":"orders.*","buffer":100}'
```

The response contains the subscription `id`. Pull buffered events (replace the placeholder):

```sh
curl -sS "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/events?limit=50"
```

Delete the subscription:

```sh
curl -i -X DELETE "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>"
```

Subscription IDs and buffers are process-local. A subscription request returns `404` for an unknown backend; a request for a missing subscription also returns `404`. The buffer defaults to 256 when `buffer` is outside the supported range `1`–`10000`.

### Stream events with SSE

Create a subscription and copy its ID, then run this in a terminal:

```sh
curl -N "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/stream"
```

In another terminal, publish an event whose topic matches the subscription:

```sh
curl -sS -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","payload":{"order_id":43}}'
```

The stream emits SSE records with an `id` and JSON `data`. Stop `curl` with Ctrl-C. Pull and SSE reads consume from the same subscription buffer, so do not pull an event before expecting it in the stream.

## More cURL test recipes

### Validate required event fields

The following request is missing `payload` and should return HTTP `400`:

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.invalid"}'
```

### Exercise a REST routing rule

Given a route with `from: ""`, `topic: "gateway.*"`, and `to: ["nats-local"]`, publish without the `backend` property:

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.created","payload":{"id":7}}'
```

Check the `deliveries` array for `nats-local`. The corresponding broker must be running and configured.

### Exercise SQLite history

With `database.type: "sqlite"` and a matching route/backend configuration, publish and then query the stored history:

```sh
curl -sS -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.history-test","payload":{"n":1}}'

curl -sS "$BASE/api/v1/events?topic=gateway.history-test&limit=10"
```

Event history and subscription buffers serve different purposes: stored history is queried by topic and `after`; pull/SSE reads consume the subscription's in-memory queue.

## Endpoint summary

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Gateway and backend health details |
| `POST` | `/api/v1/events` | Publish an event |
| `GET` | `/api/v1/events` | Query stored event history |
| `POST` | `/api/v1/subscriptions` | Create a runtime subscription |
| `GET` | `/api/v1/subscriptions/{id}/events` | Pull queued events |
| `GET` | `/api/v1/subscriptions/{id}/stream` | Stream queued events using SSE |
| `DELETE` | `/api/v1/subscriptions/{id}` | Delete a runtime subscription |

## Operational notes

- Runtime subscription pull/SSE buffers are in memory; recreate them after a restart. RabbitMQ durable queues and consumers have the separate persistence and deletion behavior described above.
- The `memory` backend is an in-memory test backend, not a durable message broker.
- Delivery guarantees differ by backend: Kafka commits after local handler success; RabbitMQ uses persistent publications with publisher confirms and manual acknowledgements after handler success; MQTT follows configured QoS; Core NATS is best-effort. These guarantees are not equivalent.
- The null database intentionally drops saved event history and deliveries.
- Add authentication, authorization, TLS, request limits, metrics, and an operational retry/dead-letter policy before exposing the service to untrusted clients.
