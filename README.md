# Event Gateway

Go gateway exposing a common REST/SSE API over MQTT, NATS, Kafka, RabbitMQ and outbound SMTP/SMTPS email, with SQLite, MongoDB, or Redis event storage and YAML routing rules.

## User documentation
- [Documentation index](docs/README.md)
- [English guide](docs/en/README.md)
- [Guide en français](docs/fr/README.md)

## Requirements
- Go 1.23+
- Docker Compose (optional, for local brokers and MongoDB/Redis; SQLite uses a local file)

## Run
```sh
docker compose -f deployments/docker-compose.yml up -d
go mod tidy
go run ./cmd/event-gateway configs/config.yaml
```

## API
- `GET /health`
- `POST /api/v1/events` JSON: `{"topic":"gateway.demo","payload":{"hello":"world"}}`
- `GET /api/v1/events?topic=gateway.demo&limit=100`
- `POST /api/v1/subscriptions` JSON: `{"backend":"nats-local","topic":"gateway.>"}`
- `GET /api/v1/subscriptions/{id}/events?limit=50` (Pull)
- `GET /api/v1/subscriptions/{id}/stream` (SSE)
- `DELETE /api/v1/subscriptions/{id}`

## Routing
Rules are configured under `routes`. `from` is an ingress backend name; empty `from` matches REST publication. Topic patterns use dot-separated tokens: `*` matches one token and `>` matches the remainder. For MQTT slash topics, define routing-compatible normalized topic conventions or adapt the matcher before production use.

## Semantics and limitations
- SQLite, MongoDB, and Redis store event history and per-destination delivery attempts. Retention pruning runs at startup.
- Delivery guarantees are backend-specific: Kafka commits after local handler success; RabbitMQ uses persistent publications with publisher confirms and manually acknowledges only after handler success (handler errors requeue); MQTT uses configured QoS; Core NATS is best-effort. These guarantees are not equivalent, and RabbitMQ publisher confirms indicate broker acceptance, not consumer delivery.
- RabbitMQ custom TLS settings use `force_tls: true` with an `amqps://` URL; CA, client certificate, key, and minimum TLS version can be set in its `tls` block.
- The `mail` backend sends each event's JSON payload as a plain-text email over SMTP or SMTPS, with the topic in the subject. It is outbound-only; SMTP server acceptance does not guarantee final delivery, and subscriptions are unsupported.
- SSE/Pull subscription buffers are in-memory and are not restored after restart. The durable event history is available through `GET /api/v1/events`.
- Dynamic subscription buffers are process-local. RabbitMQ's durable queues can outlive them; the current backend contract does not cancel a broker subscription when its REST buffer is deleted. Startup ingress subscriptions are configured in YAML.
- Routing rules are currently loaded from YAML at startup. The schema includes tables for future management, but runtime CRUD for rules/subscriptions is not implemented.
- This is a functional baseline, not a production-hardened deployment: add authentication/authorization, TLS, request limits, metrics, dead-letter handling, retry policy, idempotency policy, and integration tests before exposure.
