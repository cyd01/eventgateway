# Operations

[← Index](README.md) · [Français](../fr/operations.md)

## Operational notes

- Runtime subscription pull/SSE buffers are in memory; recreate them after a restart. RabbitMQ durable queues and consumers have the separate persistence and deletion behavior described above.
- The `memory` backend is an in-memory test backend, not a durable message broker.
- Delivery guarantees differ by backend: Kafka commits after local handler success; RabbitMQ uses persistent publications with publisher confirms and manual acknowledgements after handler success; MQTT follows configured QoS; Core NATS is best-effort. These guarantees are not equivalent.
- The null database intentionally drops saved event history and deliveries.
- Add authentication, authorization, TLS, request limits, metrics, and an operational retry/dead-letter policy before exposing the service to untrusted clients.
