# Examples

[← Index](README.md) · [Français](../fr/examples.md)

## Complete publish + subscribe example: memory backend and null storage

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
