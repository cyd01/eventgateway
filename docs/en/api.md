# REST API

[← Index](README.md) · [Français](../fr/api.md)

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

Publishing returns HTTP `202` with an `event` and a `deliveries` array. A delivery can have `status: "queued"` for an asynchronous durable backend such as HTTP, `status: "published"` for a synchronous accepted publish, or `status: "error"`. A queued status is not proof that the remote API has accepted the event yet.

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

With `database.type: "null"`, this endpoint is always empty. With SQLite, MongoDB, or Redis, it returns stored events. The topic filter is an exact match.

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
