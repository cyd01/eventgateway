# Configuration reference

[← Documentation index](README.md) · [Français](../fr/reference.md)

This page lists the YAML settings recognized by the application. Backend names must be unique because routes and API requests address instances by name.

## CLI and environment

| Setting | Default | Description |
| --- | --- | --- |
| `--config` | Environment lookup, then `/etc/eventgateway/config.yaml`, `~/.eventgatewayrc`, `./eventgatewayrc` | YAML config path. Environment variables are checked in this order: `CONFIG`, `EVENTGATEWAY_CONFIG`, `PROXY_CONFIG`. Pass an explicit path for predictable startup. |
| `--config-expand` | `false` | Expand `$VAR` and `${VAR}` in the YAML before parsing. Undefined variables become empty strings. |

## Server

| YAML path | Type | Default | Description |
| --- | --- | --- | --- |
| `server.listen` | string | `:8080` | HTTP listen address. |
| `server.tls` | object | unset | Enables the HTTPS listener when present. Its fields are described under [TLS settings](#tls-settings). |

## Database

| YAML path | Type | Default | Description |
| --- | --- | --- | --- |
| `database.type` | string | SQLite when omitted or unrecognized | `sqlite`, `mongodb`, `redis`, or `null`. `null` disables persistent history. |
| `database.path` | string | `./data/events.db` | SQLite file path; ignored by other storage types. |
| `database.mongo_uri` | string | empty | MongoDB connection URI; required for `mongodb`. |
| `database.mongo_db` | string | empty | MongoDB database name; required for `mongodb`. |
| `database.redis_url` | string | empty | Redis URL; required for `redis`. Supports Redis URL credentials/database selection and `rediss://` TLS. Treat URLs containing credentials as secrets. |
| `database.retention_days` | integer | `30` | Startup pruning age for persistent stores. A configured value of `0` is replaced with `30`; a negative value disables pruning. Ignored for `null`. |
| `database.force_tls` | boolean | `false` | Currently parsed but not used by storage initialization. |
| `database.tls` | object | unset | Currently parsed but not used by storage initialization. |

## Backend instances

Every `backends.<type>` value is a list of instances. `name` identifies an instance for routing and REST publish/subscribe requests. `subscribe` configures startup ingress topics where supported; runtime subscriptions can also be created through the REST API.

### MQTT — `backends.mqtt[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Instance name. |
| `url` | string | Broker URL, such as `tcp://localhost:1883`. |
| `client_id` | string | MQTT client identifier. |
| `qos` | integer | MQTT quality-of-service level (0, 1, or 2); the configured value is used for publish and subscribe. |
| `subscribe` | string list | Startup topic filters. |
| `force_tls` | boolean | Enable TLS for the broker connection. |
| `tls` | object | TLS options; see [TLS settings](#tls-settings). MQTT uses the common certificate, CA, minimum-version and verification options; CRL/OCSP fields are not wired for this backend. |

### NATS — `backends.nats[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Instance name. |
| `url` | string | NATS server URL, such as `nats://localhost:4222`. |
| `subscribe` | string list | Startup subjects. |
| `force_tls` | boolean | Enable TLS for the server connection. |
| `tls` | object | TLS options. CRL/OCSP fields are not wired for this backend. |

### Kafka — `backends.kafka[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Instance name. |
| `brokers` | string list | Kafka bootstrap broker addresses. |
| `group` | string | Consumer group; required when subscribing. |
| `subscribe` | string list | Startup topic list. The current instance supports one subscription loop. |
| `force_tls` | boolean | Enable TLS for broker connections. |
| `tls` | object | TLS options, including the supported CRL/OCSP settings. |

### RabbitMQ — `backends.rabbitmq[]`

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | — | Instance name. |
| `url` | string | — | AMQP URL, e.g. `amqp://guest:guest@localhost:5672/`; use `amqps://` with `force_tls`. |
| `exchange` | string | `eventgateway` | Durable topic exchange name. |
| `queue_prefix` | string | `eventgateway.<name>` | Prefix for durable subscription queue names. |
| `subscribe` | string list | empty | Startup topic patterns. |
| `force_tls` | boolean | `false` | Require TLS and an `amqps://` URL. |
| `tls` | object | unset | TLS options, including CRL/OCSP settings. |

### Email — `backends.mail[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Instance name. |
| `url` | string | `smtp://host[:port]` or `smtps://host[:port]`; defaults to port 25 or 465 respectively. |
| `from` | string | Sender address; required. |
| `to` | string list | Recipient addresses; at least one is required. |
| `username` | string | Optional SMTP username. STARTTLS is required when authentication is used with `smtp://`. |
| `password` | string | Optional SMTP password; requires `username`. Store it outside source control. |
| `subject_prefix` | string | Optional prefix added to the event topic in the email subject. |
| `force_tls` | boolean | Require STARTTLS for `smtp://`. `smtps://` always uses implicit TLS. |
| `tls` | object | TLS options; CRL/OCSP fields are not wired for this backend. |

Email is outbound-only: it does not support `subscribe`.

### HTTP API — `backends.http[]`

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `name` | string | — | Unique backend instance name. |
| `url` | string | — | Absolute `http://` or `https://` endpoint. Credentials in the URL are rejected; use headers for authentication. |
| `method` | string | `POST` | HTTP method used for each event envelope request. |
| `headers` | string map | empty | Additional request headers. `Content-Type` is set to JSON and `Idempotency-Key` is set to the event ID. |
| `timeout` | duration string | `10s` | Request timeout, e.g. `8s`. |
| `workers` | integer | `1` | Number of concurrent delivery workers. |
| `retry_initial_delay` | duration string | `1s` | Initial retry delay for network errors, HTTP 408/429, and 5xx. |
| `retry_max_delay` | duration string | `1m` | Maximum exponential retry delay. |
| `force_tls` | boolean | `false` | Require an `https://` URL. HTTPS always uses TLS, even when this flag is false. |
| `tls` | object | unset | Outbound TLS options; supports all fields below, including custom CA, client certificate/key and CRL/OCSP verification. |

The backend sends the full event envelope as JSON and is outbound-only. Delivery is durable and asynchronous, so the selected database must be SQLite, MongoDB, or Redis; `null` storage is rejected. The API reports `queued` until a 2xx response is received. Network errors, 408, 429, and 5xx responses retry indefinitely with capped exponential backoff; other non-2xx responses are final errors. Delivery is at-least-once, and the remote service should deduplicate using `Idempotency-Key`.

### In-memory — `backends.memory[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Instance name. |
| `subscribe` | string list | Startup topics to ingest. |
| `retention_minutes` | integer | Event age cutoff, applied during a later publish (not by a periodic timer). Events disappear when the process exits. |

## TLS settings

These fields are shared by `server.tls` and backend `tls` objects. Their effect depends on whether the connection is inbound or outbound and on backend support.

| Field | Type | Description |
| --- | --- | --- |
| `insecure` | boolean | Skip TLS certificate verification. Use only for controlled testing. |
| `cert_file` | string | PEM certificate: server certificate for `server.tls`, or optional client certificate for a backend connection. |
| `key_file` | string | PEM private key corresponding to `cert_file`. |
| `key_passphrase` | string | Passphrase for an encrypted private key. Treat as a secret. |
| `min_version` | string | Minimum TLS version: `TLS1.0`, `TLS1.1`, `TLS1.2`, or `TLS1.3` (also accepts `TLSV1.x` and `1.x`). |
| `ca_file` | string | CA certificate file. For server TLS it enables client-certificate verification; backend behavior depends on the TLS implementation. |
| `crl_file` | string | PEM X.509 CRL for certificate revocation checks where supported (server, Kafka producer, RabbitMQ and HTTP API). |
| `ocsp_url` | string | OCSP responder URL where supported (server, Kafka, RabbitMQ and HTTP API). |

For `server.tls`, `cert_file` and `key_file` configure the HTTPS certificate. For the HTTP backend, they configure an optional client certificate and key; its `ca_file` adds trusted roots. HTTP CRL/OCSP checks require normal certificate verification and cannot be used with `insecure: true`. For MQTT, NATS and email, CRL/OCSP settings are accepted by YAML but currently have no effect. Kafka subscription connections do not use `crl_file`.

## Routes — `routes[]`

| Field | Type | Description |
| --- | --- | --- |
| `name` | string | Human-readable route name. |
| `from` | string | Ingress backend name; `""` matches REST-published events. |
| `topic` | string | Topic pattern to match. |
| `to` | string list | Destination backend instance names. |
| `enabled` | boolean | Must be `true` for the route to run. |

Topics are split on `.` unless the pattern or event topic contains `/`, in which case `/` is used. `*` and `+` match one token; `>` and `#` match the remainder.
