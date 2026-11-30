# Storage

[← Index](README.md) · [Français](../fr/storage.md)

## Storage choices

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

**Redis** stores event records and indexes in Redis. The URL supports Redis authentication, database selection, and TLS through `rediss://`:

```yaml
database:
  type: "redis"
  redis_url: "redis://localhost:6379/0"
  retention_days: 30
```

Retention pruning removes expired events from Redis indexes and event keys at startup.

The outbound HTTP API backend also stores its delivery queue in the selected database. Queue entries survive restarts and are retried until the remote endpoint accepts them or returns a non-retryable response. This backend therefore requires SQLite, MongoDB, or Redis; `null` storage is not supported.

**No durable history**:

```yaml
database:
  type: "null"
```

SQLite, MongoDB, Redis, and `null` are the supported `database.type` values. An omitted or unrecognized value currently selects SQLite.
