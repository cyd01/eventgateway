# Getting started

[← Index](README.md) · [Français](../fr/getting-started.md)

## Requirements and startup

- Use the Go version declared in [`go.mod`](../../go.mod).
- Docker Compose is optional; it starts local message brokers and MongoDB/Redis for integration tests. SQLite stores its database in a local file.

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
