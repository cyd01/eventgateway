# Routing

[← Index](README.md) · [Français](../fr/routing.md)

## Routing examples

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
