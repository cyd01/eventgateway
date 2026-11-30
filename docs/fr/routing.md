# Routage

[← Index](README.md) · [English](../en/routing.md)

## Exemples de routage

Les routes transfèrent les événements entre backends. `from: ""` correspond aux événements publiés par REST ; sinon, `from` doit être le nom du backend d'entrée. Une route doit avoir `enabled: true`.

```yaml
routes:
  # Les événements REST portant ce topic sont envoyés aux deux destinations.
  - name: "rest-to-brokers"
    from: ""
    topic: "gateway.*"
    to: ["mqtt-local", "nats-local"]
    enabled: true

  # Les événements reçus de NATS sont envoyés à Kafka.
  - name: "nats-to-kafka"
    from: "nats-local"
    topic: "orders.>"
    to: ["kafka-local"]
    enabled: true
```

Le moteur de routage utilise des tokens séparés par des points, sauf si le pattern ou le topic contient `/` ; dans ce cas, il utilise `/` comme séparateur. `*` et `+` correspondent à un token ; `>` et `#` correspondent au reste du topic. Par exemple, `sensors/+/temperature` correspond à `sensors/room1/temperature`, et `orders.>` correspond à `orders.created`. Les routes sont chargées au démarrage.
