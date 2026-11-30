# Exploitation

[← Index](README.md) · [English](../en/operations.md)

## Notes d'exploitation

- Les buffers pull/SSE des souscriptions au runtime sont en mémoire ; recréez-les après un redémarrage. Les files durables et consommateurs RabbitMQ ont le comportement de persistance et de suppression décrit ci-dessus.
- Le backend `memory` est un backend de test en mémoire, pas un broker durable.
- Les garanties de livraison varient selon le backend : Kafka valide après le succès du handler local ; RabbitMQ utilise des publications persistantes avec publisher confirms et des acquittements manuels après le succès du handler ; MQTT suit le QoS configuré ; Core NATS est au mieux. Ces garanties ne sont pas équivalentes.
- La base `null` ignore volontairement l'historique des événements et les livraisons.
- Avant d'exposer le service à des clients non fiables, ajoutez authentification, autorisation, TLS, limites de requêtes, métriques et une stratégie opérationnelle de retry/dead-letter.
