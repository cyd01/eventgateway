# Backends

[← Index](README.md) · [English](../en/backends.md)

## Exemples de configuration des backends

Ajoutez un ou plusieurs backends sous la clé `backends`. Ce sont des extraits de configuration : pour les combiner, placez leurs entrées sous une seule clé `backends`.

**MQTT** (Mosquitto du fichier Compose écoute sur `localhost:1883`) :

```yaml
backends:
  mqtt:
    - name: "mqtt-local"
      url: "tcp://localhost:1883"
      client_id: "event-gateway"
      qos: 1
      subscribe:
        - "sensors/+/temperature"
```

**NATS** :

```yaml
backends:
  nats:
    - name: "nats-local"
      url: "nats://localhost:4222"
      subscribe:
        - "orders.>"
```

**Broker compatible Kafka** (le fichier Compose démarre Redpanda sur `localhost:9092`) :

```yaml
backends:
  kafka:
    - name: "kafka-local"
      brokers: ["localhost:9092"]
      group: "event-gateway"
      subscribe:
        - "gateway-events"
```

**RabbitMQ** (le fichier Compose écoute sur `localhost:5672` ; son interface de gestion est disponible sur `localhost:15672`) :

```yaml
backends:
  rabbitmq:
    - name: "rabbitmq-local"
      url: "amqp://guest:guest@localhost:5672/"
      exchange: "eventgateway"
      queue_prefix: "eventgateway.rabbitmq-local"
      subscribe:
        - "orders.*"
```

RabbitMQ déclare un exchange durable de type `topic` et des files durables. Les publications sont persistantes et utilisent les publisher confirms : une confirmation signifie que le broker a accepté le message, pas qu'un consommateur l'a traité. Chaque pattern souscrit obtient une file durable nommée à partir de `queue_prefix` et d'un hash du pattern. Les instances ayant le même préfixe et le même pattern se partagent les messages ; choisissez des préfixes différents pour des copies indépendantes. Les patterns RabbitMQ utilisent `*` pour un mot et `#` pour zéro ou plusieurs mots. Les messages sont acquittés après le traitement local réussi et immédiatement remis en file après une erreur du handler ; des erreurs répétées peuvent donc provoquer des livraisons répétées. L'implémentation actuelle n'envoie pas les erreurs du handler vers une file dead-letter. Les files et consommateurs créés par les souscriptions au runtime survivent au buffer REST ; supprimer la souscription REST n'annule pas le consommateur du broker. Supprimez les files durables inutilisées depuis l'administration RabbitMQ. Le backend ne se reconnecte pas automatiquement après une perte de connexion au broker. Pour un broker TLS, définissez `force_tls: true`, utilisez une URL `amqps://` et configurez le bloc `tls` ; voir la [référence de configuration](reference.md#tls).

**Email SMTP/SMTPS** (backend sortant uniquement) :

```yaml
backends:
  mail:
    - name: "smtp-alerts"
      url: "smtp://smtp.example.com:587"
      from: "Event Gateway <gateway@example.com>"
      to: ["ops@example.com"]
      username: "${SMTP_USERNAME}"
      password: "${SMTP_PASSWORD}"
      subject_prefix: "[event]"
      force_tls: true
      tls:
        min_version: "TLS1.2"
```

`smtp://` ouvre une connexion SMTP et négocie STARTTLS si le serveur le propose ; `force_tls: true` rend STARTTLS obligatoire. `smtps://` utilise TLS implicite, généralement sur le port 465. Les identifiants ne sont envoyés qu'après établissement de TLS. Activez `-config-expand` pour remplacer les variables d'environnement dans le YAML. Chaque publication ouvre une connexion, envoie le payload JSON comme corps texte de l'email et place le topic dans le sujet, puis ferme la connexion. Le serveur SMTP peut accepter le message sans garantir sa livraison finale. Ce backend ne reçoit pas les emails et `Subscribe` n'est pas pris en charge.

**API HTTP** (backend sortant avec livraison durable) :

```yaml
database:
  type: sqlite
  path: ./data/events.db

backends:
  http:
    - name: "fulfillment-api"
      url: "https://api.example.com/events"
      method: POST
      headers:
        Authorization: "Bearer ${API_TOKEN}"
      timeout: 10s
      workers: 2
      retry_initial_delay: 1s
      retry_max_delay: 1m
      force_tls: true
      tls:
        ca_file: "/etc/eventgateway/tls/api-ca.pem"
        cert_file: "/etc/eventgateway/tls/client.pem"
        key_file: "/etc/eventgateway/tls/client-key.pem"
        min_version: "TLS1.2"
```

Le backend envoie l'enveloppe complète de l'événement en JSON, y compris `payload`. La publication place l'événement dans la file du stockage SQLite, MongoDB ou Redis configuré et ne bloque pas en attendant l'API distante. `database.type: null` est incompatible, car il ne fournit pas de file durable. La réponse de l'API indique d'abord `status: "queued"` ; après une réponse 2xx de la destination, l'historique enregistre `published`.

Les erreurs réseau, les réponses HTTP 408, 429 et 5xx sont réessayées indéfiniment avec un délai exponentiel plafonné. Les autres réponses non-2xx sont enregistrées comme erreurs sans nouvel essai. Chaque tentative envoie un en-tête `Idempotency-Key` stable contenant l'identifiant de l'événement. La livraison est « au moins une fois » : l'API distante devrait honorer cette clé, car un arrêt après son acceptation mais avant l'acquittement local peut provoquer un doublon. Ce backend est uniquement sortant et ne prend pas en charge `subscribe`.

En HTTPS, la vérification normale des certificats est activée par défaut. `force_tls: true` refuse une URL non HTTPS. Le bloc `tls` prend en charge les autorités personnalisées, les certificats clients et clés chiffrées facultatifs, la version TLS minimale ainsi que les vérifications CRL et OCSP ; voir la [référence de configuration](reference.md#tls). Les vérifications CRL/OCSP ne peuvent pas être combinées avec `insecure: true`.
Activez `-config-expand` pour développer les variables d'environnement utilisées dans les en-têtes, par exemple `${API_TOKEN}`.

**Backend mémoire (`memory`)** :

```yaml
backends:
  memory:
    - name: "memory"
      retention_minutes: 5
```

Chaque backend configuré initialise sa connexion au démarrage ; le backend mail valide sa configuration à ce moment et ouvre une connexion SMTP pour chaque publication. Kafka nécessite un groupe de consommateurs lorsqu'il a des souscriptions configurées ; l'implémentation actuelle prend en charge une seule boucle de souscription par instance de backend. RabbitMQ crée une file durable par pattern souscrit, comme décrit ci-dessus.
