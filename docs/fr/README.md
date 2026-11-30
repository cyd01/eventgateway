# Event Gateway

Event Gateway fournit une API REST et Server-Sent Events (SSE) pour publier et consommer des événements via des backends MQTT, NATS, Kafka et RabbitMQ, et envoyer des événements par email via SMTP/SMTPS. Le backend en mémoire `memory` est également disponible.

- [Documentation en anglais](../en/README.md)
- [Présentation du projet](../../README.md)

## Prérequis et démarrage

- Utilisez la version de Go déclarée dans [`go.mod`](../../go.mod).
- Docker Compose est facultatif ; il démarre des brokers MQTT, NATS, compatibles Kafka et RabbitMQ pour les tests d'intégration locaux.

Compilez et lancez depuis la racine du dépôt :

```sh
go build -o eventgateway ./cmd/eventgateway
./eventgateway --config configs/config.yaml
```

Ou lancez sans compiler de binaire :

```sh
go run ./cmd/eventgateway --config configs/config.yaml
```

L'adresse HTTP par défaut est `:8080`. Elle peut être modifiée avec `server.listen`. L'option `-config-expand` active l'expansion de `$VAR` et `${VAR}` dans le YAML ; les variables non définies sont remplacées par une chaîne vide.

Pour les tests avec des brokers locaux, démarrez les services définis dans le fichier Compose :

```sh
docker compose -f deployments/docker-compose.yml up -d
```

## Configuration

La configuration est chargée au démarrage depuis un fichier YAML. Les noms définis sous `backends` sont utilisés par les routes et l'API de souscription.

### Exemple complet publication + souscription : backend memory et stockage null

Cette configuration autonome ne nécessite aucun service externe. Le backend `memory` conserve les événements en mémoire pendant cinq minutes. Le stockage `null` désactive l'historique persistant.

Enregistrez-la dans `configs/memory-demo.yaml` :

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

Dans un premier terminal, démarrez la passerelle :

```sh
go run ./cmd/eventgateway --config configs/memory-demo.yaml
```

Dans un autre terminal, définissez l'URL de base et vérifiez l'état :

```sh
BASE=http://localhost:8080
curl -sS "$BASE/health"
```

Publiez directement vers le backend `memory` configuré. La réponse contient l'événement créé ainsi que le résultat de la livraison :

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

Créez une souscription *après* la publication. Le backend `memory` rejoue l'événement conservé vers la nouvelle souscription. Copiez l'`id` renvoyé :

```sh
curl -sS -X POST "$BASE/api/v1/subscriptions" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"memory","topic":"demo.temperature","buffer":100}'
```

Récupérez l'événement rejoué (remplacez le placeholder par l'identifiant de la souscription) :

```sh
curl -sS "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/events?limit=10"
```

La réponse contient `count: 1` et le contenu de l'événement. Lorsqu'il publie ou rejoue des événements, le backend `memory` compare les topics exactement ; utilisez donc un topic identique dans cet exemple. Les événements qu'il conserve disparaissent au redémarrage du processus. Le nettoyage de rétention est effectué lors d'une publication ultérieure, pas par un timer ; un ancien événement peut donc rester disponible pour une relecture jusqu'à la publication d'un nouvel événement.

Le backend `memory` et le stockage `null` ont des rôles différents :

- `backends.memory[].retention_minutes` définit l'âge limite utilisé pour nettoyer les événements du backend `memory` pendant une publication, afin qu'une souscription créée plus tard puisse les rejouer. Ce n'est pas un mécanisme d'expiration périodique.
- `database.type: "null"` désactive le stockage des événements. Par conséquent, `GET /api/v1/events` ne renvoie aucun historique persistant, même si le backend `memory` conserve encore des événements.
- Les buffers de récupération des souscriptions sont également en mémoire et disparaissent à l'arrêt du processus.

### Choix du stockage

Choisissez une valeur `database.type` :

**SQLite** crée le fichier de base de données et son répertoire parent si nécessaire. Le nettoyage selon `retention_days` est effectué au démarrage lorsque sa valeur est supérieure à zéro.

```yaml
database:
  type: "sqlite"
  path: "./data/events.db"
  retention_days: 30
```

**MongoDB** nécessite un serveur MongoDB accessible :

```yaml
database:
  type: "mongodb"
  mongo_uri: "mongodb://localhost:27017"
  mongo_db: "event_gateway"
  retention_days: 30
```

**Pas d'historique persistant** :

```yaml
database:
  type: "null"
```

Toute valeur `database.type` absente ou différente sélectionne actuellement SQLite.

### Exemples de configuration des backends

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
      force_tls: true
      tls:
        ca_file: "/etc/eventgateway/tls/rabbitmq-ca.crt"
        cert_file: "/etc/eventgateway/tls/client.crt"
        key_file: "/etc/eventgateway/tls/client.key"
        min_version: "TLS1.2"
```

RabbitMQ déclare un exchange durable de type `topic` et des files durables. Les publications sont persistantes et utilisent les publisher confirms : une confirmation signifie que le broker a accepté le message, pas qu'un consommateur l'a traité. Chaque pattern souscrit obtient une file durable nommée à partir de `queue_prefix` et d'un hash du pattern. Les instances ayant le même préfixe et le même pattern se partagent les messages ; choisissez des préfixes différents pour des copies indépendantes. Les patterns RabbitMQ utilisent `*` pour un mot et `#` pour zéro ou plusieurs mots. Les messages sont acquittés après le traitement local réussi et immédiatement remis en file après une erreur du handler ; des erreurs répétées peuvent donc provoquer des livraisons répétées. L'implémentation actuelle n'envoie pas les erreurs du handler vers une file dead-letter. Les files et consommateurs créés par les souscriptions au runtime survivent au buffer REST ; supprimer la souscription REST n'annule pas le consommateur du broker. Supprimez les files durables inutilisées depuis l'administration RabbitMQ. Le backend ne se reconnecte pas automatiquement après une perte de connexion au broker. Pour configurer TLS, définissez `force_tls: true` avec une URL `amqps://` ; le bloc `tls` accepte les champs TLS communs, dont `ca_file`, `cert_file`, `key_file`, `key_passphrase`, `min_version` et `insecure`.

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

**Backend mémoire (`memory`)** :

```yaml
backends:
  memory:
    - name: "memory"
      retention_minutes: 5
```

Chaque backend configuré initialise sa connexion au démarrage ; le backend mail valide sa configuration à ce moment et ouvre une connexion SMTP pour chaque publication. Kafka nécessite un groupe de consommateurs lorsqu'il a des souscriptions configurées ; l'implémentation actuelle prend en charge une seule boucle de souscription par instance de backend. RabbitMQ crée une file durable par pattern souscrit, comme décrit ci-dessus.

### Exemples de routage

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

## API REST

Définissez une URL de base pour les exemples ci-dessous :

```sh
BASE=http://localhost:8080
```

### État de la passerelle

```sh
curl -i "$BASE/health"
```

La réponse JSON contient `status`, le nombre de backends configurés et les détails des backends lorsque ceux-ci les fournissent.

### Publier un événement

`topic` et `payload` sont obligatoires. `key`, `headers` et `backend` sont facultatifs. Sans `backend`, la passerelle utilise les routes correspondantes dont `from` est vide.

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

Pour sélectionner directement un backend configuré et ignorer la sélection par routes :

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"nats-local","topic":"orders.created","payload":{"order_id":42}}'
```

La publication renvoie HTTP `202` avec un objet `event` et un tableau `deliveries`. Une livraison peut avoir `status: "error"` ; vérifiez les entrées de livraison plutôt que de considérer `202` comme la preuve que chaque destination a accepté l'événement.

### Consulter l'historique stocké

Cette route consulte la base configurée, et non le buffer d'une souscription :

```sh
curl -sS "$BASE/api/v1/events?topic=gateway.demo&limit=20"
```

Utilisez comme valeur `after` l'horodatage renvoyé par une réponse précédente pour demander les événements stockés plus récents :

```sh
curl -sS --get "$BASE/api/v1/events" \
  --data-urlencode 'topic=gateway.demo' \
  --data-urlencode 'after=2026-01-15T12:00:00Z' \
  --data-urlencode 'limit=20'
```

Avec `database.type: "null"`, cette route est toujours vide. Avec SQLite ou MongoDB, elle renvoie les événements enregistrés. Le filtre `topic` est une correspondance exacte.

### Créer, récupérer et supprimer une souscription

Créez une souscription au runtime vers un backend configuré :

```sh
curl -i -X POST "$BASE/api/v1/subscriptions" \
  -H 'Content-Type: application/json' \
  -d '{"backend":"nats-local","topic":"orders.*","buffer":100}'
```

La réponse contient l'identifiant `id`. Récupérez les événements bufferisés (remplacez le placeholder) :

```sh
curl -sS "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/events?limit=50"
```

Supprimez la souscription :

```sh
curl -i -X DELETE "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>"
```

Les identifiants et buffers de souscription sont locaux au processus. Une demande de souscription renvoie `404` si le backend n'existe pas ; la récupération ou suppression d'une souscription inexistante renvoie également `404`. La capacité du buffer est fixée à 256 lorsque `buffer` est en dehors de la plage `1`–`10000`.

### Recevoir les événements en SSE

Créez une souscription, copiez son identifiant, puis lancez cette commande dans un terminal :

```sh
curl -N "$BASE/api/v1/subscriptions/<SUBSCRIPTION_ID>/stream"
```

Dans un autre terminal, publiez un événement dont le topic correspond à la souscription :

```sh
curl -sS -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders.created","payload":{"order_id":43}}'
```

Le flux émet des enregistrements SSE avec un `id` et des données JSON dans `data`. Arrêtez `curl` avec Ctrl-C. La récupération par pull et le flux SSE consomment le même buffer de souscription : ne récupérez pas un événement par pull avant de l'attendre dans le flux.

## Autres scénarios de test cURL

### Vérifier les champs obligatoires d'un événement

La requête suivante ne contient pas `payload` et doit renvoyer HTTP `400` :

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.invalid"}'
```

### Vérifier une règle de routage REST

Avec une route `from: ""`, `topic: "gateway.*"` et `to: ["nats-local"]`, publiez sans la propriété `backend` :

```sh
curl -i -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.created","payload":{"id":7}}'
```

Vérifiez que le tableau `deliveries` contient `nats-local`. Le broker correspondant doit être démarré et configuré.

### Vérifier l'historique SQLite

Avec `database.type: "sqlite"` et une configuration de route/backend correspondante, publiez un événement puis interrogez l'historique stocké :

```sh
curl -sS -X POST "$BASE/api/v1/events" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"gateway.history-test","payload":{"n":1}}'

curl -sS "$BASE/api/v1/events?topic=gateway.history-test&limit=10"
```

L'historique et les buffers de souscription sont distincts : l'historique est interrogé par topic et `after` ; les lectures pull/SSE consomment la file en mémoire de la souscription.

## Récapitulatif des routes

| Méthode | Chemin | Fonction |
| --- | --- | --- |
| `GET` | `/health` | État de la passerelle et détails des backends |
| `POST` | `/api/v1/events` | Publier un événement |
| `GET` | `/api/v1/events` | Interroger l'historique stocké |
| `POST` | `/api/v1/subscriptions` | Créer une souscription au runtime |
| `GET` | `/api/v1/subscriptions/{id}/events` | Récupérer les événements en file |
| `GET` | `/api/v1/subscriptions/{id}/stream` | Recevoir les événements en SSE |
| `DELETE` | `/api/v1/subscriptions/{id}` | Supprimer une souscription au runtime |

## Notes d'exploitation

- Les buffers pull/SSE des souscriptions au runtime sont en mémoire ; recréez-les après un redémarrage. Les files durables et consommateurs RabbitMQ ont le comportement de persistance et de suppression décrit ci-dessus.
- Le backend `memory` est un backend de test en mémoire, pas un broker durable.
- Les garanties de livraison varient selon le backend : Kafka valide après le succès du handler local ; RabbitMQ utilise des publications persistantes avec publisher confirms et des acquittements manuels après le succès du handler ; MQTT suit le QoS configuré ; Core NATS est au mieux. Ces garanties ne sont pas équivalentes.
- La base `null` ignore volontairement l'historique des événements et les livraisons.
- Avant d'exposer le service à des clients non fiables, ajoutez authentification, autorisation, TLS, limites de requêtes, métriques et une stratégie opérationnelle de retry/dead-letter.
