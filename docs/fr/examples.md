# Exemples

[← Index](README.md) · [English](../en/examples.md)

## Exemple complet publication + souscription : backend memory et stockage null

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
