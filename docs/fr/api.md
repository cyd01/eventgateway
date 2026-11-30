# API REST

[← Index](README.md) · [English](../en/api.md)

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

La publication renvoie HTTP `202` avec un objet `event` et un tableau `deliveries`. Une livraison peut avoir `status: "queued"` pour un backend asynchrone durable tel que HTTP, `status: "published"` pour une publication synchrone acceptée, ou `status: "error"`. Le statut `queued` ne signifie pas que l'API distante a déjà accepté l'événement.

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

Avec `database.type: "null"`, cette route est toujours vide. Avec SQLite, MongoDB ou Redis, elle renvoie les événements enregistrés. Le filtre `topic` est une correspondance exacte.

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

## Récapitulatif des routes

| Méthode  | Chemin                              | Fonction                                      |
| -------- | ----------------------------------- | --------------------------------------------- |
| `GET`    | `/health`                           | État de la passerelle et détails des backends |
| `POST`   | `/api/v1/events`                    | Publier un événement                          |
| `GET`    | `/api/v1/events`                    | Interroger l'historique stocké                |
| `POST`   | `/api/v1/subscriptions`             | Créer une souscription au runtime             |
| `GET`    | `/api/v1/subscriptions/{id}/events` | Récupérer les événements en file              |
| `GET`    | `/api/v1/subscriptions/{id}/stream` | Recevoir les événements en SSE                |
| `DELETE` | `/api/v1/subscriptions/{id}`        | Supprimer une souscription au runtime         |
