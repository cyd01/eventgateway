# Stockage

[← Index](README.md) · [English](../en/storage.md)

## Choix du stockage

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

**Redis** stocke les événements et leurs index dans Redis. L'URL prend en charge l'authentification, la sélection d'une base et TLS via le schéma `rediss://` :

```yaml
database:
  type: "redis"
  redis_url: "redis://localhost:6379/0"
  retention_days: 30
```

Le nettoyage selon `retention_days` supprime au démarrage les événements expirés des index et clés Redis.

Le backend API HTTP sortant stocke également sa file de livraison dans la base sélectionnée. Les entrées survivent aux redémarrages et sont réessayées jusqu'à acceptation par le serveur distant ou réception d'une réponse définitive. Ce backend exige donc SQLite, MongoDB ou Redis ; le stockage `null` n'est pas pris en charge.

**Pas d'historique persistant** :

```yaml
database:
  type: "null"
```

Les valeurs prises en charge pour `database.type` sont `sqlite`, `mongodb`, `redis` et `null`. Une valeur absente ou inconnue sélectionne actuellement SQLite.
