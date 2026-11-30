# Bien démarrer

[← Index](README.md) · [English](../en/getting-started.md)

## Prérequis et démarrage

- Utilisez la version de Go déclarée dans [`go.mod`](../../go.mod).
- Docker Compose est facultatif ; il démarre les brokers locaux ainsi que MongoDB et Redis pour les tests d'intégration. SQLite stocke sa base dans un fichier local.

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
