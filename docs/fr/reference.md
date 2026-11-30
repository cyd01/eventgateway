# Référence de configuration

[← Index](README.md) · [English](../en/reference.md)

Cette page répertorie les paramètres YAML reconnus par l'application. Les noms d'instances des backends doivent être uniques : le routage et les requêtes REST les utilisent pour les identifier.

## Ligne de commande et environnement

| Paramètre | Défaut | Description |
| --- | --- | --- |
| `--config` | Variables d'environnement, puis `/etc/eventgateway/config.yaml`, `~/.eventgatewayrc`, `./eventgatewayrc` | Chemin du YAML. Les variables sont consultées dans cet ordre : `CONFIG`, `EVENTGATEWAY_CONFIG`, `PROXY_CONFIG`. Pour un démarrage prévisible, indiquez explicitement le chemin. |
| `--config-expand` | `false` | Développe `$VAR` et `${VAR}` dans le YAML avant son analyse. Les variables absentes sont remplacées par une chaîne vide. |

## Serveur

| Chemin YAML | Type | Défaut | Description |
| --- | --- | --- | --- |
| `server.listen` | chaîne | `:8080` | Adresse d'écoute HTTP. |
| `server.tls` | objet | absent | Active l'écoute HTTPS lorsqu'il est défini. Voir les [paramètres TLS](#tls). |

## Base de données

| Chemin YAML | Type | Défaut | Description |
| --- | --- | --- | --- |
| `database.type` | chaîne | SQLite si absent ou inconnu | `sqlite`, `mongodb`, `redis` ou `null`. `null` désactive l'historique persistant. |
| `database.path` | chaîne | `./data/events.db` | Chemin du fichier SQLite ; ignoré par les autres types de stockage. |
| `database.mongo_uri` | chaîne | vide | URI de connexion MongoDB ; obligatoire avec `mongodb`. |
| `database.mongo_db` | chaîne | vide | Nom de la base MongoDB ; obligatoire avec `mongodb`. |
| `database.redis_url` | chaîne | vide | URL Redis ; obligatoire avec `redis`. Prend en charge les identifiants, la sélection d'une base Redis et TLS avec `rediss://`. Traitez toute URL contenant des identifiants comme un secret. |
| `database.retention_days` | entier | `30` | Âge limite du nettoyage au démarrage pour les stockages persistants. Une valeur configurée à `0` est remplacée par `30` ; une valeur négative désactive le nettoyage. Ignoré pour `null`. |
| `database.force_tls` | booléen | `false` | Analysé par la configuration, mais actuellement inutilisé lors de l'initialisation du stockage. |
| `database.tls` | objet | absent | Analysé par la configuration, mais actuellement inutilisé lors de l'initialisation du stockage. |

## Instances de backends

Chaque `backends.<type>` contient une liste d'instances. `name` identifie une instance pour le routage et les requêtes REST de publication/souscription. `subscribe` configure les topics d'entrée au démarrage lorsqu'il est pris en charge ; des souscriptions peuvent aussi être créées via l'API REST.

### MQTT — `backends.mqtt[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom de l'instance. |
| `url` | chaîne | URL du broker, par exemple `tcp://localhost:1883`. |
| `client_id` | chaîne | Identifiant du client MQTT. |
| `qos` | entier | Niveau de qualité de service MQTT (0, 1 ou 2), utilisé pour publier et souscrire. |
| `subscribe` | liste de chaînes | Filtres de topics établis au démarrage. |
| `force_tls` | booléen | Active TLS pour la connexion au broker. |
| `tls` | objet | Options TLS ; voir [Paramètres TLS](#tls). MQTT utilise les options courantes de certificat, CA, version minimale et vérification ; les champs CRL/OCSP ne sont pas reliés pour ce backend. |

### NATS — `backends.nats[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom de l'instance. |
| `url` | chaîne | URL du serveur NATS, par exemple `nats://localhost:4222`. |
| `subscribe` | liste de chaînes | Sujets souscrits au démarrage. |
| `force_tls` | booléen | Active TLS pour la connexion au serveur. |
| `tls` | objet | Options TLS. Les champs CRL/OCSP ne sont pas reliés pour ce backend. |

### Kafka — `backends.kafka[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom de l'instance. |
| `brokers` | liste de chaînes | Adresses des brokers d'amorçage Kafka. |
| `group` | chaîne | Groupe de consommateurs ; obligatoire pour souscrire. |
| `subscribe` | liste de chaînes | Topics souscrits au démarrage. L'instance actuelle ne prend en charge qu'une boucle de souscription. |
| `force_tls` | booléen | Active TLS pour les connexions aux brokers. |
| `tls` | objet | Options TLS, y compris les paramètres CRL/OCSP pris en charge. |

### RabbitMQ — `backends.rabbitmq[]`

| Champ | Type | Défaut | Description |
| --- | --- | --- | --- |
| `name` | chaîne | — | Nom de l'instance. |
| `url` | chaîne | — | URL AMQP, par ex. `amqp://guest:guest@localhost:5672/` ; utiliser `amqps://` avec `force_tls`. |
| `exchange` | chaîne | `eventgateway` | Nom de l'exchange durable de type topic. |
| `queue_prefix` | chaîne | `eventgateway.<name>` | Préfixe des noms de files durables de souscription. |
| `subscribe` | liste de chaînes | vide | Patterns souscrits au démarrage. |
| `force_tls` | booléen | `false` | Exige TLS et une URL `amqps://`. |
| `tls` | objet | absent | Options TLS, y compris les paramètres CRL/OCSP. |

### Email — `backends.mail[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom de l'instance. |
| `url` | chaîne | `smtp://hôte[:port]` ou `smtps://hôte[:port]` ; ports par défaut : 25 et 465 respectivement. |
| `from` | chaîne | Adresse de l'expéditeur ; obligatoire. |
| `to` | liste de chaînes | Adresses des destinataires ; au moins une est obligatoire. |
| `username` | chaîne | Nom d'utilisateur SMTP facultatif. Avec `smtp://`, l'authentification exige STARTTLS. |
| `password` | chaîne | Mot de passe SMTP facultatif ; nécessite `username`. Ne pas le versionner. |
| `subject_prefix` | chaîne | Préfixe facultatif ajouté au topic dans l'objet de l'email. |
| `force_tls` | booléen | Exige STARTTLS avec `smtp://`. `smtps://` utilise toujours TLS implicite. |
| `tls` | objet | Options TLS ; les champs CRL/OCSP ne sont pas reliés pour ce backend. |

L'email est uniquement sortant : `subscribe` n'est pas pris en charge.

### API HTTP — `backends.http[]`

| Champ | Type | Défaut | Description |
| --- | --- | --- | --- |
| `name` | chaîne | — | Nom unique de l'instance backend. |
| `url` | chaîne | — | Endpoint absolu `http://` ou `https://`. Les identifiants dans l'URL sont refusés ; utilisez des en-têtes pour l'authentification. |
| `method` | chaîne | `POST` | Méthode HTTP utilisée pour chaque enveloppe d'événement. |
| `headers` | map de chaînes | vide | En-têtes supplémentaires. `Content-Type` vaut JSON et `Idempotency-Key` contient l'identifiant de l'événement. |
| `timeout` | durée | `10s` | Délai maximal d'une requête, par exemple `8s`. |
| `workers` | entier | `1` | Nombre de workers de livraison concurrents. |
| `retry_initial_delay` | durée | `1s` | Délai initial pour les erreurs réseau, HTTP 408/429 et 5xx. |
| `retry_max_delay` | durée | `1m` | Délai maximal de la reprise exponentielle. |
| `force_tls` | booléen | `false` | Exige une URL `https://`. Toute URL HTTPS utilise TLS, même si ce paramètre vaut `false`. |
| `tls` | objet | absent | Options TLS sortantes ; tous les champs ci-dessous sont pris en charge, y compris CA personnalisée, certificat/clé client et vérifications CRL/OCSP. |

Le backend envoie l'enveloppe complète en JSON et ne prend pas en charge les souscriptions. La livraison est asynchrone et durable : la base doit être SQLite, MongoDB ou Redis ; le stockage `null` est refusé. L'API indique `queued` jusqu'à réception d'une réponse 2xx. Les erreurs réseau, 408, 429 et 5xx sont réessayées indéfiniment avec un délai exponentiel plafonné ; les autres réponses non-2xx sont définitives. La livraison étant « au moins une fois », le service distant devrait dédupliquer avec `Idempotency-Key`.

### Mémoire — `backends.memory[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom de l'instance. |
| `subscribe` | liste de chaînes | Topics d'entrée établis au démarrage. |
| `retention_minutes` | entier | Âge limite des événements, appliqué lors d'une publication ultérieure (pas par un timer). Les événements disparaissent à l'arrêt du processus. |

## TLS

Ces champs sont partagés par les objets `server.tls` et backend `tls`. Leur effet dépend du sens de la connexion et du backend.

| Champ | Type | Description |
| --- | --- | --- |
| `insecure` | booléen | Désactive la vérification des certificats TLS. À réserver aux tests contrôlés. |
| `cert_file` | chaîne | Certificat PEM : certificat serveur pour `server.tls`, ou certificat client facultatif pour une connexion backend. |
| `key_file` | chaîne | Clé privée PEM correspondant à `cert_file`. |
| `key_passphrase` | chaîne | Phrase secrète d'une clé privée chiffrée. À traiter comme un secret. |
| `min_version` | chaîne | Version TLS minimale : `TLS1.0`, `TLS1.1`, `TLS1.2` ou `TLS1.3` (accepte aussi `TLSV1.x` et `1.x`). |
| `ca_file` | chaîne | Fichier de certificats CA. Pour TLS serveur, active la vérification des certificats clients ; le comportement des backends dépend de leur implémentation TLS. |
| `crl_file` | chaîne | CRL X.509 PEM pour vérifier la révocation lorsque c'est pris en charge (serveur, producteur Kafka, RabbitMQ et API HTTP). |
| `ocsp_url` | chaîne | URL du répondeur OCSP lorsque c'est pris en charge (serveur, Kafka, RabbitMQ et API HTTP). |

Pour `server.tls`, `cert_file` et `key_file` définissent le certificat HTTPS. Pour le backend HTTP, ils définissent un certificat et une clé client facultatifs ; son `ca_file` ajoute des autorités racines de confiance. Les vérifications CRL/OCSP HTTP exigent la vérification normale du certificat et ne sont pas compatibles avec `insecure: true`. Pour MQTT, NATS et email, les paramètres CRL/OCSP sont acceptés par le YAML mais n'ont actuellement aucun effet. Les connexions Kafka de souscription n'utilisent pas `crl_file`.

## Routes — `routes[]`

| Champ | Type | Description |
| --- | --- | --- |
| `name` | chaîne | Nom lisible de la route. |
| `from` | chaîne | Nom du backend d'entrée ; `""` correspond aux événements publiés par REST. |
| `topic` | chaîne | Pattern de topic à faire correspondre. |
| `to` | liste de chaînes | Noms des backends destinataires. |
| `enabled` | booléen | Doit valoir `true` pour activer la route. |

Les topics sont séparés par `.` sauf si le pattern ou le topic contient `/`, auquel cas `/` est utilisé. `*` et `+` correspondent à un token ; `>` et `#` correspondent au reste.
