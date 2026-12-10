# CLAUDE.md — Bluesky Realtime Pipeline

Projet personnel d'apprentissage du data engineering temps réel sur AWS.
Source : le flux public Bluesky **Jetstream** (WebSocket, JSON).
Objectif : pratiquer l'ingestion, le traitement en streaming (fenêtrage, état, idempotence, event time) et l'archivage, **avec un budget AWS d'environ 100 $ au total**.

Langue du projet : les échanges et la documentation sont en français ; le code, les noms de variables et les commits sont en anglais.

---

## Architecture cible

```
Bluesky Jetstream (WebSocket)
        │
        ▼
producer/  (Python, en local d'abord, puis ECS Fargate)
        │  envoi par lots (plusieurs événements par record Kinesis)
        ▼
Kinesis Data Streams (mode PROVISIONNÉ, 1 shard au départ)
        │
        ├──► lambdas/aggregator  ──► DynamoDB (compteurs par fenêtre)
        │                        └──► SNS (alertes de tendance)
        │
        └──► Firehose ──► S3 (Parquet, partitionné dt=/hour=) ──► Glue Catalog ──► Athena

Phase avancée : flink/ (Managed Service for Apache Flink) remplace ou complète l'aggregator.
```

## Métriques calculées

- volume d'événements par minute, par type (post, like, repost, follow) ;
- posts par minute, par langue (champ `record.langs`) ;
- top hashtags sur une fenêtre glissante de 5 et 15 minutes (top-K) ;
- alerte quand un hashtag dépasse N fois sa moyenne récente.

---

## Structure du dépôt

```
.
├── CLAUDE.md
├── README.md
├── producer/            # client Jetstream → Kinesis
│   ├── src/producer/
│   ├── tests/
│   └── Dockerfile
├── lambdas/
│   └── aggregator/      # consumer Kinesis → DynamoDB / SNS
│       ├── src/
│       └── tests/
├── flink/               # phase avancée (PyFlink ou Java)
├── infra/               # Terraform
│   ├── modules/
│   └── envs/dev/
├── scripts/             # outils : enregistrer un échantillon, rejouer, requêtes Athena
└── data/samples/        # échantillons Jetstream enregistrés (petits, versionnés)
```

## Stack et conventions

- **Python 3.12**, gestion des dépendances avec `uv` (un `pyproject.toml` par composant).
- Qualité : `ruff` (lint + format), `mypy` en mode strict sur `src/`, `pytest`.
- WebSocket : `websockets` (asyncio). AWS : `boto3`.
- **Terraform** pour toute l'infrastructure. Aucune ressource créée à la main dans la console.
- Région par défaut : `us-east-1` (configurable via variable Terraform).
- Toutes les ressources portent les tags `project = "bluesky-rt"` et `env = "dev"`.
- Configuration par variables d'environnement, jamais de secret dans le code ni dans le dépôt.

## Source de données : Jetstream

- Endpoint configurable via `JETSTREAM_URL` (consulter la doc officielle Bluesky pour l'URL à jour).
- Filtrer côté serveur avec `wantedCollections` : commencer par `app.bsky.feed.post` seul (quelques dizaines d'événements/s), ajouter `app.bsky.feed.like` quand on veut du volume (plusieurs centaines/s).
- Deux protocoles coexistent (détails dans le journal du README, « Jour 0 ») : **v2 par défaut** (`/xrpc/network.bsky.jetstream.subscribeEvents`, curseur `seq` exact et inclusif, filtre `kinds=commit`) et v1 (`/subscribe`, curseur `time_us`). Le parser du producer normalise les deux (`producer/src/producer/events.py`).
- Chaque événement porte un horodatage (`time_us` en v1, `time` en v2) et un `seq`. **Le producer doit persister le dernier curseur** pour reprendre sans trou après une coupure, et tolérer des doublons autour de la reprise.
- Clé de déduplication : `did` + `commit.collection` + `commit.rkey` + `commit.rev`.
- L'event time est `time_us` (ou `record.createdAt` pour les posts), **jamais** l'heure d'arrivée dans le pipeline.

## Règles de traitement

- Le consumer est **idempotent** : rejouer un batch ne doit pas fausser les compteurs (écritures conditionnelles DynamoDB ou clés de fenêtre déterministes).
- Utiliser `ReportBatchItemFailures` sur la Lambda Kinesis ; ne jamais faire échouer tout un batch pour un seul record invalide.
- Les événements malformés partent dans une DLQ (SQS) au lieu d'être ignorés silencieusement.
- Fenêtres : tumbling d'une minute pour les compteurs ; sliding pour les tendances (phase Flink).

---

## ⚠️ Garde-fous budget (à respecter impérativement)

Budget total disponible : **~100 $**. Objectif : rester sous **20 $** pour tout le projet.

1. **Kinesis en mode PROVISIONNÉ uniquement.** Ne jamais utiliser les modes on-demand (dont un impose un minimum facturé au niveau du compte).
2. **Envoi par lots** : regrouper plusieurs événements par record Kinesis (jusqu'à ~25 Ko) pour réduire les PUT facturés et ne pas saturer la limite de 1 000 records/s par shard.
3. **Pas de NAT Gateway.** Fargate en sous-réseau public avec IP publique, Lambda hors VPC.
4. **Managed Flink : jamais allumé en continu** (~0,22 $/h minimum, soit ~160 $/mois). Toujours l'arrêter en fin de séance.
5. **Logs CloudWatch** : rétention de 7 jours sur tous les log groups, pas de log par événement.
6. **DynamoDB en on-demand**, avec TTL sur les items de fenêtres (ex. 7 jours).
7. **S3** : règle de cycle de vie qui expire les données brutes après 30 jours.
8. Un budget AWS (`aws_budgets_budget`) avec alertes à 20 $ et 50 $ fait partie de l'infra de base.

Avant d'ajouter une ressource facturée à l'heure, **l'annoncer et donner son coût estimé**.

---

## Ce que Claude peut faire / doit demander

Autorisé sans demander :
- lire et modifier le code, lancer les tests, `ruff`, `mypy` ;
- `terraform fmt`, `terraform validate`, `terraform plan` ;
- lancer le producer en local en mode `--dry-run` (sans écrire dans Kinesis).

**Toujours demander avant** :
- `terraform apply` ou `terraform destroy` ;
- démarrer ou arrêter une application Flink ;
- toute commande AWS CLI qui crée, modifie ou supprime une ressource ;
- augmenter le nombre de shards.

En fin de séance de travail, rappeler l'état des ressources facturées à l'heure et proposer `terraform destroy` (ou l'arrêt de Flink).

## Commandes utiles

```bash
# Producer en local
cd producer && uv run python -m producer --dry-run
cd producer && uv run python -m producer --collections app.bsky.feed.post

# Enregistrer un échantillon pour les tests (dépendances inline PEP 723)
uv run scripts/record_sample.py --seconds 20 --out data/samples/posts.jsonl

# Tests et qualité
uv run pytest && uv run ruff check . && uv run mypy src

# Infra
cd infra/envs/dev && terraform init && terraform plan
```

## Tests

- Tests unitaires sur la logique pure (parsing, extraction de hashtags, calcul de clés de fenêtre, déduplication).
- Tests du consumer à partir des échantillons de `data/samples/` (pas d'appel réseau en test).
- Un script `scripts/replay.py` rejoue un échantillon dans Kinesis à vitesse x1, x10 ou x100 pour les tests de charge.

---

## Feuille de route

- [ ] **Phase 1 — Ingestion** : producer Jetstream → Kinesis (lots, curseur persisté, reconnexion avec backoff).
- [ ] **Phase 2 — Archivage** : Firehose → S3 Parquet partitionné, Glue Catalog, premières requêtes Athena.
- [ ] **Phase 3 — Temps réel** : Lambda aggregator → DynamoDB, compteurs par minute, idempotence, DLQ.
- [ ] **Phase 4 — Alertes** : détection de hashtags en forte hausse → SNS.
- [ ] **Phase 5 — Industrialisation** : producer en container sur ECS Fargate, CI (lint + tests + `terraform plan`).
- [ ] **Phase 6 — Flink** : fenêtres glissantes, watermarks, gestion des événements en retard, comparaison avec la version Lambda.
- [ ] **Phase 7 — Charge** : ajouter les likes, rejouer en accéléré, observer la saturation du shard, passer à 2 shards.

Pour chaque phase, documenter dans le README ce qui a été appris et les difficultés rencontrées.