# bluesky-rt : pipeline temps réel Bluesky sur AWS

Projet personnel d'apprentissage du data engineering temps réel : ingestion du flux public
Bluesky **Jetstream**, traitement en streaming (fenêtrage, état, idempotence, event time)
et archivage sur AWS, avec un budget de quelques dollars.

```
Bluesky Jetstream (WebSocket)
        │
        ▼
producer/  (Python asyncio, en local puis sur ECS Fargate)
        │  lots NDJSON de ~25 Ko par record Kinesis
        ▼
Kinesis Data Streams (provisionné, 1 shard)
        ├──► lambdas/aggregator ──► DynamoDB (compteurs par minute) / SNS (alertes)
        └──► Firehose ──► S3 Parquet (dt=/hour=) ──► Glue ──► Athena
```

Les règles du projet sont dans [CLAUDE.md](CLAUDE.md) et le contexte de démarrage (compte AWS partagé,
coûts, plan de travail) dans [docs/context.md](docs/context.md).

## État d'avancement

| Phase | État |
|---|---|
| Jour 0 : dépôt, Terraform bootstrap + budgets, échantillon | code prêt, **apply à faire** |
| 1 : ingestion (producer → Kinesis) | producer fini et testé en `--dry-run` ; envoi réel vers Kinesis à faire |
| 2 à 7 | à venir |

## Démarrage rapide

Prérequis : `uv`, Terraform ≥ 1.10, AWS CLI v2, profil AWS `bluesky-rt` (région us-east-1).

```bash
# Producer : tests et qualité
cd producer
uv sync
uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run mypy src

# Producer en local, sans AWS (curseur séparé : .cursor.dry-run.json)
uv run python -m producer --dry-run
uv run python -m producer --dry-run --max-seconds 60 --collections app.bsky.feed.post

# Producer vers Kinesis (stream créé avec streaming_enabled=true)
AWS_PROFILE=bluesky-rt uv run python -m producer --stream-name bluesky-rt-events

# Enregistrer un échantillon (dépendances déclarées dans le script, PEP 723)
uv run scripts/record_sample.py --seconds 20 --out data/samples/posts.jsonl
```

Configuration du producer (variables d'environnement, toutes optionnelles) :

| Variable | Défaut | Rôle |
|---|---|---|
| `JETSTREAM_URL` | `wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents` | endpoint v2 ; une URL en `/subscribe` bascule en protocole v1 |
| `JETSTREAM_COLLECTIONS` | `app.bsky.feed.post` | liste séparée par des virgules |
| `KINESIS_STREAM_NAME` | `bluesky-rt-events` | stream cible |
| `CURSOR_PATH` | `.cursor.json` (`.cursor.dry-run.json` en dry-run) | fichier du curseur |
| `BATCH_MAX_BYTES` | `25000` | taille max d'un record Kinesis (= 1 unité PUT de 25 Ko) |
| `BATCH_LINGER_SECONDS` | `1.0` | délai max avant d'envoyer un lot incomplet |
| `CURSOR_REWIND_SECONDS` | `5` | recul à la reprise quand le curseur est temporel (v1) |
| `CURSOR_FLUSH_SECONDS` | `5` | fréquence d'écriture du curseur |
| `STATS_INTERVAL_SECONDS` | `30` | fréquence du log de statistiques |

## Infrastructure

```bash
# 1. Bucket de state (une seule fois, state local)
cd infra/bootstrap && terraform init && terraform plan && terraform apply

# 2. Socle + streaming
cd infra/envs/dev
cp terraform.tfvars.example terraform.auto.tfvars   # renseigner alert_email
terraform init && terraform plan
terraform apply                                    # socle seul : budgets (0 $/h)
terraform apply -var streaming_enabled=true        # début de séance : Kinesis (~0,015 $/h)
terraform apply -var streaming_enabled=false       # fin de séance
```

| Couche | Contenu actuel | Coût horaire |
|---|---|---|
| bootstrap | bucket de state `bluesky-rt-tfstate-<compte>` (versionné, chiffré, privé) | 0 |
| socle (`envs/dev`) | budget projet (filtre `project=bluesky-rt`, alertes 20 $ / 50 $), budget compte (alertes 50/80/100 % + prévision), tag de répartition des coûts (2e apply) | 0 |
| streaming (`streaming_enabled`) | Kinesis provisionné 1 shard, 24 h de rétention, KMS géré par AWS | ~0,015 $/h |

Les deux budgets **excluent les crédits**, sinon ils restent à 0 $ et n'alertent jamais.

---

## Journal d'apprentissage

### Jour 0 : 2026-12-10

- **Jetstream a deux protocoles.** Le CLAUDE.md décrit la v1 (`/subscribe`, `wantedCollections`,
  curseur `time_us`). La doc officielle (`bsky.network/docs/jetstream`) recommande désormais la **v2** :
  `/xrpc/network.bsky.jetstream.subscribeEvents`, paramètres `collections` et `kinds`, enveloppe
  `{"$type":"message","payload":{...}}`, et surtout un **`seq` monotone** comme curseur, exact et inclusif.
  La v1 répond toujours et expose aussi ce `seq` (champ `cursor`). Choix retenu : v2 par défaut,
  parser compatible v1/v2 (une seule vue normalisée `JetstreamEvent`).
- **`kinds=commit` côté serveur** : en v1, environ 30 % des messages sont des `identity` à jeter.
  En v2, on les filtre à la source, ce qui fait autant de bande passante en moins.
- **Rétention côté serveur** : environ 36 h pour la reprise en direct. Au-delà, la v2 répond HTTP 400 :
  le producer le détecte, repart du direct et logge le trou de données.
- **Clé chaude / spam** : lors du premier enregistrement de 60 s, **un seul compte a publié
  62 920 posts** (1 100/s contre ~50/s pour tout le reste du réseau). Le volume « normal » est donc très
  sensible aux bots. À garder en tête pour les compteurs (phase 3) et les alertes de tendance (phase 4) :
  un plafond par DID ou une détection de comptes anormaux sera sans doute nécessaire.
- **HCL** : `"$${...}"` est un échappement (littéral `${`), pas une interpolation. Pour le filtre de
  budget `user:project$bluesky-rt`, il faut `format("user:project$%s", ...)`.
- **AWS Budgets et crédits** : sans `include_credit = false`, le coût net reste à 0 $ tant qu'il
  reste des crédits, et aucune alerte ne part.

### Phase 1 : ingestion (en cours)

- **Lots NDJSON** de ≤ 25 000 octets par record Kinesis : en dry-run sur le vrai flux, ~50 posts/s
  donnent ~2 lots/s de ~24 Kio. On est loin des limites d'un shard (1 000 records/s, 1 Mo/s).
- **At-least-once** : le curseur persisté n'avance qu'après acceptation par Kinesis du lot qui
  contient l'événement. Un crash entre les deux rejoue quelques événements, dédupliqués en aval sur
  `did|collection|rkey|rev`.
- **Deux curseurs** : à la reconnexion dans le même processus, on reprend au dernier événement
  *reçu* (les événements pas encore envoyés sont toujours en mémoire). Au redémarrage du processus,
  on reprend au dernier événement *livré*.
- **Le dry-run a son propre fichier de curseur.** Sinon un dry-run ferait avancer le curseur des vrais
  runs, et les événements jamais envoyés dans Kinesis seraient sautés.
- **Messages malformés** : ils ne sont pas jetés par le producer mais transmis tels quels. C'est le
  consumer qui les enverra en DLQ (règle « jamais ignorés silencieusement »).
- **`PutRecords` n'est pas atomique** : la réponse peut contenir des échecs partiels
  (`ProvisionedThroughputExceeded`). Seuls les records en échec sont renvoyés, avec un backoff
  exponentiel et du jitter.
- **asyncio** : la lecture WebSocket tourne dans une tâche séparée qui alimente une `asyncio.Queue`
  bornée. La boucle principale attend la queue avec un timeout (calé sur le délai du lot), et boto3
  (bloquant) est appelé via `asyncio.to_thread`. Annuler un `__anext__` de générateur avec
  `wait_for` aurait détruit le générateur ; `queue.get()`, lui, supporte l'annulation.
- Test de reprise sur le vrai flux : arrêt puis relance, la reprise se fait au `seq` exact persisté,
  avec un rattrapage rapide (~500 événements dans les 5 premières secondes).

---

## Actions manuelles restantes

1. Relever dans Billing → Credits le **montant restant, la date d'expiration et le type de plan**,
   puis compléter le § 1 de `docs/context.md`.
2. Créer le **profil AWS `bluesky-rt`** (région us-east-1) et vérifier `aws sts get-caller-identity`.
3. `terraform apply` du **bootstrap**, puis du socle `envs/dev` (après avoir renseigné `alert_email`).
   Confirmer les abonnements e-mail des budgets.
4. Premier envoi réel : `apply -var streaming_enabled=true`, producer sans `--dry-run`, vérification
   dans Kinesis (`get-records`), puis `streaming_enabled=false`.
5. Après la création de ressources taguées : `activate_cost_allocation_tag = true` puis apply.
6. Créer le dépôt GitHub public et pousser (voir « Points ouverts »).

## Points ouverts

- **Échantillons versionnés** : `data/samples/*.jsonl` contient des posts publics de vrais comptes
  (DID, texte). Ce sont des données publiques, mais les republier dans un dépôt public mérite une décision :
  les garder, les anonymiser (DID hachés, texte tronqué) ou les sortir du dépôt.
- **Événements `delete`** : à compter ou non dans les volumes par minute (décision de la phase 3).
- **Flink** : PyFlink ou Java (phase 6).
