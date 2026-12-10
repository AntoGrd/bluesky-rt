# Contexte de démarrage — Bluesky Realtime Pipeline (`bluesky-rt`)

Ce document complète le `CLAUDE.md` du projet. Le `CLAUDE.md` fixe **les règles**
(architecture cible, conventions, garde-fous budget, ce que Claude peut faire).
Ce document explique **dans quel contexte le projet démarre** : le compte AWS
partagé avec un projet précédent, comment les séparer proprement, les contraintes
de temps et de crédits, et les pièges de conception à connaître avant d'écrire
la première ligne de code.

> Rangé dans le dépôt `bluesky-rt` le 2026-12-10 (anciennement `PROJECT_CONTEXT.md`).
> Le texte d'origine est conservé ; les décisions et corrections ultérieures sont signalées
> par **[MàJ 2026-12-10]**.

---

## 1. D'où on part

### Le compte AWS

| Élément | Valeur |
|---|---|
| Compte | `165289615316` (créé pour la formation Jedha) |
| Crédits initiaux | 200 $ |
| Crédits restants | **144,80 $** (relevé le 2026-12-10) |
| Date d'expiration | **~2027-03-15** (95 jours restants au 2026-12-10) |
| Type de plan | **plan gratuit (free plan)** : « l'accès aux services AWS prendra fin lorsque vos crédits seront épuisés ou que votre période gratuite arrivera à son terme » |

**[MàJ 2026-12-10]** Conséquence du free plan : la date du 2027-03-15 (ou l'épuisement des crédits)
est une **limite dure**, puisque le compte perd l'accès aux services. Fin de projet (§ 8) à boucler
**au plus tard vers le 2027-03-10**. Certains services peuvent être restreints en free plan : le premier
`streaming_enabled=true` (Kinesis) et la phase 6 (Managed Flink) le confirmeront.

Trois choses à vérifier **avant de commencer**, dans la console Billing :

1. **Montant restant et date d'expiration des crédits.** Le projet doit tenir dans
   cette fenêtre. Après l'expiration, tout ce qui tourne encore est facturé sur la carte.
2. **Type de plan.** Les comptes créés avec le nouveau Free Tier (depuis mi-2025)
   peuvent être sur un « free plan » : certains services peuvent y être restreints,
   et le compte est fermé à la fin de la période s'il n'est pas passé en plan payant.
   Vérifier en particulier que Kinesis, Firehose et Managed Flink sont utilisables.
3. **Services couverts par les crédits.** Certains crédits promotionnels excluent des
   services ou des frais (Marketplace, support…). Les services de ce projet sont
   normalement couverts, mais la page Credits l'indique.

### Le projet déjà présent : `air-quality-ml`

Projet de fin de formation Jedha (prédiction de pics PM10 à Paris), déployé dans le
même compte. Voir `docs/architecture.md` et `docs/infrastructure.md` de son dépôt.

| Caractéristique | air-quality-ml |
|---|---|
| Région | **eu-west-3 (Paris)** |
| Dépôt | `vinipi/air_quality_ml` (projet de groupe) |
| Profil AWS CLI local | `air-quality` |
| State Terraform | bucket `air-quality-ml-tfstate-165289615316` (eu-west-3) |
| Préfixe de nommage | `air-quality-ml-*` |
| Tags | **aucun tag** sur les ressources |
| Réseau | VPC par défaut, sous-réseaux publics, pas de NAT |

Ressources qui **consomment encore des crédits** même quand personne n'y touche :

| Ressource | Pourquoi ça coûte | Ordre de grandeur |
|---|---|---|
| Airflow sur ECS Fargate (1 vCPU / 4 Go) | EventBridge le démarre **tous les jours** à 05:40 UTC et l'arrête à 07:30 UTC | ~0,12 $/jour |
| 4 secrets Secrets Manager | 0,40 $/secret/mois | ~1,60 $/mois |
| Namespace Cloud Map (zone DNS privée) | zone hébergée Route 53 | ~0,50 $/mois |
| S3 (données, modèles, artefacts MLflow), ECR, logs | stockage | quelques centimes à 1 $/mois |
| MLflow sur Fargate | uniquement s'il a été démarré et oublié | ~0,07 $/h |

Soit environ **6 à 8 $/mois** en tâche de fond (estimation, à confirmer dans Cost Explorer
en filtrant sur la région eu-west-3). **Décision à prendre** : laisser tourner,
désactiver les schedules EventBridge `air-quality-ml-airflow-start/stop`, ou détruire
le projet avant l'expiration des crédits (voir § 8).

**[MàJ 2026-12-10] Décision : schedule Airflow coupé.** Ce sont des schedules
**EventBridge Scheduler** (groupe `default`), pas des règles EventBridge classiques.

- `air-quality-ml-airflow-start` → **DISABLED** (le 2026-12-10 vers 19:30 UTC, aucune tâche ECS
  ne tournait à ce moment-là) ;
- `air-quality-ml-airflow-stop` → laissé **ENABLED** volontairement : c'est un filet de sécurité qui
  ramène le service à 0 chaque jour à 07:30 UTC si Airflow est relancé à la main ;
- **Dérive Terraform** : le state d'air-quality déclare toujours `state = ENABLED`. Un `terraform apply`
  d'air-quality **réactivera** le démarrage quotidien. C'est voulu si on reprend ce projet.
- Restent facturés : secrets, zone Cloud Map, stockage (~2 à 3 $/mois).

Réactiver à la main (profil `air-quality`, eu-west-3) : récupérer la définition avec
`aws scheduler get-schedule --name air-quality-ml-airflow-start`, retirer `Arn`, `CreationDate`
et `LastModificationDate`, passer `State` à `ENABLED`, puis
`aws scheduler update-schedule --cli-input-json file://start.json`.
(`update-schedule` remplace toute la définition : il faut renvoyer la cible complète.)

---

## 2. Principe de séparation des deux projets

Objectif : pouvoir travailler sur `bluesky-rt`, le détruire, ou détruire `air-quality-ml`,
**sans jamais affecter l'autre**. La séparation se fait sur six axes.

| Axe | air-quality-ml | bluesky-rt |
|---|---|---|
| Dépôt Git | `vinipi/air_quality_ml` | **nouveau dépôt** `<owner>/bluesky-rt` |
| Région | eu-west-3 | **us-east-1** |
| Profil AWS CLI | `air-quality` | **`bluesky-rt`** (région us-east-1 par défaut) |
| State Terraform | `air-quality-ml-tfstate-…` | **bucket dédié** `bluesky-rt-tfstate-165289615316` |
| Nommage | `air-quality-ml-*` | **`bluesky-rt-*`** partout |
| Tags | aucun | `project = "bluesky-rt"`, `env = "dev"` (via `default_tags`) |

### Pourquoi us-east-1

- **Séparation visuelle** : dans la console, changer de région suffit pour ne voir
  que les ressources d'un projet. Les ressources régionales ne peuvent pas se mélanger.
- **Proximité de la source** : les instances publiques de Jetstream sont hébergées
  aux États-Unis (`us-east`, `us-west`). Un producer sur Fargate en us-east-1 aura
  une latence minimale.
- **Prix** : us-east-1 est en général la région la moins chère, et tous les services
  du projet (y compris Managed Flink) y sont disponibles.

### Ce qui reste partagé malgré tout (ressources globales au compte)

La région ne sépare pas tout. Ces points demandent une attention particulière :

| Ressource globale | Risque | Règle |
|---|---|---|
| **IAM** (rôles, policies) | noms uniques dans tout le compte | préfixer tous les noms par `bluesky-rt-` |
| **Noms de buckets S3** | uniques au niveau mondial | suffixer par l'ID de compte : `bluesky-rt-raw-165289615316` |
| **Fournisseur OIDC GitHub** (`token.actions.githubusercontent.com`) | **un seul par compte**, et il est **géré par le Terraform d'air-quality** (`terraform/github_actions.tf`) | dans bluesky-rt, le lire avec un `data "aws_iam_openid_connect_provider"`, **ne pas le créer**. Attention : un `terraform destroy` d'air-quality le supprimerait et casserait la CI de bluesky-rt (voir § 8) |
| **AWS Budgets, Cost Explorer, crédits** | voient tout le compte | budget filtré par tag pour le projet + budget global du compte (voir § 3) |
| **Free Tier** (Lambda, SNS, etc.) | partagé entre les projets | négligeable ici |

### Garde-fou contre le mauvais compte

Le poste local a aussi un profil `maxi-course` (autre compte, ca-central-1) et
`terraform-lab`. Pour éviter d'appliquer au mauvais endroit, verrouiller le compte
dans le provider :

```hcl
provider "aws" {
  region              = var.aws_region          # "us-east-1"
  allowed_account_ids = ["165289615316"]

  default_tags {
    tags = {
      project = "bluesky-rt"
      env     = "dev"
    }
  }
}
```

### Le `CLAUDE.md` est actuellement au mauvais endroit

Il a été rédigé dans le dépôt `air_quality_ml` (non versionné). Tant qu'il y reste,
Claude Code le charge quand on travaille sur air-quality, ce qui mélange les deux
contextes. **Le déplacer dans le nouveau dépôt** dès sa création.

---

## 3. Mise en place initiale (jour 0)

Checklist dans l'ordre. Rien de facturé à l'heure n'est créé à cette étape.

1. **Relever les crédits** (montant, date, plan) et compléter le tableau du § 1.
2. **Décider du sort d'air-quality** pendant le projet (laisser tourner ou couper le schedule).
3. **Créer le dépôt** `bluesky-rt` (local + GitHub), y placer `CLAUDE.md` et ce fichier
   dans `docs/context.md`, avec un `.gitignore` qui exclut `.terraform/`, `*.tfstate*`,
   `.env`, `.venv/`, et les gros fichiers de `data/`.
4. **Créer le profil AWS** :
   ```bash
   aws configure --profile bluesky-rt      # mêmes clés (ou un utilisateur IAM dédié), région us-east-1
   export AWS_PROFILE=bluesky-rt           # PowerShell : $env:AWS_PROFILE = "bluesky-rt"
   aws sts get-caller-identity             # doit renvoyer 165289615316
   ```
5. **Bootstrap du state** (`infra/bootstrap/`) : bucket `bluesky-rt-tfstate-165289615316`
   en us-east-1, versionné, accès public bloqué, verrouillage par `use_lockfile = true`
   (même approche que dans air-quality, sans DynamoDB). Ne **pas** réutiliser le bucket
   de state d'air-quality, même avec une autre clé.
6. **Infra de base** (`infra/envs/dev/`), sans coût horaire :
   - activation du tag de répartition des coûts `project` (`aws_ce_cost_allocation_tag`).
     Le tag n'apparaît dans Billing qu'après la création de ressources taguées,
     et l'activation peut prendre jusqu'à 24 h ;
   - `aws_budgets_budget` **filtré sur `project = bluesky-rt`**, alertes à 20 $ et 50 $ ;
   - un second budget **sur tout le compte**, pour surveiller la consommation des crédits
     par les deux projets ;
   - dans les deux budgets, **exclure les crédits** du calcul (`include_credit = false`
     dans `cost_types`). Sinon le coût net reste à 0 $ tant qu'il reste des crédits
     et les alertes ne se déclenchent jamais ;
   - abonnement e-mail SNS pour les alertes.
7. **Enregistrer un premier échantillon** Jetstream (`scripts/record_sample.py`, 60 s)
   dans `data/samples/`. Il sert de base à tous les tests, sans réseau ni AWS.

---

## 4. Points de conception à connaître avant de coder

### Jetstream

- Instances publiques : `jetstream1|2.us-east.bsky.network` et `jetstream1|2.us-west.bsky.network`,
  endpoint `wss://<host>/subscribe`. Confirmer dans le README officiel
  (`github.com/bluesky-social/jetstream`) avant de figer la valeur par défaut de `JETSTREAM_URL`.
- **[MàJ 2026-12-10]** Vérifié dans la doc officielle (`bsky.network/docs/jetstream`) et sur le flux
  réel : il existe une **v2 recommandée**, `wss://jetstream.us-east|us-west.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents`,
  avec les paramètres `collections`, `dids`, `kinds` (commit, identity, account, sync) et `cursor`.
  Les messages sont enveloppés dans `{"$type":"message","payload":{...}}`, les champs de commit sont
  à plat (`payload.collection`, `payload.rkey`…), le temps est `payload.time` (ISO 8601 en µs) et le
  curseur est un **`seq` monotone, inclusif** (délivrance at-least-once). Reprise en direct possible
  sur ~36 h ; au-delà, HTTP 400. Limites : 100 collections et 10 000 DID par abonnement. La v1
  (ci-dessous) fonctionne toujours et expose aussi le `seq` dans un champ `cursor`. Le producer
  utilise la v2 par défaut et sait lire les deux.
- Paramètres utiles : `wantedCollections` (répétable), `cursor` (en microsecondes,
  même unité que `time_us`), `compress` (zstd avec dictionnaire dédié, optionnel, à garder
  pour plus tard).
- **Reprise après coupure** : se reconnecter avec `cursor = dernier time_us - quelques secondes`
  pour ne pas perdre d'événements. Cela produit volontairement des doublons, absorbés par
  la clé de déduplication du `CLAUDE.md`. La rétention côté serveur est limitée (de l'ordre
  d'une journée, à vérifier) : au-delà, le trou est inévitable.
- Trois types d'événements (`kind`) : `commit`, `identity`, `account`. Les deux derniers
  arrivent même avec un filtre `wantedCollections` : le parser doit les reconnaître et les
  ignorer proprement (ce ne sont pas des événements malformés).
- `commit.operation` vaut `create`, `update` ou `delete`. **Un `delete` n'a pas de `record`** :
  ne pas l'envoyer en DLQ, et décider s'il compte dans les volumes.
- **Hashtags** : les lire dans `record.facets[].features[]` où
  `$type == "app.bsky.richtext.facet#tag"` (champ `tag`), plutôt que par regex sur le texte.
  Normaliser en minuscules.
- **Langues** : `record.langs` peut être absent, vide ou contenir plusieurs valeurs.
- **`record.createdAt` est fourni par le client** : il peut être faux, très ancien ou dans le
  futur. Utiliser `time_us` pour le fenêtrage ; `createdAt` seulement pour l'analyse, et
  le borner.

### Persistance du curseur

En local, un fichier suffit. Sur Fargate, le disque disparaît à chaque redémarrage
de tâche : stocker le curseur dans un petit item DynamoDB (table on-demand déjà
prévue), écrit toutes les N secondes et non à chaque événement.

### Format des lots envoyés à Kinesis

Un record Kinesis contient plusieurs événements. Format recommandé pour démarrer :
**JSON lignes (NDJSON) non compressé**, ≤ ~25 Ko par record. Ce choix a des
conséquences en aval :

- **Firehose → Parquet** : Firehose reçoit les records Kinesis tels quels, donc des lots.
  La conversion Parquet s'appuie sur un schéma Glue fixe, alors que le JSON de Jetstream
  est imbriqué et variable. Prévoir une **Lambda de transformation Firehose** qui
  dé-agrège les lots et aplatit chaque événement vers un schéma stable (alternative :
  la dé-agrégation multi-records du partitionnement dynamique, plus chère). **Valider ce
  point tôt en phase 2** avec un petit test. C'est le principal risque technique de l'archivage.
- **Lambda aggregator** : `ReportBatchItemFailures` fonctionne au niveau du **record Kinesis**,
  pas de l'événement. Un record rejoué rejoue tout son lot. L'idempotence doit donc couvrir
  le rejeu d'un lot entier.
- **Firehose facture chaque record par tranche de 5 Ko** : des lots de ~25 Ko évitent de
  payer 5 Ko pour un événement de 1 Ko.

### Idempotence des compteurs DynamoDB

Piège classique : `UpdateItem` avec `ADD count :n` **n'est pas idempotent**. Un rejeu
compte deux fois. Pistes, à comparer pendant la phase 3 (c'est l'un des apprentissages
du projet) :

- enregistrer chaque lot traité (clé = `shardId` + numéro de séquence) avec une écriture
  conditionnelle, dans la même transaction que l'incrément (`TransactWriteItems`) ;
- ou écrire des contributions partielles à clé déterministe (fenêtre + shard + séquence),
  puis les sommer à la lecture.

Agréger **en mémoire** dans la Lambda avant d'écrire : une écriture par
(fenêtre, dimension) et par invocation, jamais une par événement. Régler
`MaximumBatchingWindowInSeconds` pour que chaque invocation traite plus de données.
C'est le levier principal de coût DynamoDB.

### DLQ

Pour une source Kinesis, la destination « on-failure » de l'event source mapping
reçoit **seulement des métadonnées** (shard, plages de numéros de séquence), pas le
contenu des records. Pour garder les événements malformés eux-mêmes, la Lambda doit
les **envoyer explicitement dans SQS** (`SendMessage`) puis continuer le traitement.
Les deux mécanismes sont complémentaires.

### Limites de lecture du shard

Un shard accepte 5 `GetRecords`/s et 2 Mo/s en lecture, **partagés entre tous les
consommateurs**. Lambda + Firehose, ça passe. Ajouter Flink en phase 6 peut provoquer
des `ReadProvisionedThroughputExceeded`. C'est à observer en phase 7, pas à contourner
d'emblée avec l'Enhanced Fan-Out, qui est payant.

---

## 5. Organisation du Terraform : séparer le persistant de l'éphémère

Le temps est compté et plusieurs ressources sont facturées à l'heure. Pour pouvoir
**tout éteindre en fin de séance sans perdre les données**, séparer deux niveaux :

| Niveau | Contenu | Cycle de vie |
|---|---|---|
| **Socle** (persistant) | buckets S3, Glue Catalog, workgroup Athena (limite de données scannées), tables DynamoDB, SQS, SNS, budgets, rôles IAM, ECR | créé une fois, détruit en fin de projet |
| **Streaming** (éphémère) | stream Kinesis, Firehose, event source mapping Lambda, service ECS du producer, application Flink | allumé pendant les séances, éteint ensuite |

Mise en œuvre la plus simple : une variable `streaming_enabled` (bool) qui pilote un
`count` sur le module streaming. `terraform apply -var streaming_enabled=false` éteint
tout ce qui coûte à l'heure en une commande, sans toucher au socle. (Rappel : tout
`apply` demande validation, voir `CLAUDE.md`.)

Rétention des logs : 7 jours partout (air-quality est à 14 jours, ne pas copier).

---

## 6. Estimation des coûts (us-east-1)

Prix publics us-east-1 relevés de mémoire, à confirmer avec l'AWS Pricing Calculator.
Volume supposé : posts uniquement, quelques dizaines d'événements/s, ~1 Ko par événement.

| Poste | Tarif | Si allumé 24 h/24 pendant 4 semaines | Si allumé ~40 h au total |
|---|---|---|---|
| Kinesis, 1 shard provisionné | 0,015 $/shard-h | ~10 $ | ~0,60 $ |
| Kinesis, PUT (lots de 25 Ko) | 0,014 $/million d'unités | < 0,10 $ | ~0 $ |
| Producer Fargate 0,25 vCPU / 0,5 Go + IPv4 publique | ~0,017 $/h | ~11,5 $ | ~0,70 $ |
| Firehose + conversion Parquet | ~0,047 $/Go | ~3,5 $ | ~0,20 $ |
| DynamoDB on-demand | ~0,63 $/million d'écritures | 1 à 5 $ selon le batching | < 0,50 $ |
| Lambda, SQS, SNS, S3, Athena, logs | — | < 1 $ | < 0,50 $ |
| Managed Flink (phase 6) | ~0,22 $/h minimum | **interdit en continu** (~37 $) | ~2 $ pour 10 h |
| **Total** | | **~27 à 30 $** | **~3 à 5 $** |

Conclusion : **allumé en continu, le projet dépasse l'objectif de 20 $** du `CLAUDE.md`,
même sans Flink. Stratégie retenue :

- le streaming est allumé **pendant les séances** et éteint ensuite (§ 5) ;
- pour observer un comportement sur la durée (dérive, alertes de tendance), prévoir
  une ou deux fenêtres continues de 24 à 48 h, annoncées à l'avance ;
- en phase 1, le producer tourne **en local** (gratuit). Fargate n'arrive qu'en phase 5 ;
- ajouter les likes (phase 7) multiplie le volume, donc les coûts Firehose et DynamoDB
  par 10 environ : seulement sur des fenêtres courtes.

---

## 7. Plan de travail dans le temps restant

La feuille de route du `CLAUDE.md` compte 7 phases, ce qui est ambitieux pour quelques
semaines. Ordre proposé, avec ce qui est indispensable et ce qui est optionnel si le temps
manque :

| Semaine | Contenu | Priorité |
|---|---|---|
| 1 | Jour 0 (§ 3) · Phase 1 : producer en local, `--dry-run` puis vers Kinesis | indispensable |
| 1–2 | Phase 2 : Firehose → S3 Parquet → Athena. Valider tôt la dé-agrégation (§ 4) | indispensable |
| 2 | Phase 3 : aggregator, idempotence, DLQ | indispensable (cœur du sujet) |
| 3 | Phase 4 : alertes SNS · Phase 5 : producer sur Fargate + CI | 4 rapide ; 5 important |
| 3–4 | Phase 6 : Flink, en 2 ou 3 séances courtes **toujours arrêtées** | optionnel mais très formateur |
| 4 | Phase 7 : charge, likes, passage à 2 shards (sur validation) | optionnel |
| **J-3 avant l'expiration** | **Fin de projet (§ 8)** | **impératif** |

Pour chaque phase, consigner dans le README ce qui a été appris (demandé par le `CLAUDE.md`).
Ce journal compte autant que le code pour un portfolio.

CI (phase 5) : GitHub Actions avec OIDC, rôle `bluesky-rt-github-ci` dont la trust policy
est restreinte au dépôt `<owner>/bluesky-rt`, et qui s'appuie sur le fournisseur OIDC existant
(§ 2). Commencer en lecture seule (`terraform plan`), sans droit d'`apply`.

---

## 8. Fin de projet, avant l'expiration des crédits

À faire **au plus tard quelques jours avant la date d'expiration**, pour garder une marge :

1. Exporter ce qu'on veut garder : quelques requêtes Athena et leurs résultats, captures
   de dashboards, un petit extrait Parquet dans `data/samples/` si utile au portfolio.
2. Arrêter l'application Flink si elle existe, puis `terraform destroy` du streaming,
   puis du socle (vider les buckets ; ils sont versionnés, il faut donc supprimer aussi les versions).
3. Supprimer les ressources que Terraform ne gère pas : log groups créés automatiquement
   par Lambda ou ECS (s'ils n'ont pas été déclarés dans Terraform), images ECR, et en
   dernier le bucket de state.
4. Contrôler dans **Resource Explorer** et **Cost Explorer** (filtre région us-east-1 et tag
   `project`) qu'il ne reste rien.
5. **Air-quality** : décider s'il est conservé, au moins le temps de la présentation ou du
   portfolio. Après expiration, ses ~6 à 8 $/mois seront facturés. S'il est détruit, son
   `terraform destroy` supprime aussi le fournisseur OIDC GitHub. Détruire bluesky-rt
   **avant**, ou retirer d'abord l'OIDC du state d'air-quality
   (`terraform state rm aws_iam_openid_connect_provider.github`) s'il doit survivre.
6. Si le compte est en free plan : vérifier ce qui se passe à la date d'expiration (fermeture
   du compte), et décider s'il faut le passer en plan payant ou le laisser se fermer.

En fin de **chaque séance** (rappel du `CLAUDE.md`) : état des ressources facturées à l'heure,
puis `streaming_enabled=false` ou `destroy`.

---

## 9. Questions encore ouvertes

- Montant exact des crédits restants et date d'expiration : ils fixent le calendrier réel.
- ~~Air-quality : le laisser tourner pendant le projet, couper son schedule, ou le détruire ?~~
  **[MàJ 2026-12-10]** schedule de démarrage coupé (voir § 1).
- Dépôt GitHub : public (portfolio) ou privé ? **[MàJ 2026-12-10]** public. S'il est public, ne jamais y committer
  d'IP personnelle (air-quality en a dans `project.tfvars`), d'e-mail d'alerte ni de secret.
  Les passer par variables d'environnement ou un `*.auto.tfvars` ignoré par Git.
- E-mail des alertes budget et SNS : à fournir en variable, pas en dur.
- Flink : PyFlink ou Java ? PyFlink est plus cohérent avec le reste du projet, Java mieux
  documenté côté Managed Flink.
