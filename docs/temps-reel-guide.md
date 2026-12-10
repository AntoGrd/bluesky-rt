# Le traitement temps réel : guide du data engineer

Ce document rassemble ce qu'il faut savoir pour concevoir et faire tourner un pipeline
de données en streaming : les concepts, la méthode, les difficultés classiques et les
réflexes à avoir. Les exemples viennent du projet `bluesky-rt` (Jetstream → Kinesis →
Lambda / Firehose).

---

## Sommaire

1. [Batch, micro-batch, streaming : de quoi parle-t-on ?](#1-batch-micro-batch-streaming--de-quoi-parle-t-on-)
2. [Les briques d'une architecture temps réel](#2-les-briques-dune-architecture-temps-réel)
3. [Le journal d'événements (Kafka, Kinesis…)](#3-le-journal-dévénements-kafka-kinesis)
4. [Kinesis ou Kafka ?](#4-kinesis-ou-kafka-)
5. [Le temps : event time, processing time, watermarks](#5-le-temps--event-time-processing-time-watermarks)
6. [Les fenêtres](#6-les-fenêtres)
7. [Les garanties de livraison et l'idempotence](#7-les-garanties-de-livraison-et-lidempotence)
8. [L'état (state)](#8-létat-state)
9. [Partitionnement, montée en charge et clés chaudes](#9-partitionnement-montée-en-charge-et-clés-chaudes)
10. [Les erreurs : retries, DLQ, poison pills](#10-les-erreurs--retries-dlq-poison-pills)
11. [Les schémas et leur évolution](#11-les-schémas-et-leur-évolution)
12. [Observabilité : ce qu'il faut mesurer](#12-observabilité--ce-quil-faut-mesurer)
13. [Tester un pipeline de streaming](#13-tester-un-pipeline-de-streaming)
14. [Coûts](#14-coûts)
15. [Exploitation : déployer, rejouer, corriger](#15-exploitation--déployer-rejouer-corriger)
16. [Checklist de conception](#16-checklist-de-conception)
17. [Questions fréquentes en entretien](#17-questions-fréquentes-en-entretien)
18. [Glossaire](#18-glossaire)
19. [Correspondance avec le projet bluesky-rt](#19-correspondance-avec-le-projet-bluesky-rt)

---

## 1. Batch, micro-batch, streaming : de quoi parle-t-on ?

| Mode | Principe | Latence typique | Exemples |
|---|---|---|---|
| **Batch** | On traite un gros volume borné, à intervalle fixe | minutes à heures | job Spark nocturne, DAG Airflow quotidien |
| **Micro-batch** | On découpe le flux en petits lots traités très souvent | secondes à minutes | Spark Structured Streaming, Firehose (tampon de 60 à 900 s) |
| **Streaming** | On traite chaque événement (ou petit groupe) dès son arrivée | millisecondes à secondes | Flink, Kafka Streams, Lambda branchée sur Kinesis |

**La différence de fond n'est pas la vitesse, c'est que les données ne sont pas bornées.**
Un batch traite « les ventes d'hier », un ensemble fini et connu. Un stream traite « les ventes »,
qui n'ont pas de fin. Toutes les difficultés du streaming en découlent : quand peut-on considérer
qu'un résultat est complet ? Que faire d'une donnée qui arrive en retard ? Où garder la mémoire
du calcul en cours ?

### Le temps réel est-il vraiment nécessaire ?

La première question à poser est : **qui agit sur le résultat, et en combien de temps ?**

- Détection de fraude, alerting, prix dynamiques, recommandations en session : oui.
- Tableau de bord consulté une fois par jour : non, un batch horaire suffit et coûte dix fois moins.
- « Le métier veut du temps réel » : demander quelle latence est réellement utile.
  « Moins de 5 minutes » se fait souvent en micro-batch, beaucoup plus simple à exploiter.

Le streaming coûte plus cher en infrastructure (des ressources allumées en permanence),
en complexité (état, ordre, doublons) et en exploitation (astreinte, reprises).
Il faut que la valeur métier le justifie.

### Architectures de référence

- **Architecture Lambda** : deux chemins en parallèle. Une *speed layer* en streaming donne
  un résultat approximatif et immédiat ; une *batch layer* recalcule le résultat exact plus tard.
  Elle est robuste, mais la logique existe en double, avec le risque que les deux versions divergent.
- **Architecture Kappa** : un seul chemin, en streaming. Pour recalculer, on **rejoue le journal**
  depuis le début. C'est plus simple, mais cela suppose un journal à longue rétention et un moteur
  capable de rattraper vite.

`bluesky-rt` est un mélange pragmatique : les compteurs sont calculés en streaming (Lambda,
puis Flink) et le flux brut est archivé dans S3 (Firehose), d'où on peut tout recalculer avec Athena.

---

## 2. Les briques d'une architecture temps réel

```
 Sources          Ingestion         Journal           Traitement          Stockage / exposition
 ─────────        ─────────         ───────           ──────────          ─────────────────────
 API, WebSocket   producer,         Kafka,            stateless : filtre,  base de serving
 CDC (Debezium),  agents,           Kinesis,          enrichissement       (DynamoDB, Redis,
 logs, IoT,       connecteurs       Pub/Sub,          stateful : agrégats, Cassandra, Druid…)
 clics web        (Kafka Connect)   Event Hubs        jointures, fenêtres  data lake (S3 Parquet)
                                                      (Flink, Spark,       alertes (SNS, Slack)
                                                       Kafka Streams,      autres topics
                                                       Lambda)
```

| Brique | Rôle | Question clé |
|---|---|---|
| **Source** | produit les événements | puis-je reprendre là où je me suis arrêté (curseur, offset, LSN) ? |
| **Ingestion** | lit la source et écrit dans le journal | que se passe-t-il si le journal est indisponible ? |
| **Journal** | stocke, ordonne et distribue | combien de temps garder les données ? avec quelle partition key ? |
| **Traitement** | transforme et agrège | a-t-il un état ? comment le sauvegarder ? |
| **Sink** | rend le résultat utilisable | l'écriture est-elle idempotente ? |

**Stateless ou stateful ?** Un traitement *stateless* regarde chaque événement isolément
(filtrer, parser, enrichir avec une table statique). Il est facile à paralléliser et à redémarrer.
Un traitement *stateful* se souvient du passé (compter, dédupliquer, joindre deux flux, détecter
une tendance). C'est là que se trouve toute la difficulté du streaming (voir § 8).

---

## 3. Le journal d'événements (Kafka, Kinesis…)

C'est la pièce centrale. Un journal (*log*) est une **liste d'événements en ajout seul
(append-only), ordonnée, conservée pendant une durée donnée, que plusieurs lecteurs consultent
indépendamment**.

```
partition / shard 0 :  [e0][e1][e2][e3][e4][e5][e6] ◄── le producer ajoute à la fin
                              ▲              ▲
                    lecteur A (offset 2)   lecteur B (offset 5)
```

### Concepts

| Concept | Kafka | Kinesis | Signification |
|---|---|---|---|
| Le flux | *topic* | *stream* | un canal nommé |
| L'unité de parallélisme | *partition* | *shard* | une sous-file ordonnée ; plus il y en a, plus le débit est élevé |
| La position | *offset* | *sequence number* | numéro de l'événement dans la partition |
| La clé de répartition | *key* | *partition key* | hachée pour choisir la partition |
| La rétention | configurable, illimitée possible | 24 h à 365 jours | durée pendant laquelle on peut relire |
| Un groupe de lecteurs | *consumer group* | application KCL, event source mapping | se partagent les partitions |

### Ce que le journal apporte

1. **Découplage** : le producer ne connaît pas les consommateurs. On ajoute un lecteur sans toucher au reste.
2. **Tampon** : si un consommateur ralentit, les données s'accumulent dans le journal, pas en mémoire.
3. **Rejeu** : chaque lecteur gère sa position. Revenir en arrière permet de retraiter après un bug.
4. **Ordre** : garanti **à l'intérieur d'une partition**, jamais entre partitions.

### Ce qu'il faut retenir sur l'ordre

L'ordre n'est garanti que pour des événements qui ont **la même partition key**. Si l'ordre compte
par utilisateur (par exemple « création » puis « suppression »), on utilise l'identifiant utilisateur
comme clé. Si l'ordre ne compte pas, une clé aléatoire répartit mieux la charge : c'est le choix
de `bluesky-rt`, car l'event time est porté par l'événement lui-même.

---

## 4. Kinesis ou Kafka ?

Même modèle mental, mais des compromis différents.

| | **Kinesis Data Streams** | **Apache Kafka** (self-hosted, MSK, Confluent) |
|---|---|---|
| Exploitation | entièrement géré, aucun serveur | à opérer (brokers, stockage, mises à jour) ou service managé |
| Unité de capacité | shard : 1 Mo/s ou 1 000 records/s en écriture, 2 Mo/s en lecture **partagés** | dépend des brokers et des disques, bien plus élevé par partition |
| Lecteurs multiples | se partagent les 2 Mo/s du shard, sauf *Enhanced Fan-Out* (payant) | chaque consumer group lit indépendamment, limité par le réseau des brokers |
| Rétention | 24 h par défaut, jusqu'à 365 jours (payant) | libre, illimitée possible, et *tiered storage* |
| Compaction | non | oui (*log compaction* : on garde la dernière valeur par clé) |
| Exactly-once | non (at-least-once + idempotence côté consumer) | oui entre topics Kafka (producer idempotent + transactions) |
| Gestion des offsets | côté consumer (KCL → table DynamoDB ; Lambda → interne) | stockés dans Kafka (`__consumer_offsets`) |
| Montée en charge | *split* et *merge* de shards | ajout de partitions (pas de retrait ; la répartition des clés change) |
| Écosystème | Firehose, Lambda, Managed Flink, Glue Schema Registry | Kafka Connect, Kafka Streams, ksqlDB, Schema Registry, des centaines de connecteurs |
| Coût à petite échelle | très faible (0,015 $/h par shard) | élevé (un cluster minimal tourne en permanence) |
| Coût à grande échelle | devient cher (beaucoup de shards, PUT, fan-out) | plus économique par Mo |
| Portabilité | AWS uniquement | partout (cloud, on-premise) |

**En pratique** : Kinesis convient bien à une équipe AWS, à un volume modéré et quand on ne veut pas
opérer de cluster. Kafka est le standard de l'industrie dès que le volume, le nombre de consommateurs
ou l'écosystème (CDC, connecteurs) comptent. **Les concepts sont transposables** : ce que tu apprends
sur Kinesis (partitions, offsets, rétention, rejeu, ordre par clé) vaut pour Kafka, Pub/Sub, Event Hubs
ou Redpanda.

---

## 5. Le temps : event time, processing time, watermarks

C'est **le** concept qui distingue quelqu'un qui connaît le streaming.

### Trois horloges

| Horloge | Définition | Dans bluesky-rt |
|---|---|---|
| **Event time** | quand l'événement s'est produit | `time` (v2) ou `time_us` (v1) |
| **Ingestion time** | quand il est entré dans le pipeline | arrivée dans Kinesis |
| **Processing time** | quand le moteur le traite | exécution de la Lambda |

En théorie, ces trois instants sont proches. En pratique, l'écart varie : réseau, mobile hors ligne
qui se resynchronise, consommateur en retard, rejeu de la veille…

**Règle d'or : on calcule sur l'event time.** Sinon, rejouer les données d'hier les compterait
« maintenant », et une panne de 10 minutes créerait un faux pic au redémarrage. Le processing time
ne sert qu'à mesurer le retard du pipeline.

> Piège : l'event time fourni **par le client** (ici `record.createdAt`) n'est pas fiable. Il peut
> être faux, dans le futur ou vieux de plusieurs années. On préfère un horodatage posé par un serveur
> de confiance (`time` de Jetstream), ou on borne la valeur du client.

### Désordre et retard

Les événements n'arrivent pas forcément dans l'ordre de leur event time :

```
ordre d'arrivée :   e(12:00:01)  e(12:00:03)  e(11:59:58)  e(12:00:02)
                                               ▲ en retard : appartient à la minute précédente
```

Question : **quand peut-on fermer la fenêtre de 11:59 et publier son résultat ?**
On ne peut jamais en être sûr, puisqu'un événement en retard peut toujours arriver.

### Les watermarks

Un **watermark** est l'affirmation du moteur : « je pense avoir reçu tous les événements
antérieurs à T ». Quand le watermark dépasse la fin d'une fenêtre, celle-ci est déclenchée.

Calcul typique : `watermark = max(event time vu) - retard toléré`.

- Retard toléré court : résultats rapides, mais plus d'événements arrivent trop tard.
- Retard toléré long : résultats plus complets, mais publiés plus tard et avec un état plus gros en mémoire.

**C'est un compromis entre latence et complétude**, et il n'y a pas de bonne réponse universelle :
cela dépend du métier.

### Que faire des événements trop en retard ?

1. Les **ignorer** en les comptant dans une métrique (« late events dropped »).
2. Les envoyer dans une **sortie annexe** (*side output*) pour un traitement à part.
3. **Mettre à jour** le résultat déjà publié (*allowed lateness*) : le sink doit alors accepter
   les corrections, avec un upsert et non un insert.

---

## 6. Les fenêtres

Agréger un flux infini impose de le découper en morceaux finis : les fenêtres.

| Type | Forme | Usage | Exemple bluesky-rt |
|---|---|---|---|
| **Tumbling** (fixe) | `[12:00-12:01[ [12:01-12:02[` sans chevauchement | compteurs par période | posts par minute et par langue |
| **Sliding / hopping** (glissante) | durée 5 min, avance de 1 min : chevauchement | moyennes mobiles, tendances | top hashtags sur 5 et 15 min |
| **Session** | se ferme après N minutes d'inactivité par clé | parcours utilisateur | non utilisé |
| **Globale + trigger** | une fenêtre infinie, émission à intervalle | totaux cumulés | non utilisé |

Points d'attention :

- **Clé de fenêtre déterministe** : `minute = floor(event_time / 60 s)`. Le même événement tombe
  toujours dans la même fenêtre, même rejoué. C'est la base de l'idempotence.
- **Une fenêtre glissante multiplie l'état** : avec une fenêtre de 15 min avançant d'1 min, chaque
  événement appartient à 15 fenêtres. On stocke plutôt des « tranches » d'une minute qu'on additionne.
- **Fenêtres vides** : une minute sans aucun événement ne produit rien. Le consommateur du résultat
  doit savoir distinguer « 0 » de « pas de donnée ».
- **Fuseaux horaires** : tout en UTC dans le pipeline ; la conversion se fait à l'affichage.

---

## 7. Les garanties de livraison et l'idempotence

### Les trois sémantiques

| Sémantique | Signification | Comment on l'obtient | Risque |
|---|---|---|---|
| **At-most-once** | 0 ou 1 fois | on valide la position **avant** de traiter | perte de données |
| **At-least-once** | 1 fois ou plus | on valide la position **après** avoir traité | doublons |
| **Exactly-once** | exactement 1 fois | transactions de bout en bout, ou at-least-once + idempotence | complexité |

**Le cas réel** : on part presque toujours sur **at-least-once**, puis on rend les écritures
**idempotentes** pour neutraliser les doublons. On parle alors d'*effectively-once*.
Le « vrai » exactly-once n'existe que dans des systèmes fermés (Kafka → Kafka avec transactions,
Flink avec des sinks transactionnels). Dès qu'on écrit dans une base externe, c'est l'idempotence
qui fait le travail.

### D'où viennent les doublons ?

- Le producer renvoie après un timeout, alors que le premier envoi avait réussi.
- Le consumer plante après avoir écrit mais avant de valider sa position.
- On rejoue volontairement (reprise avec curseur reculé, retraitement après un bug).
- La source elle-même livre en at-least-once (Jetstream renvoie l'événement N à la reprise).

### Techniques d'idempotence

| Technique | Principe | Exemple |
|---|---|---|
| **Clé naturelle + upsert** | écrire `PUT clé → valeur` au lieu de `INSERT` | `PutItem` DynamoDB sur une clé déterministe |
| **Table de déduplication** | mémoriser les identifiants déjà vus, avec un TTL | `did\|collection\|rkey\|rev` dans un set avec expiration |
| **Écriture conditionnelle** | « écris seulement si ce lot n'a pas déjà été appliqué » | `TransactWriteItems` : marqueur de lot + incrément |
| **Contributions partielles** | chaque lot écrit sa propre ligne, on additionne à la lecture | clé `fenêtre#shard#numéro de séquence` |
| **Recalcul complet** | la valeur d'une fenêtre est recalculée et écrasée | fenêtre fermée → `PUT` du total final |

> **Piège classique** : `UPDATE compteur = compteur + n` (ou `ADD` dans DynamoDB) **n'est pas
> idempotent**. Rejouer le lot compte deux fois. C'est l'un des sujets de la phase 3.

### La règle du curseur

Que ce soit le producer avec Jetstream ou le consumer avec Kinesis, l'ordre est toujours le même :

```
1. lire  →  2. traiter / écrire le résultat  →  3. valider la position (curseur, offset, checkpoint)
```

Inverser 2 et 3 transforme at-least-once en at-most-once, avec des pertes silencieuses.

---

## 8. L'état (state)

Un traitement stateful a besoin de mémoire : compteurs de fenêtres ouvertes, identifiants déjà vus,
moyenne récente d'un hashtag…

### Où le garder ?

| Option | Avantages | Inconvénients |
|---|---|---|
| **Dans le moteur** (Flink, Kafka Streams) | très rapide, local, sauvegardé par checkpoint | il faut gérer sa taille et sa migration |
| **Base externe** (DynamoDB, Redis) | simple, partagée, survit à tout | latence et coût par accès, et la concurrence à gérer |
| **En mémoire, sans sauvegarde** | trivial | perdu au redémarrage : acceptable seulement si on peut le reconstruire |

Une Lambda est **sans état entre deux invocations** : l'état va donc dans DynamoDB. Flink garde
l'état localement et le sauvegarde (checkpoint) dans S3. C'est l'une des grandes différences entre
les phases 3 et 6.

### Checkpoints

Un **checkpoint** est une photo cohérente de l'état **et** des positions de lecture, prise à
intervalles réguliers. Au redémarrage, on recharge la photo et on relit le journal depuis les
positions enregistrées. C'est ce qui permet à Flink d'offrir l'exactly-once sur son état interne.

### À surveiller

- **Taille de l'état** : une déduplication sans TTL grossit indéfiniment. **Toujours une expiration**.
- **Cardinalité des clés** : compter par hashtag, c'est des millions de clés possibles.
- **Évolution** : changer la structure de l'état d'un job déjà en production demande une migration
  (*savepoint* + compatibilité de schéma dans Flink).

---

## 9. Partitionnement, montée en charge et clés chaudes

### Le parallélisme est borné par les partitions

Un shard ou une partition est lu par **un seul** lecteur d'un même groupe. Avec 4 partitions,
le 5e consommateur reste inactif. Pour monter en charge, on augmente les partitions, et donc on
choisit leur nombre en anticipant.

### Bien choisir la partition key

| Clé | Effet |
|---|---|
| aléatoire | charge parfaitement répartie, mais aucun ordre |
| identifiant d'entité (utilisateur, commande) | ordre garanti par entité, charge répartie si les entités sont nombreuses et homogènes |
| constante | tout dans une seule partition : ordre global, aucun parallélisme |

### Les clés chaudes (*hot keys*, *data skew*)

Si une clé concentre une part énorme du trafic, sa partition sature pendant que les autres dorment.

> **Vécu dans bluesky-rt** : pendant le premier enregistrement, un seul compte a publié 62 920 posts
> en 60 s, environ 95 % du trafic. Avec une partition key = `did`, un shard aurait été saturé.

Parades : ajouter un suffixe aléatoire à la clé chaude (*salting*) puis réagréger, pré-agréger
avant le journal, ou filtrer ou plafonner les sources anormales (bots).

### Backpressure

Quand l'aval est plus lent que l'amont, il faut un mécanisme qui **ralentit la lecture** plutôt
que de remplir la mémoire jusqu'au crash. Exemples : une file bornée dans le producer, ou le crédit
réseau de Flink. Sans backpressure, un pic se transforme en *out of memory*.

### Les limites concrètes d'un shard Kinesis

- Écriture : 1 000 records/s **ou** 1 Mo/s → regrouper les petits événements par lots.
- Lecture : 5 appels `GetRecords`/s et 2 Mo/s **partagés entre tous les consommateurs** →
  ajouter un 3e consommateur (Flink) peut provoquer des `ReadProvisionedThroughputExceeded`.

---

## 10. Les erreurs : retries, DLQ, poison pills

### Typologie

| Erreur | Exemple | Réaction |
|---|---|---|
| **Transitoire** | timeout, throttling, base momentanément indisponible | retry avec backoff exponentiel et jitter |
| **Permanente sur un événement** (*poison pill*) | JSON invalide, champ manquant | **ne pas réessayer en boucle** : l'envoyer en DLQ et continuer |
| **Permanente globale** | mauvaises permissions, table supprimée | stopper, alerter, corriger, rejouer |

### Le piège du poison pill

Dans un journal, un consommateur traite les événements dans l'ordre. Si l'événement 1 000 fait
planter le traitement et qu'on réessaie indéfiniment, **toute la partition est bloquée** :
c'est un *head-of-line blocking*. Les données s'accumulent, le retard explose.

Réponses :
- valider et isoler : un événement invalide part dans une **DLQ** (*dead letter queue*, ici SQS)
  avec son contenu et la raison de l'erreur ;
- signaler un échec partiel : `ReportBatchItemFailures` sur Lambda indique quel record a échoué
  pour ne rejouer que celui-ci et les suivants ;
- borner : nombre maximal de tentatives et âge maximal des records, puis destination *on-failure*.

> Sur Kinesis, la destination *on-failure* de Lambda ne reçoit que des **métadonnées** (shard, plage
> de numéros de séquence), pas le contenu. Pour garder l'événement lui-même, il faut l'envoyer
> explicitement en DLQ.

### Une DLQ sans suivi ne sert à rien

Il faut une alarme sur sa profondeur, un outil pour inspecter les messages et une procédure pour
les rejouer une fois le bug corrigé.

---

## 11. Les schémas et leur évolution

Les producteurs et les consommateurs évoluent séparément. Un champ renommé côté source casse
silencieusement l'aval.

- **Format** : JSON (lisible, sans contrat), Avro ou Protobuf (compacts, typés, avec règles
  d'évolution). Parquet sert au stockage analytique, pas au transport.
- **Schema registry** (Confluent, Glue) : référentiel central qui refuse un changement incompatible.
- **Compatibilité** : *backward* (le nouveau lecteur lit les anciennes données), *forward* (l'ancien
  lecteur lit les nouvelles), *full* (les deux). Ajouter un champ optionnel ne casse rien ;
  renommer ou changer un type casse.
- **Couches de données** : garder le **brut** (*bronze*, la source telle quelle, pour pouvoir tout
  rejouer), puis une version **nettoyée et typée** (*silver*), puis les **agrégats** métier (*gold*).

> Dans bluesky-rt, le producer transmet le JSON **brut** de Jetstream (bronze). La normalisation
> en schéma fixe se fera à l'entrée de Firehose (phase 2), qui exige un schéma stable pour écrire
> du Parquet.

---

## 12. Observabilité : ce qu'il faut mesurer

Un pipeline batch qui échoue se voit le matin. Un stream qui ralentit se dégrade sans bruit.
**Les métriques sont indispensables.**

| Métrique | Question | Sur AWS |
|---|---|---|
| **Consumer lag** | combien de retard le consommateur a-t-il ? | `IteratorAgeMilliseconds` (Kinesis / Lambda) |
| **Freshness** | quel est l'âge de la donnée la plus récente dans le résultat ? | horodatage de la dernière fenêtre écrite |
| **Débit entrant et sortant** | combien d'événements par seconde ? un écart = des pertes ? | `IncomingRecords`, `GetRecords.Records` |
| **Throttling** | atteint-on les limites ? | `WriteProvisionedThroughputExceeded` |
| **Erreurs** | combien d'échecs, de DLQ, de retries ? | erreurs Lambda, profondeur SQS |
| **Latence de bout en bout** | combien de temps entre l'event time et le résultat ? | métrique applicative |
| **Événements en retard** | combien arrivent après la fermeture de la fenêtre ? | métrique applicative |

**Alertes minimales** : retard au-delà de N minutes, DLQ non vide, aucune donnée entrante depuis
N minutes (le signe d'un producer mort), coût anormal.

**Logs** : jamais un log par événement (coût et bruit). On logge des statistiques agrégées
toutes les N secondes, plus le premier exemplaire de chaque type d'erreur.

---

## 13. Tester un pipeline de streaming

| Niveau | Quoi | Comment |
|---|---|---|
| **Logique pure** | parsing, clé de fenêtre, déduplication, agrégation | tests unitaires classiques, sans réseau |
| **Temps** | linger, fenêtres, watermarks, TTL | **horloge injectée** (fausse horloge) plutôt que `time.time()` |
| **Données réelles** | formats inattendus, champs manquants | **rejouer des échantillons enregistrés** (`data/samples/`) |
| **Pannes** | échec partiel, retry, reprise au curseur | doublures (*stubs*) qui échouent à la demande |
| **Idempotence** | rejouer un lot ne change pas le résultat | traiter deux fois le même lot, comparer |
| **Charge** | saturation, backpressure, coût | rejouer un échantillon en x10 ou x100 |

Réflexe : **séparer la logique (pure, testable) de l'I/O (WebSocket, Kinesis, DynamoDB)**.
Dans le producer, `Pipeline.handle` ne connaît ni le réseau ni AWS, d'où des tests rapides et
déterministes.

---

## 14. Coûts

Le streaming coûte en continu, même la nuit, même sans trafic.

| Poste | Levier |
|---|---|
| Ressources allumées en permanence (shards, cluster, Flink) | dimensionner juste ; éteindre ce qui n'est pas en production |
| Facturation à la requête (PUT, écritures en base) | **regrouper** : lots par record, agrégation en mémoire avant écriture |
| Facturation par tranche (Kinesis : 25 Ko, Firehose : 5 Ko) | des lots proches de la tranche |
| Petits fichiers dans le data lake | tampon plus long, compaction périodique |
| Logs | rétention courte, pas de log par événement |
| Lecture multiple (fan-out) | partager le débit tant que c'est possible |

**Ordre de grandeur bluesky-rt** : agréger en mémoire dans la Lambda fait passer de ~50 écritures
DynamoDB/s (une par post) à quelques-unes par minute, soit un facteur de plus de 100.

---

## 15. Exploitation : déployer, rejouer, corriger

- **Déployer un job stateful** : arrêt avec sauvegarde (*savepoint*), déploiement, reprise depuis
  la sauvegarde. Vérifier la compatibilité de l'état avant.
- **Rejouer (*backfill*)** : repositionner le curseur dans le passé (dans la limite de la
  rétention), ou relire l'archive brute. Le sink doit être idempotent, sinon tout est compté deux fois.
- **Corriger un bug de calcul** : corriger, puis recalculer les fenêtres concernées depuis le brut.
  C'est pour cela qu'**on garde toujours la donnée brute**.
- **Versionner les sorties** : un nouveau calcul écrit dans une nouvelle table ou un nouveau
  préfixe, et on bascule quand il est validé.
- **Runbook** : pour chaque alerte, une procédure écrite (« lag > 10 min : vérifier X, puis Y »).

---

## 16. Checklist de conception

À se poser **avant** d'écrire du code :

**Besoin**
- [ ] Quelle latence est réellement utile ? Le micro-batch suffirait-il ?
- [ ] Quel est le volume moyen et le volume en pic ? Avec quelle croissance ?
- [ ] Qui consomme le résultat, et sous quelle forme ?

**Source**
- [ ] Peut-on reprendre après une coupure (curseur, offset) ? Avec quelle rétention côté source ?
- [ ] La source livre-t-elle des doublons ? Hors d'ordre ?
- [ ] Quelle est la clé unique d'un événement ?

**Temps**
- [ ] Quel champ est l'event time ? Est-il fiable ?
- [ ] Quel retard tolérer ? Que faire des événements trop en retard ?

**Exactitude**
- [ ] Quelle sémantique de livraison ? Où est l'idempotence ?
- [ ] Que se passe-t-il si on rejoue une heure de données ?

**Erreurs**
- [ ] Où vont les événements invalides ? Qui les surveille ?
- [ ] Une erreur sur un événement peut-elle bloquer la partition ?

**Échelle**
- [ ] Quelle partition key ? Y a-t-il des clés chaudes possibles ?
- [ ] Combien de partitions, et comment en ajouter ?

**État**
- [ ] Quel état, où, avec quelle expiration ? Comment le reconstruire ?

**Exploitation**
- [ ] Quelles métriques, quelles alertes ?
- [ ] Comment rejouer, comment déployer sans perte ?
- [ ] Combien ça coûte par jour, au repos et en pic ?

---

## 17. Questions fréquentes en entretien

Chaque réponse tient en quelques phrases, comme à l'oral, avec un exemple concret quand c'est
possible. Le paragraphe pour aller plus loin (indiqué « pour creuser ») montre que l'on maîtrise
les nuances.

### 1. Quelle différence entre event time et processing time ? Pourquoi calculer sur l'event time ?

**Réponse.** L'event time est l'instant où l'événement s'est produit dans le monde réel ;
le processing time est l'instant où le système le traite. On calcule sur l'event time parce
que le résultat doit refléter la réalité, et non les aléas du pipeline : avec le processing
time, une panne de 10 minutes crée un faux pic au redémarrage (tout le retard est compté
« maintenant »), et rejouer les données d'hier les compte aujourd'hui. Avec l'event time,
le résultat est **déterministe** : le même jeu de données donne le même résultat, quel que soit
le moment ou la vitesse du traitement.

**Pour creuser.** Le processing time reste utile pour mesurer le retard du pipeline
(`processing time - event time` = lag). Et il faut se méfier d'un event time fourni par le
client (horloge du téléphone fausse) : on préfère un horodatage serveur, ou on borne la valeur.

### 2. Qu'est-ce qu'un watermark ? Quel compromis règle-t-il ?

**Réponse.** Un watermark est une marque que le moteur fait avancer dans le flux et qui signifie
« je considère avoir reçu tous les événements antérieurs à T ». Quand il dépasse la fin d'une
fenêtre, le moteur peut la fermer et publier son résultat. On le calcule souvent comme
« plus grand event time vu moins un retard toléré ». Il règle le compromis
**latence / complétude** : un retard toléré court donne des résultats rapides mais laisse
passer plus d'événements « trop en retard » ; un retard long donne des résultats plus
complets, publiés plus tard, avec plus d'état à garder en mémoire.

**Pour creuser.** Les événements qui arrivent après le watermark peuvent être ignorés (et
comptés), envoyés dans une sortie annexe, ou déclencher une mise à jour du résultat
(*allowed lateness*), ce qui impose un sink capable d'upsert. Un watermark est une
**heuristique** : une source silencieuse (une partition sans trafic) peut le bloquer, d'où les
notions d'*idleness* dans Flink.

### 3. Comment obtenir de l'exactly-once ?

**Réponse.** En pratique, on combine **une livraison at-least-once et un sink idempotent** :
on accepte que des événements soient rejoués, mais les rejouer ne change pas le résultat.
On parle d'*effectively-once*. Les techniques : upsert sur une clé déterministe, table de
déduplication avec TTL, écriture conditionnelle (« seulement si ce lot n'a pas été appliqué »),
ou contributions partielles sommées à la lecture. Le vrai exactly-once de bout en bout n'existe
que dans des systèmes fermés : Kafka vers Kafka avec producer idempotent et transactions, ou
Flink avec checkpoints et sinks transactionnels (two-phase commit).

**Pour creuser.** Dès qu'on écrit dans une base externe ou qu'on appelle une API, aucun moteur ne
garantit l'exactly-once à notre place : c'est la conception du sink qui fait le travail. Et un
incrément (`compteur = compteur + n`) n'est **pas** idempotent : c'est le piège classique.
Exemple dans bluesky-rt : clé de déduplication `did|collection|rkey|rev`, compteurs par minute
écrits de façon conditionnelle dans DynamoDB.

### 4. Comment gérer un événement qui fait planter le consumer ?

**Réponse.** C'est un *poison pill*. Le danger est de le réessayer en boucle : dans un journal,
la lecture est séquentielle par partition, donc tout ce qui suit est bloqué et le retard explose.
On distingue d'abord les erreurs **transitoires** (timeout, throttling), qu'on réessaie avec backoff
exponentiel, des erreurs **permanentes** liées à l'événement (JSON invalide, champ manquant),
qu'on ne réessaie pas : on les **envoie dans une DLQ** avec leur contenu et la raison de l'erreur,
puis on continue. Sur Lambda + Kinesis, `ReportBatchItemFailures` permet de signaler le record
précis en échec au lieu de faire échouer tout le lot, et on borne les tentatives
(`MaximumRetryAttempts`, `MaximumRecordAgeInSeconds`).

**Pour creuser.** Une DLQ n'a de valeur que si elle est surveillée (alarme sur sa profondeur) et si
on a une procédure pour rejouer ses messages après correction. Sur Kinesis, la destination
*on-failure* de Lambda ne reçoit que des métadonnées, pas le contenu : il faut envoyer
explicitement l'événement en SQS.

### 5. Comment garantir l'ordre des événements ?

**Réponse.** L'ordre n'est garanti **qu'à l'intérieur d'une partition** (ou d'un shard). Pour que
les événements d'une même entité restent ordonnés, on leur donne la même partition key, par
exemple l'identifiant du client : ils tombent tous dans la même partition. Il n'y a pas d'ordre
global entre partitions, sauf à n'en utiliser qu'une, ce qui supprime tout parallélisme.

**Pour creuser.** L'ordre peut aussi être cassé par les retries du producer (un lot renvoyé passe
derrière un lot plus récent) : Kafka l'évite avec le producer idempotent. Quand on ajoute des
partitions, la correspondance clé → partition change : l'ordre n'est plus garanti pendant la
transition. Et souvent, il vaut mieux ne pas dépendre de l'ordre d'arrivée et s'appuyer sur
l'event time ou un numéro de version (`rev` dans Bluesky).

### 6. Que faire d'une clé chaude ?

**Réponse.** Une clé chaude concentre une grande partie du trafic sur une seule partition, qui sature
pendant que les autres sont inactives. Trois parades : le **salting** (ajouter un suffixe aléatoire,
par exemple `clé#0` à `clé#9`, pour répartir sur 10 partitions, puis réagréger dans une seconde
étape) ; la **pré-agrégation** en amont (on envoie un compteur toutes les secondes au lieu de chaque
événement) ; ou le **filtrage** si la clé est anormale (un bot).

**Pour creuser.** Il faut d'abord la détecter : métriques par partition, top-K des clés. Exemple
réel dans bluesky-rt : un compte a publié 62 920 posts en 60 s, soit environ 95 % du trafic. Avec
le `did` comme partition key, un shard aurait été saturé ; d'où une clé aléatoire côté producer,
et un futur plafond par compte pour les alertes de tendance.

### 7. Comment retraiter les données d'hier ?

**Réponse.** Deux possibilités. Si c'est dans la rétention du journal, on **repositionne la lecture**
dans le passé (offset ou timestamp dans Kafka, `AT_TIMESTAMP` dans Kinesis) et on relit. Sinon, on
relit l'**archive brute** (S3) avec un job batch ou en la réinjectant dans le flux. Dans les deux
cas, le prérequis est un **sink idempotent** et un calcul sur l'**event time** : sinon tout est
compté deux fois, ou daté d'aujourd'hui.

**Pour creuser.** On écrit souvent le retraitement dans une nouvelle table ou un nouveau préfixe,
puis on bascule après validation, plutôt que d'écraser en place. C'est la raison pour laquelle on
garde toujours la donnée brute : c'est ce qui permet de corriger un bug de calcul a posteriori.

### 8. Comment détecter qu'un pipeline de streaming va mal ?

**Réponse.** Avec quatre familles de signaux. Le **retard** : le consumer lag
(`IteratorAgeMilliseconds` sur Kinesis/Lambda) qui augmente veut dire que le traitement ne suit
plus. La **fraîcheur** : l'âge de la donnée la plus récente dans le résultat. Le **débit** : un
débit entrant à zéro signale un producer mort, et un écart entre entrée et sortie signale des pertes.
Les **erreurs** : taux d'échec, retries, DLQ non vide, throttling. On met des alertes sur chacun,
plus une alerte de coût.

**Pour creuser.** Le piège est le pipeline qui « tourne » sans erreur mais ne produit plus rien
(source muette, filtre trop strict) : seule une alerte sur l'absence de données le détecte. On
logge des statistiques agrégées, jamais un log par événement.

### 9. Kafka ou Kinesis ?

**Réponse.** Même modèle (journal partitionné, ordonné, rejouable), compromis différents.
**Kinesis** est entièrement géré et très bon marché à petite échelle, intégré à AWS (Lambda,
Firehose, Flink), mais avec des limites fixes par shard, une rétention bornée (365 jours maximum),
pas de compaction et pas d'exactly-once natif. **Kafka** est le standard du marché : débit bien
plus élevé, rétention libre, compaction, transactions, et un écosystème énorme (Connect, CDC avec
Debezium, Kafka Streams, Schema Registry), mais il faut l'opérer ou payer un service managé
(MSK, Confluent), cher à petite échelle. Je choisis Kinesis pour un volume modéré sur AWS sans
équipe d'exploitation, Kafka pour du volume, beaucoup de consommateurs, du CDC ou du multi-cloud.

**Pour creuser.** Sur Kinesis, les 2 Mo/s de lecture d'un shard sont partagés entre tous les
consommateurs ; au-delà de deux ou trois, il faut l'*Enhanced Fan-Out* (payant). Sur Kafka, chaque
consumer group lit indépendamment.

### 10. Tumbling ou sliding : quand utiliser l'une ou l'autre ?

**Réponse.** Une fenêtre **tumbling** découpe le temps en tranches fixes sans chevauchement : chaque
événement appartient à une seule fenêtre. On l'utilise pour des rapports par période (« posts par
minute », « ventes par heure »). Une fenêtre **sliding** (ou hopping) a une durée et un pas plus
petit que la durée : les fenêtres se chevauchent et chaque événement appartient à plusieurs.
On l'utilise pour des indicateurs lissés et réactifs (« top hashtags sur les 15 dernières minutes,
mis à jour chaque minute », moyenne mobile, détection de tendance).

**Pour creuser.** Une sliding de 15 minutes avec un pas d'une minute multiplie l'état par 15 ;
l'astuce consiste à stocker des tranches tumbling d'une minute et à les additionner. Il existe
aussi les fenêtres de **session** (fermées après une période d'inactivité par clé), adaptées aux
parcours utilisateur.

### 11. Pourquoi un journal entre la source et le traitement ?

**Réponse.** Pour quatre raisons. Le **découplage** : le producer ne connaît pas les
consommateurs, on en ajoute sans le toucher. Le **tampon** : si le traitement ralentit ou tombe,
les données s'accumulent dans le journal au lieu d'être perdues, et un pic de trafic est absorbé.
Le **rejeu** : chaque consommateur gère sa position et peut revenir en arrière après un bug.
La **diffusion** : plusieurs consommateurs lisent le même flux pour des usages différents.

**Pour creuser.** Dans bluesky-rt, le même stream Kinesis alimente la Lambda (compteurs temps
réel) et Firehose (archivage S3), et plus tard Flink, sans que le producer change. Sans journal,
le producer devrait écrire dans chaque destination et gérer les pannes de chacune.

### Questions bonus

**Qu'est-ce que la backpressure ?** Le mécanisme qui ralentit l'amont quand l'aval ne suit pas,
au lieu d'accumuler en mémoire jusqu'au crash. Exemples : une file bornée (le producer de
bluesky-rt arrête de lire la WebSocket quand sa file de 10 000 messages est pleine), les crédits
réseau de Flink, ou simplement le journal qui sert de tampon.

**Quelle différence entre at-most-once et at-least-once ?** Tout tient à l'ordre entre « traiter »
et « valider la position ». Valider avant de traiter : un crash perd l'événement (at-most-once).
Traiter avant de valider : un crash fait retraiter l'événement (at-least-once, donc des doublons).

**Qu'est-ce qu'un checkpoint ?** Une sauvegarde cohérente de l'état du traitement et des positions
de lecture, prise régulièrement. Au redémarrage, on recharge l'état et on relit le journal depuis
les positions sauvegardées : rien n'est perdu ni compté deux fois dans l'état interne.

**Comment dimensionner le nombre de partitions ?** On part du débit en pic (en écriture et en
lecture) divisé par la capacité d'une partition, avec une marge pour la croissance. Le
parallélisme maximal d'un groupe de consommateurs est égal au nombre de partitions, donc on
anticipe : ajouter des partitions plus tard casse la correspondance clé → partition.

**Comment faire évoluer un schéma sans casser les consommateurs ?** Avec des changements
compatibles (ajouter un champ optionnel avec une valeur par défaut), un format typé (Avro ou
Protobuf) et un schema registry qui refuse les changements incompatibles. Renommer un champ ou
changer son type demande une migration : on écrit les deux versions pendant une transition, ou on
crée un nouveau topic.

---

## 18. Glossaire

| Terme | Définition |
|---|---|
| **At-least-once** | chaque événement est traité au moins une fois ; des doublons sont possibles |
| **Backpressure** | mécanisme qui ralentit l'amont quand l'aval ne suit pas |
| **Checkpoint** | sauvegarde cohérente de l'état et des positions de lecture |
| **Consumer lag** | retard d'un consommateur par rapport à la fin du journal |
| **DLQ** | file où l'on dépose les messages qu'on ne sait pas traiter |
| **Event time** | instant où l'événement s'est produit dans le monde réel |
| **Fan-out** | plusieurs consommateurs qui lisent le même flux |
| **Idempotence** | appliquer une opération deux fois donne le même résultat qu'une fois |
| **Offset / sequence number** | position d'un événement dans sa partition |
| **Partition / shard** | sous-file ordonnée d'un flux, unité de parallélisme |
| **Poison pill** | événement qui fait systématiquement échouer le traitement |
| **Rétention** | durée pendant laquelle le journal conserve les événements |
| **Savepoint** | checkpoint déclenché manuellement, pour un déploiement ou une migration |
| **Skew / hot key** | déséquilibre : une clé concentre une grande partie du trafic |
| **Stateful** | traitement qui se souvient des événements précédents |
| **Watermark** | estimation de « tout ce qui précède T est arrivé » |
| **Window** | découpage d'un flux infini en morceaux finis pour agréger |

---

## 19. Correspondance avec le projet bluesky-rt

| Concept | Où on le pratique | Phase |
|---|---|---|
| Curseur, reprise, at-least-once | producer (`cursor.py`, `app.py`) | 1 ✅ |
| Batching et coût par tranche | producer (`batcher.py`) | 1 ✅ |
| Backoff, reconnexion | producer (`jetstream.py`) | 1 ✅ |
| Backpressure | file bornée du producer | 1 ✅ |
| Échec partiel à l'écriture | `KinesisSink` (`PutRecords`) | 1 ✅ |
| Partitionnement, shards, rétention | Kinesis | 1 |
| Données brutes, schéma, micro-batch | Firehose → S3 Parquet → Athena | 2 |
| Fenêtres tumbling, event time | Lambda aggregator | 3 |
| Idempotence des compteurs | DynamoDB (transactions ou contributions partielles) | 3 |
| DLQ, poison pills, `ReportBatchItemFailures` | Lambda + SQS | 3 |
| Fenêtres glissantes, état, clés chaudes | détection de tendances | 4 |
| Exploitation, CI, observabilité | Fargate, CloudWatch | 5 |
| Watermarks, retard, checkpoints | Managed Flink | 6 |
| Saturation, montée en charge | likes, rejeu accéléré, 2 shards | 7 |

### Pour aller plus loin

- *Designing Data-Intensive Applications*, Martin Kleppmann : chapitre 11, « Stream Processing ».
- *Streaming Systems*, Tyler Akidau, Slava Chernyak et Reuven Lax : la référence sur l'event time,
  les watermarks et les fenêtres.
- Les articles « Streaming 101 » et « Streaming 102 » de Tyler Akidau (O'Reilly) : une version
  courte du livre.
- La documentation d'Apache Flink, sections « Timely Stream Processing » et « Stateful Stream
  Processing ».
