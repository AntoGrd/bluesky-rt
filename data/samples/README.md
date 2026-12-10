# Échantillons Jetstream

Messages bruts, un JSON par ligne, enregistrés avec `scripts/record_sample.py`.
Ils servent de base aux tests (aucun appel réseau en test).

| Fichier | Protocole | Durée | Contenu |
|---|---|---|---|
| `posts.jsonl` | v2 (`subscribeEvents`), sans filtre `kinds` | 20 s, 2026-12-10 | 1 549 messages : 1 009 `create`, 48 `delete`, 489 `identity`, 3 `account` |
| `posts_v1.jsonl` | v1 (`/subscribe`) | 5 s, 2026-12-10 | 357 messages : 240 `create`, 5 `delete`, 112 `identity` |

Ce sont des posts publics de vrais comptes Bluesky. Avant de rendre le dépôt public,
décider s'ils restent versionnés (voir README racine, « Points ouverts »).
