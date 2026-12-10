# Interface : fichiers d'historique (contrat n°3), version 0

Propriétaire : Abderrahmane · Lecteurs : Selimane (simulateur de rejeu), Databricks (couche Bronze)

## Emplacement

| Où | Chemin |
|---|---|
| Codespace | `data/filtered/date=AAAA-MM-JJ/hour=HH.jsonl.gz` |
| Databricks | `/Volumes/workspace/raw/gharchive/date=AAAA-MM-JJ/hour=HH.jsonl.gz` |

- `HH` sur deux chiffres (`00` à `23`). Attention : sur GH Archive, l'heure n'a pas de zéro initial (`2025-08-05-0.json.gz`).
- Un fichier par heure de la période (du 2025-08-04 au 2025-08-23), soit 480 fichiers ; les 480 existent sur GH Archive.
- Dossier `data/` ignoré par Git.

## Contenu

- JSON Lines (un objet par ligne), UTF-8, compressé en gzip.
- Chaque ligne est un **événement normalisé** (contrat n°1), produit par `common/normalize.py`, avec `source = "archive"`.
- Lignes **triées par `created_at` croissant** (nécessaire au simulateur).
- Seuls 6 types sont conservés : WatchEvent, ForkEvent, CreateEvent (ref_type = repository), IssuesEvent (opened), PullRequestEvent (opened), ReleaseEvent (published).

Exemple de ligne :
```json
{"event_id": "45678901234", "event_type": "WatchEvent", "created_at": "2025-08-05T21:04:12Z", "repo_id": 123456789, "repo_name": "owner/repo", "actor_hash": "3f1a…(64 hex)", "is_bot": false, "action": "started", "ref_type": null, "source": "archive"}
```

## Garanties

- **Écriture atomique** : fichier temporaire puis renommage ; un fichier présent est toujours complet.
- **Idempotence** : une heure déjà présente n'est pas retéléchargée.
- **Confidentialité** : aucun identifiant de compte en clair (`actor_hash` = SHA-256 avec sel).

## Volumétrie (mesure du 2025-08-05)

- Brut : 2,0 Go compressés et 3,75 millions d'événements par jour.
- Filtré (estimation) : environ 12 % des événements, environ 1 Go pour toute la période.

## Métadonnées des dépôts (enrichissement, semaine 3)

- `/Volumes/workspace/raw/repos_meta/repos_meta_AAAAMMJJ.jsonl.gz`
- Champs : `repo_name`, `langage`, `topics` (liste), `est_organisation`, `supprime`, `enrichi_le`.
