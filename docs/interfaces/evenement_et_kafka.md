# Interface : événement normalisé et topic Kafka (contrats n°1 et n°2), version 0

Propriétaire : Selimane · Lecteurs : Abderrahmane (téléchargement GH Archive, Bronze), Selimane (producteur, simulateur, Spark Streaming)

---

## Contrat n°1 : l'événement normalisé

C'est **le** format central du projet. Il est produit par une seule fonction : `common/normalize.py::normalize(raw, source)`.
`ingestion/producer.py` (`source="live"`) et `ingestion/download_gharchive.py` (`source="archive"`) appellent tous les deux cette même fonction ; `ingestion/replay_simulator.py` relit les fichiers filtrés et bascule uniquement `source` à `"replay"`.

### Types conservés (tout autre type est ignoré)

| Type | Condition | Sens |
|---|---|---|
| `WatchEvent` | toutes | une étoile |
| `ForkEvent` | toutes | un fork |
| `CreateEvent` | `payload.ref_type == "repository"` | création d'un dépôt |
| `IssuesEvent` | `payload.action == "opened"` | issue ouverte |
| `PullRequestEvent` | `payload.action == "opened"` | pull request ouverte |
| `ReleaseEvent` | `payload.action == "published"` | version publiée |

### Format JSON (une ligne par événement, UTF-8)

```json
{
  "event_id":   "45678901234",
  "event_type": "WatchEvent",
  "created_at": "2025-08-05T21:04:12Z",
  "repo_id":    123456789,
  "repo_name":  "owner/repo",
  "actor_hash": "3f1a9c...(64 caractères hexadécimaux)",
  "is_bot":     false,
  "action":     "started",
  "ref_type":   null,
  "source":     "archive"
}
```

### Règles des champs et schéma Spark (`common/schema.py::EVENT_SCHEMA`)

| Champ | Type Python / Spark | Règle |
|---|---|---|
| `event_id` | `str` / `StringType` (non nul) | `str(raw["id"])` ; identifiant unique, sert au dédoublonnage |
| `event_type` | `str` / `StringType` (non nul) | un des six types ci-dessus |
| `created_at` | `str` / `StringType` (non nul) | recopiée telle quelle (`AAAA-MM-JJTHH:MM:SSZ`, UTC) |
| `repo_id` | `int \| None` / `LongType` (nullable) | `raw["repo"]["id"]` |
| `repo_name` | `str` / `StringType` (non nul) | `raw["repo"]["name"].lower()` |
| `actor_hash` | `str` / `StringType` (non nul) | `sha256(PSEUDO_SALT + login.lower())` en hexadécimal (64 car.) |
| `is_bot` | `bool` / `BooleanType` (non nul) | calculé **avant** le hachage : login finissant par `[bot]` ou dans `BOTS_CONNUS` |
| `action` | `str \| None` / `StringType` (nullable) | `payload.action` (note : `ForkEvent` porte `"forked"` après oct. 2025) |
| `ref_type` | `str \| None` / `StringType` (nullable) | `payload.ref_type` pour `CreateEvent`, sinon `null` |
| `source` | `str` / `StringType` (non nul) | `"live"` (API), `"archive"` (GH Archive), `"replay"` (simulateur) |

---

## Contrat n°2 : le topic Kafka

| Paramètre | Valeur |
|---|---|
| Nom | `github.events` |
| Partitions | 3 (une par cœur du Codespace ; ordre garanti par dépôt) |
| Réplication | 1 (un seul broker en mode KRaft) |
| Rétention | 24 heures (`retention.ms=86400000`) |
| Clé | `repo_name`, encodée en UTF-8 |
| Valeur | événement normalisé (contrat n°1), sérialisé en JSON UTF-8 |
| Écrivains | `ingestion/producer.py` (`source="live"`) et `ingestion/replay_simulator.py` (`source="replay"`) |
| Lecteur | `streaming/velocity_job.py` |
