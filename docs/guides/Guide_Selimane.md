# Guide de Selimane : rôle A, temps réel

**Projet fil rouge Big Data : Observatoire du marché des technologies (GitHub)**
Équipe : Selimane (A), Abderrahmane (B), Salah (C) · Version 4 semaines

## Ta mission en une phrase

Tu construis la **couche vitesse** : les événements arrivent dans Kafka (en direct depuis l'API GitHub ou rejoués depuis l'historique), Spark Structured Streaming calcule en continu la vitesse et l'accélération de chaque dépôt, écrit les alertes dans MongoDB, puis, en semaine 4, applique le modèle de Salah aux nouveaux dépôts.

Tu écris aussi le **code partagé de base** (`config/settings.py`, `common/normalize.py`, `common/schema.py`) que les deux autres utilisent. C'est la pièce qui rend tout le projet compatible : **livre-la à l'heure (S1-J5)**.

## Ce que tu livres et ce que tu reçois

| Tu livres | À qui | Quand |
|---|---|---|
| Dépôt GitHub, Codespace, `.gitignore`, `.env.example`, `requirements.txt` | tous | S1-J2 |
| Mesures de l'API Events (latence, débit, quotas) | Salah (cahier des charges) | S1-J4 |
| `config/settings.py`, `common/normalize.py`, `common/schema.py` et leurs tests | Abderrahmane, Salah | **S1-J5** |
| `docker-compose.yml` (Kafka, MongoDB) et topic `github.events` | tous | S2-J3 |
| `producer.py` et `replay_simulator.py` | — | S2-J5 (J3) |
| `velocity_job.py` : alertes dans MongoDB | Salah (page des alertes, démo) | S3-J3 (J4) |
| `scripts/healthcheck_stream.py` | Abderrahmane (DAG) | S3-J3 |
| `score_stream.py`, `dashboard/alertes_app.py`, `scripts/demo.sh` | tous | S4-J3 (J6) |

| Tu reçois | De | Quand |
|---|---|---|
| Une journée de fichiers filtrés (pour le simulateur) | Abderrahmane | S2-J2 |
| `common/features.py` | Salah | S2-J5 |
| `config/alertes.yaml` calibré | Salah | S3-J2 |
| `models/decollage_v1/` et deux dépôts d'exemple | Salah | S4-J1 |

---

## 0. Contrat commun de l'équipe

> **Cette section est identique dans les trois guides.** Elle fixe tout ce qui doit être pareil chez les trois membres pour que vos parties s'emboîtent. Si un point doit changer, on le change **ensemble** : une pull request qui modifie les trois guides et `docs/interfaces/`, relue par les deux autres.

### 0.1 Équipe, rôles et relectures

| Rôle | Personne | Où il travaille | Relit le code de |
|---|---|---|---|
| **A : Temps réel** | **Selimane** | Codespace | Salah |
| **B : Lakehouse et orchestration** | **Abderrahmane** | Codespace et Databricks | Selimane |
| **C : Analytics et restitution** | **Salah** | Databricks | Abderrahmane |

**Rédacteur du rapport de jalon** (il vérifie la Definition of Done, pose le tag Git et remplit le formulaire de la page Suivi) :

| J0 | J1 | J2 | J3 | J4 | J5 | J6 |
|---|---|---|---|---|---|---|
| Selimane | Salah | Abderrahmane | Selimane | Salah | Abderrahmane | Selimane |

### 0.2 Règles générales

- **Python 3.11** partout.
- **Toutes les dates en UTC**, au format ISO 8601 avec `Z` : `2026-11-03T21:04:12Z`.
- **Une heure est désignée par son début** : `2026-11-03T21:00:00Z` couvre 21:00:00 → 21:59:59.
- **Dans pandas**, les dates sont des `Timestamp` *naïfs* en UTC (sans fuseau). Spark est réglé avec `spark.sql.session.timeZone = UTC`.
- **Noms de champs et de colonnes** en `snake_case`, sans accents.
- **Noms de dépôts toujours en minuscules** (`owner/repo`) : c'est la clé de jointure partout.
- **Fichiers de données** en JSON Lines (un objet JSON par ligne), compressés en gzip, encodés en UTF-8.
- **Aucun secret dans Git** : pas de jeton, pas de sel. **Aucun identifiant de compte GitHub en clair** ne sort du producteur ni du script de téléchargement.
- **Aucune donnée dans Git** : le dossier `data/` est ignoré. Seuls des exemples anonymisés vont dans `tests/fixtures/`.

### 0.3 Variables d'environnement

Le fichier `.env` n'est jamais committé ; le fichier `.env.example` l'est, avec des valeurs factices.

```dotenv
# Personnel : chacun a le sien
GITHUB_TOKEN=ghp_xxxxxxxxxxxxxxxx

# Commun aux trois : partagé en privé (jamais dans Git, jamais dans le chat de groupe public)
PSEUDO_SALT=une-longue-chaine-aleatoire

# Codespace
KAFKA_BOOTSTRAP=localhost:9092
KAFKA_TOPIC=github.events
MONGO_URI=mongodb://localhost:27017
MONGO_DB=observatoire
WATERMARK=30 minutes

# Databricks (workspace d'équipe)
DATABRICKS_HOST=https://xxxx.cloud.databricks.com
DATABRICKS_TOKEN=dapixxxxxxxx
DATABRICKS_JOB_ID=000000
CATALOG=workspace
```

Tout le code Python du Codespace lit ces valeurs **uniquement** via `config/settings.py` (écrit par Selimane) : `from config.settings import KAFKA_TOPIC, ...`. Personne ne réécrit ces noms en dur.

### 0.4 Structure du dépôt et propriétaire de chaque fichier

Le fichier `.github/CODEOWNERS` reprend cette répartition, pour que GitHub demande automatiquement la relecture au bon propriétaire.

```text
observatoire-github/
├── README.md                     Tous (Selimane assemble)
├── .env.example                  Selimane
├── .gitignore                    Selimane
├── .devcontainer/                Selimane
├── docker-compose.yml            Selimane (Abderrahmane ajoute le service Airflow en S3)
├── requirements.txt              Selimane (chacun ajoute ses paquets par PR)
├── config/
│   ├── settings.py               Selimane   lecture du .env
│   ├── periode.yaml              Tous       période d'étude (figée en S1)
│   ├── alertes.yaml              Salah      seuils des alertes (lus par Selimane)
│   └── ml.yaml                   Salah      cible et paramètres du modèle
├── common/                       ← CODE PARTAGÉ : garantit la compatibilité
│   ├── normalize.py              Selimane   événement brut → événement normalisé
│   ├── schema.py                 Selimane   schéma Spark de l'événement normalisé
│   └── features.py               Salah      lignes horaires → variables du modèle
├── tests/
│   ├── fixtures/                 Selimane et Salah
│   ├── test_normalize.py         Selimane
│   └── test_features.py          Salah
├── ingestion/
│   ├── producer.py               Selimane
│   ├── replay_simulator.py       Selimane
│   ├── download_gharchive.py     Abderrahmane
│   ├── upload_volume.py          Abderrahmane
│   └── enrich_repos.py           Abderrahmane
├── streaming/
│   ├── velocity_job.py           Selimane
│   └── score_stream.py           Selimane
├── dashboard/
│   └── alertes_app.py            Selimane   page Streamlit des alertes MongoDB
├── scripts/                      Selimane (healthcheck, démo) et Abderrahmane (backfill)
├── databricks/                   notebooks au format .py (« # Databricks notebook source »)
│   ├── _config.py                Salah
│   ├── 00_setup.py               Salah
│   ├── 01_bronze.py              Abderrahmane
│   ├── 02_silver.py              Abderrahmane
│   ├── 03_gold.py                Abderrahmane
│   ├── 04_quality_checks.py      Abderrahmane
│   ├── 05_features.py            Salah
│   ├── 06_train_model.py         Salah
│   ├── 07_export_model.py        Salah
│   └── 99_faisabilite.py         Salah
├── dags/
│   ├── github_pipeline.py        Abderrahmane
│   └── github_backfill.py        Abderrahmane
├── models/decollage_v1/          Salah (model.txt, meta.json)
├── docs/
│   ├── cahier_des_charges/       Salah (J1)
│   ├── interfaces/               Tous (copie des contrats ci-dessous)
│   ├── guides/                   ces trois guides
│   └── rapports_jalons/          le rédacteur de chaque jalon
└── report/                       Salah assemble
```

### 0.5 Contrat n°1 : l'événement normalisé

C'est **le** format central. Il est produit par une seule fonction, `common/normalize.py::normalize(raw, source)`, écrite par Selimane. **Le producteur (Selimane) et le script de téléchargement (Abderrahmane) appellent tous les deux cette même fonction**, ce qui garantit que le flux en direct, les fichiers d'historique, le rejeu et la couche Bronze ont exactement le même format.

**Types conservés** (tout le reste est jeté) :

| Type | Condition | Sens |
|---|---|---|
| `WatchEvent` | toutes | une étoile |
| `ForkEvent` | toutes | un fork |
| `CreateEvent` | `payload.ref_type == "repository"` | création d'un dépôt |
| `IssuesEvent` | `payload.action == "opened"` | issue ouverte |
| `PullRequestEvent` | `payload.action == "opened"` | pull request ouverte |
| `ReleaseEvent` | `payload.action == "published"` | version publiée |

**Format** (un objet par ligne de fichier, ou un message Kafka) :

```json
{
  "event_id":   "45678901234",
  "event_type": "WatchEvent",
  "created_at": "2026-11-03T21:04:12Z",
  "repo_id":    123456789,
  "repo_name":  "owner/repo",
  "actor_hash": "3f1a9c…(64 caractères hexadécimaux)",
  "is_bot":     false,
  "action":     "started",
  "ref_type":   null,
  "source":     "archive"
}
```

| Champ | Type | Règle |
|---|---|---|
| `event_id` | chaîne | `str(raw["id"])` ; identifiant unique, sert au dédoublonnage |
| `event_type` | chaîne | un des six types ci-dessus |
| `created_at` | chaîne | recopiée telle quelle (`AAAA-MM-JJTHH:MM:SSZ`) |
| `repo_id` | entier ou null | `raw["repo"]["id"]` |
| `repo_name` | chaîne | `raw["repo"]["name"].lower()` |
| `actor_hash` | chaîne (64) | `sha256(PSEUDO_SALT + login.lower())` en hexadécimal |
| `is_bot` | booléen | calculé **avant** le hachage : login finissant par `[bot]` ou figurant dans la liste `BOTS_CONNUS` |
| `action` | chaîne ou null | `payload.action` |
| `ref_type` | chaîne ou null | `payload.ref_type` pour `CreateEvent`, sinon null |
| `source` | chaîne | `"live"` (API), `"archive"` (fichiers GH Archive), `"replay"` (simulateur) |

Le schéma Spark équivalent est dans `common/schema.py` (`EVENT_SCHEMA`). Il est utilisé à la fois par Spark Streaming dans le Codespace et par Auto Loader dans Databricks.

### 0.6 Contrat n°2 : le topic Kafka

| Paramètre | Valeur |
|---|---|
| Nom | `github.events` |
| Partitions | 3 (une par cœur du Codespace ; à justifier dans le rapport) |
| Réplication | 1 (un seul broker) |
| Rétention | 24 heures (`retention.ms=86400000`) |
| Clé | `repo_name`, en UTF-8 |
| Valeur | événement normalisé (contrat n°1), en JSON UTF-8 |
| Écrivains | `producer.py` (`source="live"`) et `replay_simulator.py` (`source="replay"`) uniquement |
| Lecteur | `velocity_job.py` |

### 0.7 Contrat n°3 : les fichiers d'historique

- **Dans le Codespace** : `data/filtered/date=AAAA-MM-JJ/hour=HH.jsonl.gz`, avec `HH` sur deux chiffres (`00` à `23`).
- **Dans Databricks** : `/Volumes/workspace/raw/gharchive/date=AAAA-MM-JJ/hour=HH.jsonl.gz`, même nom de fichier.
- **Contenu** : des événements normalisés avec `source = "archive"`, **triés par `created_at`** croissant.
- **Écriture atomique** : fichier temporaire, puis renommage. Un fichier présent est donc toujours complet.
- **Métadonnées des dépôts** (enrichissement) : `/Volumes/workspace/raw/repos_meta/repos_meta_AAAAMMJJ.jsonl.gz`.

### 0.8 Contrat n°4 : la période d'étude

Elle est fixée une fois pour toutes en S1, dans `config/periode.yaml`, lu par le Codespace **et** par Databricks (via `databricks/_config.py`) :

```yaml
debut: "2026-11-01T00:00:00Z"        # première heure téléchargée
fin:   "2026-11-20T23:00:00Z"        # dernière heure téléchargée (20 jours)
fenetre_obs_h: 48                     # observation du dépôt après sa création
horizon_jours: 14                     # cible : étoiles à 14 jours
# Dépôts « suivis » : créés entre debut et fin_creation,
# pour avoir 48 h + 14 jours de données après leur création.
fin_creation: "2026-11-05T23:00:00Z"
```

> Les dates ci-dessus sont un exemple. Choisissez ensemble une période récente et complète, et vérifiez en S1 que `fin_creation + 14 jours ≤ fin`.

### 0.9 Contrat n°5 : définitions officielles des indicateurs

Ces formules sont appliquées **à l'identique** dans la couche Gold (Abderrahmane), dans `common/features.py` (Salah) et, pour la version temps réel, dans `velocity_job.py` (Selimane). **Les robots sont toujours exclus** (`is_bot = false`).

| Indicateur | Définition (version horaire : Gold et modèle) |
|---|---|
| `vitesse(h)` | nombre d'étoiles reçues pendant l'heure `h` |
| `vitesse_lissee(h)` | `(vitesse(h) + vitesse(h−1) + vitesse(h−2)) / 3`, **une heure sans événement compte pour 0** |
| `acceleration(h)` | `vitesse_lissee(h) − vitesse_lissee(h−1)` |
| `etoiles_cumul(h)` | somme des étoiles depuis le début de la période jusqu'à `h` incluse |
| compte « faible » | compte (`actor_hash`) qui a au plus 2 événements sur toute la période |

**Version temps réel** (alertes, `velocity_job.py`) :
- `vitesse_glissante(t)` : étoiles dans la fenêtre `[t − 1 h, t[`, recalculée toutes les 15 minutes ;
- `acceleration_glissante(t) = vitesse_glissante(t) − vitesse_glissante(t − 1 h)`.

Elle diffère de la version horaire (pas de lissage) : c'est voulu, et cela doit être expliqué dans le rapport.

### 0.10 Contrat n°6 : les tables Delta (catalogue `workspace`)

| Table | Propriétaire | Colonnes | Partition |
|---|---|---|---|
| `bronze.events` | Abderrahmane | les 10 champs du contrat n°1 + `ingest_file` (chaîne), `ingest_ts` (timestamp), `event_date` (date) | `event_date` |
| `silver.events` | Abderrahmane | `event_id` (unique), `event_type`, `created_at` (timestamp), `event_date`, `event_hour` (timestamp, début d'heure), `repo_id`, `repo_name`, `actor_hash`, `is_bot`, `action`, `ref_type`, `source` | `event_date` |
| `silver.comptes` | Abderrahmane | `actor_hash`, `nb_evenements`, `premier_vu`, `dernier_vu`, `compte_faible` (booléen) | — |
| `gold.fait_activite_horaire` | Abderrahmane | `repo_name`, `heure`, `etoiles`, `forks`, `issues`, `pr`, `releases`, `etoiles_comptes_faibles`, `vitesse`, `vitesse_lissee`, `acceleration`, `etoiles_cumul`, `event_date` | `event_date` |
| `gold.dim_depot` | Abderrahmane | `repo_name` (clé), `repo_id`, `proprietaire`, `date_creation` (null si créé avant la période), `suivi` (booléen), `langage`, `topics` (tableau), `est_organisation`, `supprime`, `enrichi_le` | — |
| `gold.dim_temps` | Abderrahmane | `heure`, `date`, `heure_du_jour`, `jour_semaine`, `semaine_iso` | — |
| `gold.dim_langage` | Abderrahmane | `langage`, `nb_depots`, `etoiles_periode` | — |
| `gold.qualite_log` | Abderrahmane | `run_ts`, `controle`, `statut`, `valeur`, `detail` | — |
| `ml.features` | Salah | `repo_name`, `date_creation`, les variables `f_*` de `FEATURES`, `y_etoiles_14j`, `y_top` | — |
| `ml.predictions` | Salah | `repo_name`, `score`, `y_top`, `jeu` (`train` ou `test`), `modele_version`, `predit_le` | — |

**Volumes** (créés par Salah dans `00_setup.py`) : `raw.gharchive`, `raw.repos_meta`, `raw.checkpoints`, `ml.modeles`.

**Règle :** une ligne de `fait_activite_horaire` n'existe que pour une heure où le dépôt a eu au moins un événement. Les heures vides valent 0 : les formules du contrat n°5 en tiennent compte.

### 0.11 Contrat n°7 : les collections MongoDB (base `observatoire`)

Toutes les écritures sont des **upserts sur `_id`**, ce qui rend chaque écriture idempotente.

| Collection | `_id` | Champs | Écrivain | Lecteurs |
|---|---|---|---|---|
| `activite_horaire` | `"<repo_name>\|<heure ISO>"` | `repo_name`, `heure` (date), `etoiles`, `forks`, `issues`, `pr`, `releases`, `maj_le` | velocity_job | score_stream |
| `vitesse_glissante` | `"<repo_name>\|<fenetre_fin ISO>"` | `repo_name`, `fenetre_fin`, `vitesse`, `acceleration`, `forks`, `autres`, `cond_decollage` | velocity_job | velocity_job, alertes_app |
| `depots` | `"<repo_name>"` | `repo_name`, `date_creation`, `vu_le` | velocity_job | score_stream |
| `alertes` | `"<repo_name>\|<type>\|<fenetre_fin ISO>"` | `repo_name`, `type` (`decollage` ou `suspect`), `fenetre_fin`, `vitesse`, `acceleration`, `forks`, `score_modele` (null jusqu'en S4), `regle_version`, `cree_le` | velocity_job, score_stream | alertes_app |
| `scores` | `"<repo_name>"` | `repo_name`, `score`, `modele_version`, `temps_logique`, `variables` | score_stream | alertes_app |

Les colonnes `etoiles`, `forks`, `issues`, `pr`, `releases` de `activite_horaire` ont **exactement les mêmes noms** que dans `gold.fait_activite_horaire`. C'est ce qui permet à `common/features.py` de fonctionner sur les deux.

### 0.12 Contrat n°8 : les seuils d'alerte (`config/alertes.yaml`)

Le fichier est créé par Selimane avec des valeurs provisoires, puis calibré par Salah en S3 à partir de la couche Gold.

```yaml
version: 1
decollage:
  vitesse_min: 20              # étoiles dans la dernière heure glissante
  acceleration_min: 0          # l'accélération doit être strictement supérieure
  fenetres_consecutives: 2     # la condition doit tenir sur 2 fenêtres de suite (30 min)
suspect:
  acceleration_min: 50         # pic brutal
  ratio_forks_max: 0.02        # presque aucun fork par rapport aux étoiles
  sans_autre_activite: true    # aucune issue ni pull request dans la fenêtre
```

### 0.13 Contrat n°9 : les variables du modèle (`common/features.py`)

Écrit par Salah. Il est utilisé pour l'entraînement (Databricks, sur `gold.fait_activite_horaire`) **et** pour le score en direct (Codespace, sur `activite_horaire` de MongoDB) : c'est la garantie que le modèle voit les mêmes variables à l'entraînement et en production.

```python
FENETRE_OBS_H = 48
COLONNES = ["heure", "etoiles", "forks", "issues", "pr", "releases"]
FEATURES = [
    "f_etoiles_48h", "f_vitesse_max", "f_vitesse_moy", "f_accel_max",
    "f_heures_accel_pos", "f_part_etoiles_24h", "f_premiere_etoile_h",
    "f_forks_48h", "f_ratio_forks_etoiles", "f_issues_48h", "f_pr_48h",
    "f_release_48h", "f_heures_actives", "f_heure_creation", "f_jour_creation",
]

def compute_features(hourly: "pd.DataFrame", date_creation: "pd.Timestamp") -> dict:
    """hourly : une ligne par heure active, colonnes COLONNES (heures naïves UTC).
    Retourne {nom: valeur} pour chaque nom de FEATURES, calculé sur
    [date_creation arrondie à l'heure, + 48 h[ ; heures absentes = 0."""
```

**Exclu volontairement des variables :** tout ce qui n'existe pas en temps réel (langage, comptes faibles, enrichissement). Ces informations servent au tableau de bord et à l'analyse des fausses étoiles, pas au modèle.

### 0.14 Contrat n°10 : le modèle exporté

Écrit par Salah dans `models/decollage_v1/`, lu par Selimane.

- `model.txt` : modèle LightGBM enregistré avec `booster.save_model(...)`.
- `meta.json` :

```json
{
  "version": "decollage_v1",
  "features": ["f_etoiles_48h", "..."],
  "seuil_decision": 0.5,
  "seuil_top_etoiles_14j": 50,
  "entraine_le": "2026-12-28T10:00:00Z",
  "metriques_test": {"auc": 0.0, "f1": 0.0, "precision": 0.0, "rappel": 0.0}
}
```

Le score se calcule par `lightgbm.Booster(model_file="model.txt").predict(X[meta["features"]])`, qui renvoie une probabilité.

### 0.15 Contrat n°11 : le job Databricks

- **Nom** : `observatoire_batch`. Calcul serverless.
- **Tâches** : `01_bronze` → `02_silver` → `03_gold` → `04_quality_checks`.
- **Paramètre de job** : `date` (chaîne `AAAA-MM-JJ`, vide = tout recalculer).
- **Déclenchement** : par Airflow via l'API REST (`POST /api/2.1/jobs/run-now`), avec l'identifiant du job dans `DATABRICKS_JOB_ID`.
- **Échec** : si `04_quality_checks` lève une exception, le job échoue, et la tâche Airflow aussi.

### 0.16 Calendrier des remises entre membres

C'est la liste des « rendez-vous » où l'un a besoin du travail de l'autre. **Un retard ici bloque quelqu'un : prévenez dès que vous voyez qu'une date glisse.** (S1-J3 = semaine 1, jour 3.)

| Quand | De → À | Ce qui est remis |
|---|---|---|
| S1-J3 | Salah → tous | Workspace Databricks prêt (schémas, volumes), accès des deux autres ou solution de repli |
| S1-J5 | Selimane → tous | `config/settings.py`, `common/normalize.py`, `common/schema.py` et leurs tests, fusionnés dans `main` |
| S1-J5 | Tous | `config/periode.yaml` figé |
| S2-J2 | Abderrahmane → Selimane | Une journée de fichiers filtrés, pour tester le simulateur |
| S2-J4 | Abderrahmane → Salah | `silver.events` et `silver.comptes` sur toute la période |
| S2-J5 | Salah → Selimane | `common/features.py` et ses tests, fusionnés |
| S3-J1 | Abderrahmane → Salah | `gold.fait_activite_horaire` et `gold.dim_depot` |
| S3-J2 | Salah → Selimane | `config/alertes.yaml` calibré |
| S3-J3 | Selimane → Abderrahmane | `scripts/healthcheck_stream.py` |
| S3-J4 | Abderrahmane → tous | Job `observatoire_batch` créé, identifiant communiqué (ou Salah le crée si Abderrahmane n'a pas accès au workspace) |
| S4-J1 | Salah → Selimane | `models/decollage_v1/` et deux dépôts d'exemple pour la démo (un « décollage », un « suspect ») |
| S4-J3 | Tous → Salah | Sections du rapport rédigées |

### 0.17 Méthode de travail avec Git

- **`main` est protégée** : on n'y pousse jamais directement. Chaque tâche passe par une branche `prenom/sujet` (par exemple `selimane/producer`) et une pull request.
- **Une PR = une tâche du tableau GitHub Projects**. Dans la description, mettez `Closes #12` pour lier l'issue.
- **Relecture obligatoire** par le relecteur désigné (tableau 0.1). En plus, toute PR qui touche à `common/` ou `config/` est relue par **les deux autres**.
- **Fusion par « merge commit »** (pas de squash), pour garder l'historique de chacun : il compte dans la note individuelle.
- **Messages de commit** : `type(zone): description`. Par exemple `feat(streaming): calcul de l'accélération`, `fix(silver): dédoublonnage par event_id`, `docs(guide): ...`.
- **Chacun committe depuis son propre compte**. En binôme, ajoutez `Co-authored-by: Prénom <email>` à la fin du message.
- **Notebooks Databricks** : on les modifie dans le dossier Git du workspace, puis commit et push depuis Databricks. Faites toujours un *pull* avant de commencer, et ne modifiez pas le notebook d'un autre.
- **Avant chaque PR** : `pytest` passe en local.

### 0.18 Rituels

- **Chaque jour**, un message de 3 lignes dans le groupe : *fait hier / fait aujourd'hui / bloqué par*.
- **Lundi (30 min)** : planification de la semaine dans GitHub Projects.
- **Mercredi et vendredi (30 min)** : démonstration de ce qui marche, puis le rédacteur envoie le rapport de jalon et pose le tag :

```bash
git checkout main && git pull
git tag -a J2 -m "Jalon J2 : Bronze et Silver"
git push origin J2
```

---

## Semaine 1 : lancement, mesures de l'API et code partagé (J0 + J1)

### Tâche 1.1 : Créer le dépôt et le Codespace (jours 1 et 2, pour J0)

1. Crée le dépôt `observatoire-github` sur ton compte GitHub, ou sur une organisation d'équipe. Ajoute Abderrahmane et Salah comme collaborateurs (*Settings → Collaborators*), puis l'enseignant.
2. Protège `main` : *Settings → Branches → Add rule* → cocher « Require a pull request before merging » avec 1 approbation.
3. Crée l'arborescence du contrat 0.4. Mets un fichier `.gitkeep` dans chaque dossier vide.
4. `.gitignore` :

```gitignore
.env
data/
checkpoints/
__pycache__/
*.pyc
.ipynb_checkpoints/
spark-warehouse/
metastore_db/
derby.log
.venv/
```

5. `.env.example` : copie exacte du bloc du contrat 0.3, avec des valeurs factices.
6. `.devcontainer/devcontainer.json` : Python 3.11, Java 17 (pour Spark) et Docker dans le Codespace.

```json
{
  "name": "observatoire-github",
  "image": "mcr.microsoft.com/devcontainers/python:3.11",
  "features": {
    "ghcr.io/devcontainers/features/java:1": { "version": "17" },
    "ghcr.io/devcontainers/features/docker-in-docker:2": {}
  },
  "hostRequirements": { "cpus": 4, "memory": "16gb" },
  "postCreateCommand": "pip install -r requirements.txt",
  "forwardPorts": [8080, 8501]
}
```

7. `requirements.txt` (version initiale ; chacun ajoutera ses paquets par PR) :

```text
requests==2.32.*
python-dotenv==1.0.*
pyyaml==6.0.*
confluent-kafka==2.6.*
pymongo==4.10.*
pyspark==3.5.3
pandas==2.2.*
lightgbm==4.5.*
streamlit==1.40.*
pytest==8.*
databricks-sdk==0.*
```

8. `.github/CODEOWNERS`, d'après le tableau 0.4. Exemple :

```text
/common/normalize.py   @selimane-github
/common/schema.py      @selimane-github
/common/features.py    @salah-github
/ingestion/download_gharchive.py  @abderrahmane-github
/databricks/0[1-4]_*   @abderrahmane-github
/config/               @selimane-github @abderrahmane-github @salah-github
```

9. Ouvre le Codespace et vérifie : `python --version` (3.11), `java -version` (17), `docker ps`.
10. **Rapport J0** (tu es rédacteur) : vérifie avec les autres que le mail est parti et que la fiche du sujet est dans `docs/`, puis pose le tag `J0`.

### Tâche 1.2 : Mesurer l'API Events (jours 2 à 4, pour J1)

Crée ton jeton : GitHub → *Settings → Developer settings → Personal access tokens → Fine-grained*. Pour les événements publics, aucune permission particulière n'est nécessaire. Mets-le dans ton `.env`.

Écris `scripts/mesure_api_events.py`, qui interroge l'API pendant 30 minutes et enregistre tout :

```python
"""Mesure la latence, le débit et la consommation de quota de l'API GitHub Events."""
import csv, time, statistics, requests
from datetime import datetime, timezone
from config.settings import GITHUB_TOKEN

URL = "https://api.github.com/events"
HEADERS = {"Accept": "application/vnd.github+json",
           "Authorization": f"Bearer {GITHUB_TOKEN}",
           "X-GitHub-Api-Version": "2022-11-28"}

def main(duree_s=1800):
    etag, vus, lignes, n_304, n_req = None, set(), [], 0, 0
    fin = time.time() + duree_s
    while time.time() < fin:
        h = dict(HEADERS)
        if etag:
            h["If-None-Match"] = etag
        r = requests.get(URL, headers=h, params={"per_page": 100}, timeout=30)
        n_req += 1
        recu = datetime.now(timezone.utc)
        if r.status_code == 304:
            n_304 += 1
        elif r.ok:
            etag = r.headers.get("ETag")
            for e in r.json():
                if e["id"] in vus:
                    continue
                vus.add(e["id"])
                cree = datetime.fromisoformat(e["created_at"].replace("Z", "+00:00"))
                lignes.append([e["id"], e["type"], e["created_at"], recu.isoformat(),
                               (recu - cree).total_seconds()])
        print(f"{recu:%H:%M:%S} statut={r.status_code} "
              f"restant={r.headers.get('X-RateLimit-Remaining')} nouveaux={len(vus)}")
        time.sleep(int(r.headers.get("X-Poll-Interval", 60)))

    with open("docs/mesure_api_events.csv", "w", newline="") as f:
        csv.writer(f).writerows([["id", "type", "created_at", "recu_le", "latence_s"], *lignes])
    lat = sorted(l[4] for l in lignes)
    print("événements :", len(lignes), "| par minute :", round(len(lignes) / (duree_s / 60), 1))
    print("latence médiane (s) :", statistics.median(lat),
          "| p95 (s) :", lat[int(0.95 * len(lat))])
    print("requêtes :", n_req, "| réponses 304 :", n_304)

if __name__ == "__main__":
    main()
```

À faire :
- Lance-le **deux fois** à des heures différentes (par exemple le matin et le soir), car GitHub indique que la latence varie selon l'heure.
- Teste aussi `page=2` et `page=3` une fois, pour savoir combien d'événements tu récupères au maximum par cycle.
- Reporte les résultats dans `docs/faisabilite_api.md`, puis transmets à Salah : **latence médiane et p95, événements par minute, requêtes par heure, nombre de réponses 304**. Ces chiffres remplissent le tableau du cahier des charges.
- **Le p95 de la latence fixera le watermark** en mode direct (tâche 3.1).

### Tâche 1.3 : Écrire le code partagé (jours 3 à 5) — remise S1-J5

C'est ta tâche la plus importante de la semaine : Abderrahmane en a besoin dès le début de la semaine 2.

**`config/settings.py`**

```python
import os
from pathlib import Path
import yaml
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parents[1]
load_dotenv(RACINE / ".env")

GITHUB_TOKEN    = os.getenv("GITHUB_TOKEN", "")
PSEUDO_SALT     = os.environ["PSEUDO_SALT"]          # obligatoire : échoue s'il manque
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "github.events")
MONGO_URI       = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB        = os.getenv("MONGO_DB", "observatoire")
WATERMARK       = os.getenv("WATERMARK", "30 minutes")
DATABRICKS_HOST   = os.getenv("DATABRICKS_HOST", "")
DATABRICKS_TOKEN  = os.getenv("DATABRICKS_TOKEN", "")
DATABRICKS_JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")
CATALOG         = os.getenv("CATALOG", "workspace")

DATA_FILTERED = RACINE / "data" / "filtered"
MODELES       = RACINE / "models"

def charger_yaml(nom):
    with open(RACINE / "config" / nom, encoding="utf-8") as f:
        return yaml.safe_load(f)
```

**`common/normalize.py`** : il applique **exactement** le contrat n°1.

```python
"""Transforme un événement brut GitHub (API ou GH Archive) en événement normalisé (contrat n°1)."""
import hashlib
from config.settings import PSEUDO_SALT

# None = toutes les actions acceptées ; sinon, ensemble des actions acceptées
TYPES_CONSERVES = {
    "WatchEvent": None,
    "ForkEvent": None,
    "CreateEvent": None,            # filtré sur ref_type plus bas
    "IssuesEvent": {"opened"},
    "PullRequestEvent": {"opened"},
    "ReleaseEvent": {"published"},
}
BOTS_CONNUS = {"dependabot", "dependabot-preview", "renovate", "github-actions",
               "greenkeeper", "snyk-bot", "codecov", "imgbot", "allcontributors"}

def est_bot(login: str) -> bool:
    l = login.lower()
    return l.endswith("[bot]") or l in BOTS_CONNUS

def pseudonymiser(login: str) -> str:
    return hashlib.sha256((PSEUDO_SALT + login.lower()).encode("utf-8")).hexdigest()

def normalize(raw: dict, source: str):
    """Retourne un dict conforme au contrat n°1, ou None si l'événement est à jeter."""
    t = raw.get("type")
    if t not in TYPES_CONSERVES:
        return None
    payload = raw.get("payload") or {}
    action, ref_type = payload.get("action"), payload.get("ref_type")
    if t == "CreateEvent" and ref_type != "repository":
        return None
    actions = TYPES_CONSERVES[t]
    if actions is not None and action not in actions:
        return None
    login = (raw.get("actor") or {}).get("login") or ""
    repo = raw.get("repo") or {}
    nom = (repo.get("name") or "").lower()
    if not login or "/" not in nom or not raw.get("created_at"):
        return None
    return {
        "event_id": str(raw["id"]),
        "event_type": t,
        "created_at": raw["created_at"],
        "repo_id": repo.get("id"),
        "repo_name": nom,
        "actor_hash": pseudonymiser(login),
        "is_bot": est_bot(login),
        "action": action,
        "ref_type": ref_type if t == "CreateEvent" else None,
        "source": source,
    }
```

**`common/schema.py`** : le même contrat, pour Spark (il est utilisé aussi par Abderrahmane dans Databricks).

```python
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

EVENT_SCHEMA = StructType([
    StructField("event_id",   StringType(),  False),
    StructField("event_type", StringType(),  False),
    StructField("created_at", StringType(),  False),
    StructField("repo_id",    LongType(),    True),
    StructField("repo_name",  StringType(),  False),
    StructField("actor_hash", StringType(),  False),
    StructField("is_bot",     BooleanType(), False),
    StructField("action",     StringType(),  True),
    StructField("ref_type",   StringType(),  True),
    StructField("source",     StringType(),  False),
])
CHAMPS = [f.name for f in EVENT_SCHEMA.fields]
```

**`tests/test_normalize.py`** : prends 6 vrais événements dans ta mesure de l'API (un par type), **remplace les logins par des faux**, et mets-les dans `tests/fixtures/events_bruts.json`. Ajoute aussi un `PushEvent`, un `CreateEvent` de branche et un compte robot. Les tests à écrire :

- un `PushEvent` donne `None` ; un `CreateEvent` avec `ref_type = "branch"` donne `None` ;
- une issue `closed` donne `None` ; une issue `opened` est conservée ;
- `repo_name` est en minuscules ;
- `actor_hash` fait 64 caractères hexadécimaux et ne contient pas le login ;
- le même login donne le même hachage, deux logins différents donnent deux hachages différents ;
- `dependabot[bot]` donne `is_bot = True` ;
- les clés du résultat sont exactement `CHAMPS` de `common/schema.py`, dans cet ordre.

Pour les tests, définis un sel factice dans `tests/conftest.py` (`os.environ.setdefault("PSEUDO_SALT", "sel-de-test")`) avant l'import de `config.settings`.

Ouvre la PR et demande la relecture **d'Abderrahmane et de Salah** (règle 0.17 pour `common/`). Fusionne au plus tard S1-J5.

### Tâche 1.4 : Documents d'interface v0 (jour 5, avec l'équipe)

- Copie les contrats n°1 et n°2 dans `docs/interfaces/evenement_et_kafka.md`.
- Copie le contrat n°7 dans `docs/interfaces/mongodb.md`.
- Crée `config/alertes.yaml` avec les valeurs provisoires du contrat n°8.
- Valide `config/periode.yaml` avec les autres.

### Fin de semaine 1 : vérifications

- [ ] Le dépôt, le Codespace et la protection de `main` fonctionnent ; l'enseignant est invité.
- [ ] Les mesures de l'API sont dans `docs/faisabilite_api.md` et transmises à Salah.
- [ ] `pytest` passe ; le code partagé est fusionné dans `main`.

---

## Semaine 2 : Kafka, producteur et simulateur (J3)

### Tâche 2.1 : `docker-compose.yml` avec Kafka et MongoDB (jours 1 et 2)

Kafka en mode KRaft (sans ZooKeeper), avec l'image officielle Apache :

```yaml
services:
  kafka:
    image: apache/kafka:3.9.0
    container_name: kafka
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 10s
      retries: 10

  mongo:
    image: mongo:7
    container_name: mongo
    ports: ["27017:27017"]
    volumes: ["mongo_data:/data/db"]

volumes:
  mongo_data:
```

Le producteur, le simulateur et Spark tournent **directement dans le Codespace** (pas dans des conteneurs) : ils joignent Kafka sur `localhost:9092`. Abderrahmane ajoutera le service Airflow en S3.

`scripts/creer_topic.sh` :

```bash
#!/usr/bin/env bash
set -e
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic github.events \
  --partitions 3 --replication-factor 1 --config retention.ms=86400000
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic github.events
```

### Tâche 2.2 : `ingestion/producer.py` (jours 2 à 4)

Ce qu'il doit faire :
1. interroger `GET /events?per_page=100`, pages 1 à 3, avec l'ETag de la page 1 (si la réponse est 304, rien n'a changé : on attend) ;
2. respecter `X-Poll-Interval` entre deux cycles ;
3. ignorer les événements déjà vus (on garde en mémoire les 20 000 derniers identifiants) ;
4. normaliser chaque événement avec `normalize(raw, "live")` ;
5. publier dans Kafka avec la clé `repo_name` ;
6. en cas de quota épuisé (403 ou 429 avec `X-RateLimit-Remaining: 0`), attendre jusqu'à `X-RateLimit-Reset` ;
7. en cas d'erreur réseau, réessayer avec une attente croissante (2, 4, 8… jusqu'à 300 s) ;
8. afficher toutes les minutes : événements reçus, publiés, jetés, quota restant.

```python
import json, time, logging
from collections import OrderedDict
import requests
from confluent_kafka import Producer
from config.settings import GITHUB_TOKEN, KAFKA_BOOTSTRAP, KAFKA_TOPIC
from common.normalize import normalize

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
URL = "https://api.github.com/events"
HEADERS = {"Accept": "application/vnd.github+json",
           "Authorization": f"Bearer {GITHUB_TOKEN}",
           "X-GitHub-Api-Version": "2022-11-28"}

class MemoireIds:
    """Mémoire bornée des identifiants déjà publiés."""
    def __init__(self, taille=20000):
        self.taille, self.ids = taille, OrderedDict()
    def deja_vu(self, i):
        if i in self.ids:
            return True
        self.ids[i] = None
        if len(self.ids) > self.taille:
            self.ids.popitem(last=False)
        return False

def attendre_quota(r):
    reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
    pause = max(reset - time.time(), 5)
    logging.warning("Quota épuisé, pause de %.0f s", pause)
    time.sleep(pause)

def main():
    prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 50,
                     "enable.idempotence": True})
    memoire, etag, attente_err = MemoireIds(), None, 2
    stats = {"recus": 0, "publies": 0, "jetes": 0}
    while True:
        try:
            h = dict(HEADERS)
            if etag:
                h["If-None-Match"] = etag
            r = requests.get(URL, headers=h, params={"per_page": 100, "page": 1}, timeout=30)
            if r.status_code in (403, 429) and r.headers.get("X-RateLimit-Remaining") == "0":
                attendre_quota(r)
                continue
            pages = []
            if r.status_code == 200:
                etag = r.headers.get("ETag")
                pages.append(r.json())
                for p in (2, 3):
                    rp = requests.get(URL, headers=HEADERS,
                                      params={"per_page": 100, "page": p}, timeout=30)
                    if rp.status_code == 200:
                        pages.append(rp.json())
            elif r.status_code != 304:
                r.raise_for_status()
            for evts in pages:
                for raw in evts:
                    stats["recus"] += 1
                    if memoire.deja_vu(str(raw["id"])):
                        continue
                    ev = normalize(raw, "live")
                    if ev is None:
                        stats["jetes"] += 1
                        continue
                    prod.produce(KAFKA_TOPIC, key=ev["repo_name"].encode("utf-8"),
                                 value=json.dumps(ev).encode("utf-8"))
                    stats["publies"] += 1
            prod.flush(10)
            logging.info("%s | quota restant %s", stats, r.headers.get("X-RateLimit-Remaining"))
            attente_err = 2
            time.sleep(int(r.headers.get("X-Poll-Interval", 60)))
        except requests.RequestException as e:
            logging.error("Erreur réseau : %s, nouvel essai dans %s s", e, attente_err)
            time.sleep(attente_err)
            attente_err = min(attente_err * 2, 300)

if __name__ == "__main__":
    main()
```

Le producteur est idempotent du côté Kafka (`enable.idempotence`) et du côté des événements (mémoire des identifiants). Il pourra quand même republier un événement après un redémarrage, puisque la mémoire est perdue. Ce n'est pas grave : les écritures MongoDB sont des upserts. Note-le dans le rapport.

### Tâche 2.3 : `ingestion/replay_simulator.py` (jours 3 et 4)

Tu reçois d'Abderrahmane une journée de fichiers filtrés (S2-J2). En attendant, fabrique-toi un faux fichier de test à partir de tes mesures de l'API, passées dans `normalize`.

Paramètres : `--debut 2026-11-03T00 --fin 2026-11-03T23 --vitesse 100 [--boucle]`.

```python
import argparse, gzip, json, time
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer
from config.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC, DATA_FILTERED

def heures(debut, fin):
    h = debut
    while h <= fin:
        yield h
        h += timedelta(hours=1)

def chemin(h):
    return DATA_FILTERED / f"date={h:%Y-%m-%d}" / f"hour={h:%H}.jsonl.gz"

def lire_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--debut", required=True)   # ex. 2026-11-03T00
    p.add_argument("--fin", required=True)
    p.add_argument("--vitesse", type=float, default=1.0)
    p.add_argument("--boucle", action="store_true")
    a = p.parse_args()
    debut = datetime.strptime(a.debut, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    fin = datetime.strptime(a.fin, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 20})
    while True:
        t0_reel, t0_evt, n = time.monotonic(), None, 0
        for h in heures(debut, fin):
            f = chemin(h)
            if not f.exists():
                print("absent :", f)
                continue
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for ligne in fh:
                    ev = json.loads(ligne)
                    ts = lire_ts(ev["created_at"])
                    t0_evt = t0_evt or ts
                    # attendre que le temps « rejoué » rattrape l'événement
                    retard = (ts - t0_evt).total_seconds() / a.vitesse - (time.monotonic() - t0_reel)
                    if retard > 0:
                        time.sleep(retard)
                    ev["source"] = "replay"
                    prod.produce(KAFKA_TOPIC, key=ev["repo_name"].encode(),
                                 value=json.dumps(ev).encode())
                    n += 1
                    if n % 10000 == 0:
                        prod.poll(0)
                        print(f"{n} événements rejoués, temps logique {ts:%Y-%m-%d %H:%M}")
        prod.flush()
        if not a.boucle:
            break

if __name__ == "__main__":
    main()
```

Le simulateur **ne modifie que `source`** : tout le reste est déjà au format du contrat, puisque les fichiers ont été produits par `normalize`.

### Tâche 2.4 : Vérifier que les deux sources sont identiques (jour 5)

`scripts/verifier_topic.py` : un consommateur qui lit 1 000 messages et vérifie pour chacun que les clés sont exactement `CHAMPS`, que les types sont corrects, que `created_at` se lit comme une date, que `actor_hash` fait 64 caractères, et que la clé Kafka est égale à `repo_name`. Lance-le une fois sur le flux en direct et une fois sur le rejeu : **les deux doivent passer sans erreur**.

Rapport J3 (tu es rédacteur) : décris le nombre de partitions et le choix de la clé, puis pose le tag `J3`.

### Fin de semaine 2 : vérifications

- [ ] `docker compose up -d`, puis `scripts/creer_topic.sh`, fonctionnent sur un Codespace neuf.
- [ ] Le producteur tourne 1 heure sans planter, et le quota restant ne descend jamais à 0.
- [ ] Le simulateur rejoue une journée à ×100 (environ 15 minutes).
- [ ] `verifier_topic.py` passe sur les deux sources.

---

## Semaine 3 : vitesse, accélération et alertes (J4)

### Tâche 3.1 : `streaming/velocity_job.py` (jours 1 à 3)

Le job lance **trois requêtes de streaming** sur le même flux Kafka :

| Requête | Agrégation | Sortie MongoDB |
|---|---|---|
| `horaire` | fenêtre fixe d'1 heure, par dépôt | `activite_horaire` (pour le score en S4) |
| `glissante` | fenêtre d'1 heure qui avance de 15 minutes, par dépôt | `vitesse_glissante` et `alertes` |
| `creations` | aucune (filtre sur `CreateEvent`) | `depots` |

```python
import yaml
from datetime import timedelta, datetime, timezone
from pymongo import MongoClient, UpdateOne
from pyspark.sql import SparkSession, functions as F
from config.settings import (KAFKA_BOOTSTRAP, KAFKA_TOPIC, MONGO_URI, MONGO_DB,
                             WATERMARK, charger_yaml)
from common.schema import EVENT_SCHEMA

spark = (SparkSession.builder.appName("velocity_job")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "3")
         .getOrCreate())

ev = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
      .option("subscribe", KAFKA_TOPIC)
      .option("startingOffsets", "latest")
      .load()
      .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
      .select("e.*")
      .where(~F.col("is_bot"))
      .withColumn("event_ts", F.to_timestamp("created_at")))

def compte(type_):
    return F.sum(F.when(F.col("event_type") == type_, 1).otherwise(0))

COMPTEURS = [compte("WatchEvent").alias("etoiles"), compte("ForkEvent").alias("forks"),
             compte("IssuesEvent").alias("issues"), compte("PullRequestEvent").alias("pr"),
             compte("ReleaseEvent").alias("releases")]

def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

def mongo():
    return MongoClient(MONGO_URI)[MONGO_DB]
```

**Requête 1 : activité horaire.**

```python
def ecrire_horaire(df, batch_id):
    lignes = df.select("repo_name", F.col("w.start").alias("heure"),
                       "etoiles", "forks", "issues", "pr", "releases").collect()
    if not lignes:
        return
    maintenant = datetime.now(timezone.utc)
    ops = [UpdateOne({"_id": f"{r.repo_name}|{iso(r.heure)}"},
                     {"$set": {**r.asDict(), "maj_le": maintenant}}, upsert=True)
           for r in lignes]
    mongo().activite_horaire.bulk_write(ops, ordered=False)

q1 = (ev.withWatermark("event_ts", WATERMARK)
      .groupBy(F.window("event_ts", "1 hour").alias("w"), "repo_name").agg(*COMPTEURS)
      .writeStream.outputMode("update").foreachBatch(ecrire_horaire)
      .option("checkpointLocation", "checkpoints/horaire")
      .trigger(processingTime="1 minute").start())
```

En mode `update`, Spark renvoie à chaque micro-lot la **valeur complète et à jour** de chaque fenêtre modifiée. Un `$set` suffit donc, et l'écriture est idempotente.

**Requête 2 : fenêtre glissante, accélération et alertes.**

```python
def traiter_glissant(df, batch_id):
    cfg = charger_yaml("alertes.yaml")       # relu à chaque lot : on peut changer les seuils à chaud
    d, s = cfg["decollage"], cfg["suspect"]
    lignes = sorted(df.select("repo_name", F.col("w.end").alias("fenetre_fin"),
                              "etoiles", "forks", "issues", "pr").collect(),
                    key=lambda r: r.fenetre_fin)   # ordre chronologique : important
    if not lignes:
        return
    db = mongo()
    # Fenêtres précédentes (t − 1 h pour l'accélération, t − 15 min pour la condition consécutive)
    cles = set()
    for r in lignes:
        cles.add(f"{r.repo_name}|{iso(r.fenetre_fin - timedelta(hours=1))}")
        cles.add(f"{r.repo_name}|{iso(r.fenetre_fin - timedelta(minutes=15))}")
    prec = {x["_id"]: x for x in db.vitesse_glissante.find({"_id": {"$in": list(cles)}})}
    ops_v, ops_a, maintenant = [], [], datetime.now(timezone.utc)
    for r in lignes:
        cle = f"{r.repo_name}|{iso(r.fenetre_fin)}"
        v = r.etoiles
        v_1h = prec.get(f"{r.repo_name}|{iso(r.fenetre_fin - timedelta(hours=1))}", {}).get("vitesse", 0)
        a = v - v_1h
        cond = v >= d["vitesse_min"] and a > d["acceleration_min"]
        cond_prec = prec.get(f"{r.repo_name}|{iso(r.fenetre_fin - timedelta(minutes=15))}",
                             {}).get("cond_decollage", False)
        doc = {"repo_name": r.repo_name, "fenetre_fin": r.fenetre_fin, "vitesse": v,
               "acceleration": a, "forks": r.forks, "autres": r.issues + r.pr,
               "cond_decollage": cond}
        prec[cle] = doc               # visible par les fenêtres suivantes du même lot
        ops_v.append(UpdateOne({"_id": cle}, {"$set": doc}, upsert=True))

        alertes = []
        if cond and (d["fenetres_consecutives"] <= 1 or cond_prec):
            alertes.append("decollage")
        if (a >= s["acceleration_min"] and r.forks / max(v, 1) <= s["ratio_forks_max"]
                and (not s["sans_autre_activite"] or r.issues + r.pr == 0)):
            alertes.append("suspect")
        for t in alertes:
            ops_a.append(UpdateOne(
                {"_id": f"{r.repo_name}|{t}|{iso(r.fenetre_fin)}"},
                {"$set": {"repo_name": r.repo_name, "type": t, "fenetre_fin": r.fenetre_fin,
                          "vitesse": v, "acceleration": a, "forks": r.forks,
                          "regle_version": cfg["version"]},
                 "$setOnInsert": {"cree_le": maintenant, "score_modele": None}},
                upsert=True))
    db.vitesse_glissante.bulk_write(ops_v, ordered=False)
    if ops_a:
        db.alertes.bulk_write(ops_a, ordered=False)

q2 = (ev.withWatermark("event_ts", WATERMARK)
      .groupBy(F.window("event_ts", "1 hour", "15 minutes").alias("w"), "repo_name")
      .agg(*COMPTEURS)
      .writeStream.outputMode("update").foreachBatch(traiter_glissant)
      .option("checkpointLocation", "checkpoints/glissante")
      .trigger(processingTime="1 minute").start())
```

**Requête 3 : créations de dépôts.**

```python
def ecrire_creations(df, batch_id):
    lignes = df.select("repo_name", "event_ts").collect()
    if lignes:
        mongo().depots.bulk_write([
            UpdateOne({"_id": r.repo_name},
                      {"$min": {"date_creation": r.event_ts},
                       "$set": {"repo_name": r.repo_name, "vu_le": datetime.now(timezone.utc)}},
                      upsert=True) for r in lignes], ordered=False)

q3 = (ev.where(F.col("event_type") == "CreateEvent")
      .writeStream.foreachBatch(ecrire_creations)
      .option("checkpointLocation", "checkpoints/creations")
      .trigger(processingTime="1 minute").start())

spark.streams.awaitAnyTermination()
```

**Index MongoDB**, à créer une fois dans `scripts/init_mongo.py` :

```python
db.alertes.create_index([("fenetre_fin", -1)])
db.activite_horaire.create_index([("repo_name", 1), ("heure", 1)])
db.vitesse_glissante.create_index([("repo_name", 1), ("fenetre_fin", 1)])
db.depots.create_index([("date_creation", 1)])
```

**Fuseau horaire :** PySpark convertit les dates dans le fuseau du processus Python au moment du `collect()`. Lance toujours le job avec `TZ=UTC` (`export TZ=UTC` dans `scripts/lancer_stream.sh`). Sinon, les `_id` et les heures écrits dans MongoDB seront décalés par rapport à la couche Gold.

**Réglages à justifier dans le rapport :**
- **Watermark** : en rejeu, `30 minutes` suffit. En direct, prends le p95 de la latence mesurée en S1. Les événements plus en retard sont ignorés par les fenêtres déjà fermées.
- **Pourquoi `foreachBatch`** : l'accélération compare deux fenêtres, ce qu'une agrégation Spark seule ne sait pas faire. Le micro-lot permet de relire la fenêtre précédente dans MongoDB.
- **Limite connue** : une fenêtre encore ouverte peut déclencher une alerte sur des valeurs partielles. La condition sur 2 fenêtres consécutives limite les fausses alertes.

### Tâche 3.2 : Tester les alertes (jours 3 et 4)

1. Vide MongoDB, lance `velocity_job.py`, puis le simulateur à ×100 sur une journée.
2. Vérifie dans `mongosh` (`docker exec -it mongo mongosh observatoire`) :
   - `db.activite_horaire.countDocuments()` augmente ;
   - `db.alertes.find().sort({fenetre_fin:-1}).limit(5)` montre des alertes ;
   - le délai entre `fenetre_fin` et `cree_le` reste inférieur à une minute de temps réel (exigence ENF-01).
3. **Test d'idempotence** : arrête le job, relance-le avec le même checkpoint, et rejoue la même heure. Le nombre de documents ne doit pas changer.
4. Quand Salah te transmet `config/alertes.yaml` calibré (S3-J2), relance et compte les alertes par heure. Il faut en avoir quelques-unes par heure, pas des milliers.

### Tâche 3.3 : `scripts/healthcheck_stream.py` pour Abderrahmane (jour 3)

Abderrahmane l'appelle dans son DAG Airflow. Le script renvoie le code 0 si le streaming est vivant, 1 sinon.

```python
import sys
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient
from config.settings import MONGO_URI, MONGO_DB

dernier = MongoClient(MONGO_URI)[MONGO_DB].activite_horaire.find_one(sort=[("maj_le", -1)])
ok = dernier is not None and \
     dernier["maj_le"].replace(tzinfo=timezone.utc) > datetime.now(timezone.utc) - timedelta(minutes=10)
print("streaming OK" if ok else "streaming inactif depuis plus de 10 minutes")
sys.exit(0 if ok else 1)
```

Ajoute aussi `scripts/lancer_stream.sh`, qui lance `velocity_job.py` en arrière-plan et écrit les journaux dans `logs/stream.log`.

### Fin de semaine 3 : vérifications

- [ ] Les alertes apparaissent en mode rejeu, en moins d'une minute.
- [ ] Le redémarrage avec checkpoint ne crée pas de doublons.
- [ ] Les seuils calibrés par Salah sont appliqués.
- [ ] Le script de santé est fusionné et transmis à Abderrahmane.

---

## Semaine 4 : score du modèle, page des alertes et démo (J6)

### Tâche 4.1 : `streaming/score_stream.py` (jours 1 et 2)

Tu reçois de Salah `models/decollage_v1/` (S4-J1). Toutes les minutes, le script :
1. calcule le **temps logique** : la plus grande `fenetre_fin` de `vitesse_glissante`. En rejeu, le temps des événements n'est pas l'heure réelle : il ne faut pas utiliser `datetime.now()` ;
2. cherche dans `depots` ceux dont `date_creation + 48 h ≤ temps logique` et qui n'ont pas encore de score ;
3. pour chacun, lit `activite_horaire` sur ses 48 premières heures et appelle **`compute_features` de Salah** (le même code qu'à l'entraînement) ;
4. calcule le score et l'écrit dans `scores`, puis ajoute `score_modele` à ses alertes.

```python
import json, time
import pandas as pd
import lightgbm as lgb
from datetime import timedelta
from pymongo import MongoClient, UpdateOne
from config.settings import MONGO_URI, MONGO_DB, MODELES
from common.features import compute_features, FENETRE_OBS_H

DOSSIER = MODELES / "decollage_v1"
booster = lgb.Booster(model_file=str(DOSSIER / "model.txt"))
meta = json.loads((DOSSIER / "meta.json").read_text())
db = MongoClient(MONGO_URI)[MONGO_DB]

def un_cycle():
    dernier = db.vitesse_glissante.find_one(sort=[("fenetre_fin", -1)])
    if not dernier:
        return
    t_logique = dernier["fenetre_fin"]
    deja = {d["_id"] for d in db.scores.find({}, {"_id": 1})}
    a_scorer = db.depots.find({"date_creation": {"$lte": t_logique - timedelta(hours=FENETRE_OBS_H)}})
    for dep in a_scorer:
        if dep["_id"] in deja:
            continue
        debut = pd.Timestamp(dep["date_creation"]).floor("h")
        lignes = list(db.activite_horaire.find(
            {"repo_name": dep["_id"],
             "heure": {"$gte": debut.to_pydatetime(),
                       "$lt": (debut + pd.Timedelta(hours=FENETRE_OBS_H)).to_pydatetime()}},
            {"_id": 0, "heure": 1, "etoiles": 1, "forks": 1, "issues": 1, "pr": 1, "releases": 1}))
        hourly = pd.DataFrame(lignes, columns=["heure", "etoiles", "forks", "issues", "pr", "releases"])
        feats = compute_features(hourly, debut)
        X = pd.DataFrame([feats])[meta["features"]]
        score = float(booster.predict(X)[0])
        db.scores.update_one({"_id": dep["_id"]}, {"$set": {
            "repo_name": dep["_id"], "score": score, "modele_version": meta["version"],
            "temps_logique": t_logique, "variables": feats}}, upsert=True)
        db.alertes.update_many({"repo_name": dep["_id"]}, {"$set": {"score_modele": score}})

if __name__ == "__main__":
    while True:
        un_cycle()
        time.sleep(60)
```

**Limite à écrire dans le rapport :** en direct, l'API ne donne qu'un échantillon des événements, donc les comptes sont plus faibles qu'à l'entraînement et les scores sont sous-estimés. En rejeu, les données sont complètes, et les scores sont comparables à ceux du test de Salah.

**Vérification de cohérence avec Salah :** prenez ensemble un dépôt de la période. Tu calcules ses variables depuis MongoDB (après rejeu), Salah depuis `ml.features`. **Les valeurs doivent être identiques.** Sinon, l'un des deux ne respecte pas le contrat n°5 ou n°9.

### Tâche 4.2 : `dashboard/alertes_app.py` (jour 2)

Une page Streamlit simple (`streamlit run dashboard/alertes_app.py`, port 8501) :
- les 50 dernières alertes, avec un filtre par type, une couleur par type et le score du modèle quand il existe ;
- pour un dépôt choisi, la courbe de `vitesse` et d'`acceleration` dans le temps (collection `vitesse_glissante`) ;
- en haut, trois chiffres : alertes « décollage » et « suspect » de la dernière heure logique, et nombre de dépôts scorés.

Le tableau de bord analytique (Databricks) est celui de Salah. Cette page-ci montre **le temps réel** pendant la démo.

### Tâche 4.3 : `scripts/demo.sh` et intégration (jours 2 et 3)

```bash
#!/usr/bin/env bash
# Démo de bout en bout, en mode rejeu
set -e
docker compose up -d
./scripts/creer_topic.sh
python scripts/init_mongo.py
./scripts/lancer_stream.sh                    # velocity_job en arrière-plan
nohup python streaming/score_stream.py > logs/score.log 2>&1 &
nohup streamlit run dashboard/alertes_app.py > logs/app.log 2>&1 &
sleep 20
# Fenêtre choisie avec Salah : elle contient un décollage et un suspect connus
python ingestion/replay_simulator.py --debut 2026-11-03T00 --fin 2026-11-05T23 --vitesse 200
```

Avec Salah, choisissez la fenêtre de rejeu pour que **les deux dépôts d'exemple** apparaissent pendant la démo.

Ensuite, avec toute l'équipe :
- répète le scénario jusqu'à ce qu'il passe trois fois de suite ;
- fais le test de reproductibilité : un autre membre lance tout depuis un Codespace neuf, en suivant seulement le README ;
- **rapport J6** (tu es rédacteur) : pose le tag `J6`.

### Tâche 4.4 : Rapport, vidéo, README (jours 3 à 5)

- **Ta section du rapport IEEE** (à rendre à Salah S4-J3) : « Couche temps réel ». Elle couvre Kafka (partitions, clé), Structured Streaming (fenêtres, watermark, `foreachBatch`, mode `update`), MongoDB (upserts et idempotence), le score en direct et les limites (latence de l'API, échantillonnage, valeurs partielles). Environ 1,5 page, avec un schéma.
- **README** : la partie « Lancer le temps réel », commande par commande.
- **Vidéo** : la séquence de démonstration en direct (environ 2 minutes).

### Fin de semaine 4 : vérifications

- [ ] Les scores apparaissent sur les alertes pendant le rejeu.
- [ ] Les variables calculées depuis MongoDB sont identiques à celles de Salah pour un dépôt témoin.
- [ ] `scripts/demo.sh` passe trois fois de suite.
- [ ] Ta section du rapport est rendue.

---

## Questions que le jury peut te poser

1. **Pourquoi 3 partitions, et pourquoi le nom du dépôt comme clé ?** Les événements d'un même dépôt restent ordonnés dans une seule partition, et 3 partitions correspondent au parallélisme du Codespace.
2. **Que se passe-t-il si un événement arrive avec 2 heures de retard ?** Il est ignoré si sa fenêtre est déjà fermée par le watermark. Explique le compromis entre délai et exhaustivité.
3. **Pourquoi `foreachBatch` et non une agrégation simple ?** Pour comparer deux fenêtres (l'accélération) et pour faire des upserts dans MongoDB.
4. **Ton pipeline est-il idempotent ?** Oui : clés `_id` déterministes, `$set` et checkpoints. Explique le test que tu as fait.
5. **Quelle différence entre le flux en direct et le rejeu ?** Latence et échantillonnage en direct ; données complètes et temps logique en rejeu.
6. **Comment es-tu sûr que le modèle voit les mêmes variables qu'à l'entraînement ?** C'est le même code (`common/features.py`) et le même schéma de colonnes, plus le test du dépôt témoin.

## Ce que tu dois savoir expliquer sur les parties des autres

- **Abderrahmane** : les trois couches Bronze, Silver et Gold ; pourquoi l'historique passe par un Volume (accès Internet limité de Databricks) ; ce que fait le DAG Airflow.
- **Salah** : la cible (top des étoiles à 14 jours), le découpage temporel du test, ce que montre SHAP sur la vitesse et l'accélération.
