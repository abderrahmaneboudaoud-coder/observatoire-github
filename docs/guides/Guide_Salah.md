# Guide de Salah : rôle C, analytics et restitution

**Projet fil rouge Big Data : Observatoire du marché des technologies (GitHub)**
Équipe : Selimane (A), Abderrahmane (B), Salah (C) · Version 4 semaines

## Ta mission en une phrase

Tu transformes les données en **réponses** : tu prépares Databricks pour l'équipe, tu définis les indicateurs métier, tu construis et évalues le modèle qui prédit les décollages, tu calibres les alertes, tu construis le tableau de bord et tu coordonnes le rapport.

Tu écris aussi le deuxième morceau de **code partagé**, `common/features.py`. Le même code calcule les variables à l'entraînement (chez toi) et en temps réel (chez Selimane) : c'est ce qui garantit que le modèle fonctionne en production.

## Ce que tu livres et ce que tu reçois

| Tu livres | À qui | Quand |
|---|---|---|
| Workspace Databricks prêt (schémas, volumes, `_config.py`), accès des deux autres | tous | **S1-J3** |
| Test de faisabilité Databricks (`docs/faisabilite_databricks.md`) | tous | S1-J4 |
| Cahier des charges complété (rapport J1) | enseignant | S1-J5 |
| `common/features.py` et ses tests | Selimane | **S2-J5** |
| `config/ml.yaml` (cible) | tous | S2-J5 |
| `config/alertes.yaml` calibré | Selimane | **S3-J2** |
| Modèle et métriques dans MLflow | — | S3-J5 |
| Tableau de bord AI/BI v1 | — | S3-J5 |
| `models/decollage_v1/` et deux dépôts d'exemple pour la démo | Selimane | **S4-J1** |
| Rapport IEEE assemblé | enseignant | S4-J5 |

| Tu reçois | De | Quand |
|---|---|---|
| Mesures de l'API Events | Selimane | S1-J4 |
| Mesures de GH Archive | Abderrahmane | S1-J5 |
| `silver.events`, `silver.comptes` | Abderrahmane | S2-J4 |
| `gold.fait_activite_horaire`, `gold.dim_depot` | Abderrahmane | S3-J1 |
| Sections du rapport | Selimane, Abderrahmane | S4-J3 |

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

## Semaine 1 : Databricks prêt, faisabilité et cahier des charges (J0 + J1)

### Tâche 1.1 : Comptes et workspace d'équipe (jours 1 à 3) — remise S1-J3

1. Chacun crée son compte **Databricks Free Edition**. **Ton workspace sera le workspace d'équipe** : c'est là que tourneront le job final et le tableau de bord.
2. **Essaie d'inviter Abderrahmane et Selimane** : *Settings → Identity and access → Users → Add user*.
   - **Si ça marche** : donne-leur les droits sur le catalogue `workspace` (*Catalog → workspace → Permissions*).
   - **Si l'offre gratuite ne le permet pas** (solution de repli) : chacun développe dans son propre workspace sur une seule journée de données, avec le même code depuis Git. Le job final tourne dans ton workspace, avec un jeton que tu partages en privé avec Abderrahmane pour Airflow. Écris ce choix dans `docs/faisabilite_databricks.md`.
3. Crée le **dossier Git** : *Workspace → Create → Git folder*, avec l'URL du dépôt. Ton jeton GitHub va dans *Settings → Linked accounts*.

**`databricks/00_setup.py`** (à lancer une fois) :

```python
# Databricks notebook source
CATALOG = "workspace"
for schema in ["raw", "bronze", "silver", "gold", "ml"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
for vol in ["raw.gharchive", "raw.repos_meta", "raw.checkpoints", "ml.modeles"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{vol}")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
```

> Si tu as le droit de créer un catalogue, on pourrait en créer un dédié, mais **garde `workspace`** : c'est la valeur du contrat 0.3, et tout le code l'utilise.

**`databricks/_config.py`** : chargé par `%run ./_config` en tête de tous les notebooks.

```python
# Databricks notebook source
import os, sys, yaml
# Les notebooks sont dans databricks/ : la racine du dépôt est le dossier parent
RACINE = os.path.abspath(os.path.join(os.getcwd(), ".."))
if RACINE not in sys.path:
    sys.path.append(RACINE)

with open(os.path.join(RACINE, "config", "periode.yaml"), encoding="utf-8") as f:
    PERIODE = yaml.safe_load(f)

def _ts(s):   # "2026-11-01T00:00:00Z" -> "2026-11-01 00:00:00"
    return s.replace("T", " ").replace("Z", "")

CATALOG = "workspace"
DEBUT, FIN, FIN_CREATION = _ts(PERIODE["debut"]), _ts(PERIODE["fin"]), _ts(PERIODE["fin_creation"])
spark.conf.set("spark.sql.session.timeZone", "UTC")
```

### Tâche 1.2 : Test de faisabilité (jours 3 et 4)

**`databricks/99_faisabilite.py`** : le résultat décide de l'architecture (cahier des charges, section 7).

```python
# Databricks notebook source
import requests, time
tests = {
    "api.github.com":    "https://api.github.com/rate_limit",
    "data.gharchive.org": "https://data.gharchive.org/2026-11-01-0.json.gz",
    "pypi.org":          "https://pypi.org/simple/lightgbm/",
}
for nom, url in tests.items():
    t0 = time.time()
    try:
        r = requests.head(url, timeout=15, allow_redirects=True)
        print(f"{nom:20} OK   statut={r.status_code}  {time.time()-t0:.1f}s")
    except Exception as e:
        print(f"{nom:20} BLOQUÉ  {type(e).__name__}")
```

Teste aussi, dans une cellule à part : `%pip install lightgbm shap` (si PyPI est bloqué, il faudra une autre solution pour le modèle : préviens l'équipe tout de suite).

Teste enfin l'envoi d'un fichier depuis le Codespace vers le Volume, avec le SDK (un petit fichier texte suffit). C'est le chemin qu'utilisera Abderrahmane.

Écris tout dans `docs/faisabilite_databricks.md` : ce qui passe, ce qui est bloqué, la décision d'architecture et la solution d'accès retenue.

### Tâche 1.3 : Cahier des charges (jours 3 à 5) — tu es rédacteur du J1

1. Copie `cahier_des_charges.tex` dans `docs/cahier_des_charges/` et ouvre-le sur Overleaf.
2. Remplace `[Nom 1]`, `[Nom 2]`, `[Nom 3]` par Selimane, Abderrahmane et Salah, en respectant les rôles du contrat 0.1.
3. Remplace **chaque valeur `\amesurer`** par les chiffres reçus :
   - de Selimane : latence médiane et p95, événements par minute, requêtes par heure ;
   - d'Abderrahmane : taille d'une journée de GH Archive, compressée, décompressée et filtrée ;
   - de ton test : accès Databricks à GitHub, à GH Archive et au Volume.
4. Mets à jour les définitions des indicateurs pour qu'elles correspondent au contrat n°5 (dont l'indicateur « comptes faibles »).
5. Compile, mets le PDF dans `docs/cahier_des_charges/`, envoie le rapport J1 et pose le tag `J1`.

Rédige aussi `docs/indicateurs.md` : pour chaque question métier (QM1 à QM5), l'indicateur qui y répond, la table Gold utilisée et l'idée de la requête SQL.

### Fin de semaine 1 : vérifications

- [ ] Le workspace est prêt et les deux autres y ont accès (ou la solution de repli est écrite).
- [ ] La faisabilité est documentée.
- [ ] Le cahier des charges est complet, envoyé, et le tag `J1` posé.

---

## Semaine 2 : le code partagé des variables et l'exploration (J2)

### Tâche 2.1 : `common/features.py` (jours 1 à 3) — remise S2-J5

Ce code ne dépend pas des données réelles : écris-le **dès le début de la semaine**, sans attendre Silver.

```python
"""Variables du modèle (contrat n°9). Utilisé à l'entraînement (Databricks) ET en temps réel (Codespace).
Toute modification doit être relue par Selimane et Abderrahmane."""
import numpy as np
import pandas as pd

FENETRE_OBS_H = 48
COLONNES = ["heure", "etoiles", "forks", "issues", "pr", "releases"]
FEATURES = [
    "f_etoiles_48h", "f_vitesse_max", "f_vitesse_moy", "f_accel_max",
    "f_heures_accel_pos", "f_part_etoiles_24h", "f_premiere_etoile_h",
    "f_forks_48h", "f_ratio_forks_etoiles", "f_issues_48h", "f_pr_48h",
    "f_release_48h", "f_heures_actives", "f_heure_creation", "f_jour_creation",
]

def grille_48h(hourly: pd.DataFrame, date_creation) -> pd.DataFrame:
    """Une ligne par heure sur [création arrondie à l'heure ; +48 h[, heures absentes = 0."""
    debut = pd.Timestamp(date_creation).floor("h")
    if debut.tzinfo is not None:
        debut = debut.tz_convert("UTC").tz_localize(None)
    index = pd.date_range(debut, periods=FENETRE_OBS_H, freq="h")
    if hourly is None or len(hourly) == 0:
        return pd.DataFrame(0, index=index, columns=COLONNES[1:])
    h = hourly[COLONNES].copy()
    h["heure"] = pd.to_datetime(h["heure"], utc=True).dt.tz_localize(None).dt.floor("h")
    return (h.groupby("heure")[COLONNES[1:]].sum()
             .reindex(index, fill_value=0).astype(float))

def compute_features(hourly: pd.DataFrame, date_creation) -> dict:
    g = grille_48h(hourly, date_creation)
    v = g["etoiles"]
    # Contrat n°5 : avant la création, la vitesse vaut 0
    vl = v.rolling(3, min_periods=1).sum() / 3
    acc = vl.diff()
    acc.iloc[0] = vl.iloc[0]                      # vl(h-1) = 0 avant la création
    total = float(v.sum())
    actives = (g[["etoiles", "forks", "issues", "pr", "releases"]].sum(axis=1) > 0)
    premiere = int(np.argmax(v.values > 0)) if total > 0 else FENETRE_OBS_H
    debut = g.index[0]
    f = {
        "f_etoiles_48h": total,
        "f_vitesse_max": float(v.max()),
        "f_vitesse_moy": float(v.mean()),
        "f_accel_max": float(acc.max()),
        "f_heures_accel_pos": int((acc > 0).sum()),
        "f_part_etoiles_24h": float(v.iloc[:24].sum() / total) if total > 0 else 0.0,
        "f_premiere_etoile_h": premiere,
        "f_forks_48h": float(g["forks"].sum()),
        "f_ratio_forks_etoiles": float(g["forks"].sum() / max(total, 1.0)),
        "f_issues_48h": float(g["issues"].sum()),
        "f_pr_48h": float(g["pr"].sum()),
        "f_release_48h": int(g["releases"].sum() > 0),
        "f_heures_actives": int(actives.sum()),
        "f_heure_creation": int(debut.hour),
        "f_jour_creation": int(debut.dayofweek),
    }
    return {k: f[k] for k in FEATURES}
```

**`tests/test_features.py`** : des cas fabriqués à la main, dont tu connais le résultat :
- aucun événement : `f_etoiles_48h = 0`, `f_premiere_etoile_h = 48`, aucune erreur ;
- 3 étoiles à l'heure 0 seulement : `vl = [1, 1, 1, 0, …]`, `acc = [1, 0, 0, -1, 0, …]`, donc `f_accel_max = 1` et `f_heures_accel_pos = 1` ;
- un événement à la 49ᵉ heure n'est **pas** compté ;
- des heures données en désordre, ou avec des minutes (`21:37`), donnent le même résultat que les heures rondes ;
- `date_creation` avec ou sans fuseau donnent le même résultat ;
- les clés du résultat sont exactement `FEATURES`, dans l'ordre.

PR relue par **Selimane et Abderrahmane** (règle 0.17 pour `common/`). Fusion au plus tard S2-J5.

### Tâche 2.2 : `config/ml.yaml` (jour 2)

```yaml
fenetre_obs_h: 48
horizon_jours: 14
min_etoiles_48h: 1           # population : au moins une étoile dans les 48 premières heures
quantile_top: 0.90           # y_top = 1 si le dépôt est dans les 10 % les plus étoilés à 14 jours
seuil_top_etoiles_14j: null  # valeur fixée après l'exploration (tâche 2.3)
part_train: 0.70             # découpage temporel par date de création
```

### Tâche 2.3 : Exploration de Silver (jours 4 et 5, dès la remise S2-J4)

Dans la première partie de `databricks/05_features.py` (section « Exploration ») :
- nombre de dépôts créés par jour sur la période, et nombre de dépôts « suivis » ;
- parmi eux, combien ont au moins une étoile dans les 48 premières heures (c'est la **taille de la population**) ;
- distribution des étoiles à 48 heures et à 14 jours (quantiles 50, 90, 95, 99) ;
- **fixe `seuil_top_etoiles_14j`** au quantile 90 % et écris-le dans `config/ml.yaml` ;
- vérifie qu'il y a assez de positifs (au moins quelques centaines). Sinon, baisse le quantile à 0,8 et préviens l'équipe.

Garde deux ou trois graphiques pour le rapport (distribution très asymétrique : axe logarithmique).

### Tâche 2.4 : Préparer le tableau de bord (jour 5)

Sur papier ou dans `docs/maquette_dashboard.md` : les 4 pages, avec les visuels de chacune (section 3.4). Écris déjà les requêtes SQL sur les noms du contrat n°6 : elles fonctionneront dès que Gold arrivera.

### Fin de semaine 2 : vérifications

- [ ] `common/features.py` fusionné, tous les tests passent.
- [ ] La population et le seuil de la cible sont fixés dans `config/ml.yaml`.
- [ ] Les requêtes du tableau de bord sont écrites.

---

## Semaine 3 : variables, alertes, modèle et tableau de bord (J4 + J5)

### Tâche 3.1 : `databricks/05_features.py`, construction de `ml.features` (jours 1 et 2)

Les variables sont calculées **avec `compute_features`** sur les lignes Gold des 48 premières heures. On rapatrie ces lignes dans pandas : la population est de quelques dizaines de milliers de dépôts, et cela évite d'envoyer le module `common` aux machines de calcul serverless.

```python
# Databricks notebook source
# MAGIC %run ./_config

# COMMAND ----------
import yaml, pandas as pd
from pyspark.sql import functions as F
from common.features import compute_features, FEATURES, FENETRE_OBS_H

ML = yaml.safe_load(open(f"{RACINE}/config/ml.yaml"))
fait = spark.table(f"{CATALOG}.gold.fait_activite_horaire")
dep = (spark.table(f"{CATALOG}.gold.dim_depot").where("suivi")
       .select("repo_name", F.date_trunc("hour", "date_creation").alias("debut")))

joint = fait.join(dep, "repo_name")
obs = joint.where((F.col("heure") >= F.col("debut")) &
                  (F.col("heure") < F.col("debut") + F.expr(f"INTERVAL {FENETRE_OBS_H} HOURS")))
cible = (joint.where((F.col("heure") >= F.col("debut")) &
                     (F.col("heure") < F.col("debut") + F.expr(f"INTERVAL {ML['horizon_jours']} DAYS")))
         .groupBy("repo_name").agg(F.sum("etoiles").alias("y_etoiles_14j")))

# Population : au moins min_etoiles_48h étoiles dans les 48 premières heures
pop = (obs.groupBy("repo_name").agg(F.sum("etoiles").alias("e48"))
          .where(F.col("e48") >= ML["min_etoiles_48h"]).select("repo_name"))

lignes = (obs.join(pop, "repo_name")
             .select("repo_name", "debut", "heure", "etoiles", "forks", "issues", "pr", "releases")
             .toPandas())

resultats = []
for (repo, debut), g in lignes.groupby(["repo_name", "debut"]):
    f = compute_features(g, debut)
    f.update({"repo_name": repo, "date_creation": debut})
    resultats.append(f)
features = spark.createDataFrame(pd.DataFrame(resultats))

seuil = ML["seuil_top_etoiles_14j"]
(features.join(cible, "repo_name", "left").fillna({"y_etoiles_14j": 0})
   .withColumn("y_top", (F.col("y_etoiles_14j") >= seuil).cast("int"))
   .write.mode("overwrite").option("overwriteSchema", "true")
   .saveAsTable(f"{CATALOG}.ml.features"))
```

Vérifie ensuite : nombre de lignes égal à la population, part de `y_top = 1` proche de 10 %, aucune valeur manquante dans les `f_*`.

### Tâche 3.2 : Calibrer `config/alertes.yaml` (jour 2) — remise S3-J2

Le but est d'avoir **quelques alertes par heure**, pas des milliers. La vitesse en temps réel (étoiles sur une heure glissante) est proche de la vitesse horaire de Gold : sers-t'en pour estimer les seuils.

```sql
-- Nombre de dépôts par heure au-dessus de différents seuils de vitesse
SELECT seuil, AVG(n) AS alertes_par_heure_moyen, MAX(n) AS max_par_heure
FROM (
  SELECT s.seuil, f.heure, COUNT(*) AS n
  FROM workspace.gold.fait_activite_horaire f
  CROSS JOIN (SELECT explode(array(10, 20, 30, 50, 100)) AS seuil) s
  WHERE f.vitesse >= s.seuil AND f.acceleration > 0
  GROUP BY s.seuil, f.heure
) GROUP BY seuil ORDER BY seuil;
```

- **`decollage.vitesse_min`** : le plus petit seuil qui donne en moyenne **5 à 20 dépôts par heure**.
- **`suspect.acceleration_min` et `suspect.ratio_forks_max`** : regarde les dépôts dont plus de la moitié des étoiles des 48 premières heures viennent de comptes faibles (`etoiles_comptes_faibles`). Choisis des seuils qui en attrapent une bonne partie sans signaler les dépôts « normaux » du top.

Incrémente `version` (2), ouvre la PR, puis préviens Selimane.

### Tâche 3.3 : `databricks/06_train_model.py` (jours 3 et 4)

```python
# Databricks notebook source
# MAGIC %pip install lightgbm==4.5.* shap
# COMMAND ----------
dbutils.library.restartPython()
# COMMAND ----------
# MAGIC %run ./_config
# COMMAND ----------
import yaml, numpy as np, pandas as pd, lightgbm as lgb, mlflow, shap
import matplotlib.pyplot as plt
from sklearn.metrics import roc_auc_score, precision_recall_fscore_support
from common.features import FEATURES

ML = yaml.safe_load(open(f"{RACINE}/config/ml.yaml"))
df = spark.table(f"{CATALOG}.ml.features").toPandas().sort_values("date_creation")

# Découpage TEMPOREL : on entraîne sur les dépôts créés les premiers jours, on teste sur les suivants
coupure = df["date_creation"].quantile(ML["part_train"])
train, test = df[df.date_creation < coupure], df[df.date_creation >= coupure]
coupure_val = train["date_creation"].quantile(0.85)
tr, va = train[train.date_creation < coupure_val], train[train.date_creation >= coupure_val]

def metriques(y, proba, seuil):
    p, r, f1, _ = precision_recall_fscore_support(y, (proba >= seuil).astype(int),
                                                  average="binary", zero_division=0)
    return {"auc": roc_auc_score(y, proba), "precision": p, "rappel": r, "f1": f1}

# 1) Référence : règle « au moins N étoiles en 48 h », N choisi sur l'entraînement
meilleur_n = max(range(1, 200),
                 key=lambda n: metriques(train.y_top, (train.f_etoiles_48h >= n).astype(float), 0.5)["f1"])
ref = metriques(test.y_top, (test.f_etoiles_48h >= meilleur_n).astype(float), 0.5)

# 2) LightGBM
params = {"objective": "binary", "learning_rate": 0.05, "num_leaves": 31,
          "min_data_in_leaf": 50, "feature_fraction": 0.9, "bagging_fraction": 0.8,
          "bagging_freq": 1, "is_unbalance": True, "verbose": -1, "seed": 42}
utilisateur = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{utilisateur}/observatoire_decollage")

with mlflow.start_run(run_name="lightgbm_v1") as run:
    booster = lgb.train(params, lgb.Dataset(tr[FEATURES], tr.y_top), num_boost_round=1000,
                        valid_sets=[lgb.Dataset(va[FEATURES], va.y_top)],
                        callbacks=[lgb.early_stopping(50), lgb.log_evaluation(100)])
    # Seuil de décision : celui qui maximise le F1 sur la validation
    p_va = booster.predict(va[FEATURES])
    seuil = max(np.arange(0.05, 0.95, 0.01), key=lambda s: metriques(va.y_top, p_va, s)["f1"])
    m_test = metriques(test.y_top, booster.predict(test[FEATURES]), seuil)

    mlflow.log_params({**params, "seuil_decision": round(float(seuil), 2),
                       "ref_n_etoiles": meilleur_n, "n_train": len(train), "n_test": len(test)})
    mlflow.log_metrics({f"test_{k}": v for k, v in m_test.items()})
    mlflow.log_metrics({f"ref_{k}": v for k, v in ref.items()})
    mlflow.lightgbm.log_model(booster, "model")

    # SHAP : quelles variables comptent ?
    sv = shap.TreeExplainer(booster).shap_values(test[FEATURES])
    sv = sv[1] if isinstance(sv, list) else sv
    shap.summary_plot(sv, test[FEATURES], show=False)
    mlflow.log_figure(plt.gcf(), "shap_summary.png")
    plt.close()

print("Référence :", ref)
print("LightGBM  :", m_test, "| run :", run.info.run_id)
```

**Analyses à faire pour le rapport :**
1. **LightGBM contre la règle de référence**, sur le jeu de test.
2. **SHAP** : la vitesse et l'accélération (`f_vitesse_max`, `f_accel_max`, `f_heures_accel_pos`) apportent-elles quelque chose au-delà de `f_etoiles_48h` ? Pour le vérifier, réentraîne un modèle **sans** ces trois variables et compare l'AUC : c'est l'expérience centrale de la question de recherche.
3. **Fausses étoiles** : compare, entre les dépôts du top et les autres, la part d'étoiles venant de comptes faibles (`gold.fait_activite_horaire.etoiles_comptes_faibles`) et la part de dépôts supprimés (`dim_depot.supprime`). Teste aussi un modèle **hors production** qui ajoute la part de comptes faibles : cette variable n'existe pas en temps réel (contrat n°9), mais elle montre son pouvoir explicatif.

### Tâche 3.4 : Tableau de bord AI/BI v1 (jour 5)

*Dashboards → Create dashboard*, sur le SQL warehouse 2X-Small. Dans l'onglet *Data*, ajoute un jeu de données par requête, puis les visuels dans l'onglet *Canvas*.

**Page 1 : Marché** (QM1, QM5)

```sql
-- Technologies montantes : étoiles par langage et par semaine, et progression
WITH s AS (
  SELECT COALESCE(d.langage, 'inconnu') AS langage,
         date_trunc('week', f.heure)   AS semaine,
         SUM(f.etoiles)                AS etoiles
  FROM workspace.gold.fait_activite_horaire f
  JOIN workspace.gold.dim_depot d USING (repo_name)
  GROUP BY ALL)
SELECT langage, semaine, etoiles,
       etoiles / NULLIF(LAG(etoiles) OVER (PARTITION BY langage ORDER BY semaine), 0) - 1 AS progression
FROM s;
```

```sql
-- Part de l'activité due aux robots, par jour
SELECT event_date, AVG(CAST(is_bot AS INT)) AS part_bots
FROM workspace.silver.events GROUP BY event_date ORDER BY event_date;
```

**Page 2 : Décollages** (QM2, QM4)

```sql
-- Dépôts qui accélèrent le plus sur les dernières 24 heures de la période
SELECT f.repo_name, d.langage, MAX(f.acceleration) AS accel_max, SUM(f.etoiles) AS etoiles_24h
FROM workspace.gold.fait_activite_horaire f
JOIN workspace.gold.dim_depot d USING (repo_name)
WHERE f.heure >= (SELECT MAX(heure) FROM workspace.gold.fait_activite_horaire) - INTERVAL 24 HOURS
GROUP BY ALL ORDER BY accel_max DESC LIMIT 25;
```

Ajoute la courbe vitesse et accélération pour un dépôt choisi (filtre sur `repo_name`), et, en S4, le tableau `ml.predictions` trié par score.

**Page 3 : Suspects** (QM3)

```sql
SELECT p.repo_name, SUM(f.etoiles) AS etoiles_48h,
       SUM(f.etoiles_comptes_faibles) / NULLIF(SUM(f.etoiles), 0) AS part_comptes_faibles,
       MAX(f.acceleration) AS accel_max, ANY_VALUE(d.supprime) AS supprime
FROM workspace.gold.dim_depot d
JOIN workspace.gold.fait_activite_horaire f USING (repo_name)
JOIN (SELECT repo_name, date_trunc('hour', date_creation) AS debut
      FROM workspace.gold.dim_depot WHERE suivi) p USING (repo_name)
WHERE f.heure < p.debut + INTERVAL 48 HOURS
GROUP BY p.repo_name
HAVING etoiles_48h >= 20 AND part_comptes_faibles >= 0.5
ORDER BY etoiles_48h DESC;
```

**Page 4 : Qualité** : le dernier résultat de chaque contrôle de `gold.qualite_log`, avec une couleur par statut.

### Fin de semaine 3 : vérifications (rapport J4, tu es rédacteur)

- [ ] `ml.features` est construite et vérifiée.
- [ ] `config/alertes.yaml` calibré et transmis à Selimane.
- [ ] Le modèle est comparé à la référence ; métriques et graphique SHAP sont dans MLflow.
- [ ] Le tableau de bord v1 a ses 4 pages.
- [ ] Tag `J4` posé (le rapport J4 porte sur les alertes de Selimane et sur tes premiers résultats).

---

## Semaine 4 : export du modèle, démo, tableau de bord final et rapport (J6 + rendu)

### Tâche 4.1 : `databricks/07_export_model.py` (jour 1) — remise S4-J1

```python
# Databricks notebook source
# MAGIC %pip install lightgbm==4.5.*
# COMMAND ----------
dbutils.library.restartPython()
# COMMAND ----------
# MAGIC %run ./_config
# COMMAND ----------
import json, mlflow, yaml, pandas as pd
from datetime import datetime, timezone
from common.features import FEATURES

RUN_ID = "<identifiant du run retenu dans MLflow>"
ML = yaml.safe_load(open(f"{RACINE}/config/ml.yaml"))
run = mlflow.get_run(RUN_ID)
booster = mlflow.lightgbm.load_model(f"runs:/{RUN_ID}/model")

dossier = f"/Volumes/{CATALOG}/ml/modeles/decollage_v1"
dbutils.fs.mkdirs(dossier)
booster.save_model(f"{dossier}/model.txt")
meta = {"version": "decollage_v1", "features": FEATURES,
        "seuil_decision": float(run.data.params["seuil_decision"]),
        "seuil_top_etoiles_14j": ML["seuil_top_etoiles_14j"],
        "entraine_le": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "metriques_test": {k.replace("test_", ""): v for k, v in run.data.metrics.items()
                           if k.startswith("test_")}}
with open(f"{dossier}/meta.json", "w") as f:
    json.dump(meta, f, indent=2)

# Prédictions pour le tableau de bord
df = spark.table(f"{CATALOG}.ml.features").toPandas()
coupure = df["date_creation"].quantile(ML["part_train"])
df["score"] = booster.predict(df[FEATURES])
df["jeu"] = (df.date_creation >= coupure).map({True: "test", False: "train"})
df["modele_version"], df["predit_le"] = "decollage_v1", pd.Timestamp.now(tz="UTC").tz_localize(None)
(spark.createDataFrame(df[["repo_name", "score", "y_top", "jeu", "modele_version", "predit_le"]])
     .write.mode("overwrite").saveAsTable(f"{CATALOG}.ml.predictions"))
```

Dans le Codespace, récupère les deux fichiers et ouvre une PR vers `models/decollage_v1/` :

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
for nom in ["model.txt", "meta.json"]:
    r = w.files.download(f"/Volumes/workspace/ml/modeles/decollage_v1/{nom}")
    with open(f"models/decollage_v1/{nom}", "wb") as f:
        f.write(r.contents.read())
```

**Deux dépôts d'exemple pour la démo**, à transmettre à Selimane avec leurs dates :
- un **décollage** : dans le jeu de test, `y_top = 1`, un score élevé, et une forte accélération visible dans la fenêtre de rejeu ;
- un **suspect** : une forte part d'étoiles venant de comptes faibles, et de préférence `supprime = true`.

### Tâche 4.2 : Test de cohérence avec Selimane (jour 2)

Prenez ensemble l'un des deux dépôts d'exemple. Après le rejeu, Selimane affiche les variables qu'il a calculées depuis MongoDB (`db.scores.findOne({_id: "owner/repo"}).variables`), et tu affiches la ligne correspondante de `ml.features`. **Les 15 valeurs doivent être identiques.** Une différence signale un écart au contrat n°5 ou n°9 : trouvez-le avant la démo. Mets le résultat du test dans le rapport : c'est une bonne preuve de la cohérence entre l'entraînement et la production.

### Tâche 4.3 : Tableau de bord final (jours 2 et 3)

- Ajoute à la page 2 le tableau `ml.predictions` (jeu de test, trié par score) et un indicateur avec l'AUC.
- Ajoute des filtres (langage, période) et des titres explicites ; chaque page répond à une question métier écrite en sous-titre.
- Publie le tableau de bord et fais des captures pour le rapport et la vidéo.

### Tâche 4.4 : Rapport IEEE (jours 3 à 5) — tu assembles

1. Sur Overleaf, crée le projet à partir du modèle IEEE conférence et partage-le avec Selimane et Abderrahmane.
2. Répartition des sections (environ 12 pages au plus, figures comprises) :

| Section | Auteur | Pages |
|---|---|---|
| Introduction, question de recherche | Salah | 1 |
| État de l'art (Borges et al., He et al.) | Salah | 1 |
| Données, lakehouse et qualité | Abderrahmane | 2 |
| Architecture et couche temps réel | Selimane | 2 |
| Indicateurs, modèle et résultats (dont SHAP et fausses étoiles) | Salah | 2,5 |
| Tableau de bord | Salah | 0,5 |
| Discussion et limites | les trois | 1 |
| Conclusion | Salah | 0,5 |
| Déclaration d'usage de l'IA générative | les trois | 0,5 |

3. Échéances : sections rendues **S4-J3**, assemblage S4-J4, relecture croisée et envoi S4-J5. Puis tag `final`.
4. La **déclaration d'usage de l'IA générative** est obligatoire : chacun écrit honnêtement pour quoi il a utilisé l'IA, et chacun doit pouvoir expliquer tout le code rendu.

### Tâche 4.5 : Vidéo de 5 minutes (jours 4 et 5) — tu coordonnes

| Temps | Contenu | Qui |
|---|---|---|
| 0:00–0:40 | Le problème et la question de recherche | Salah |
| 0:40–1:30 | L'architecture (schéma Lambda hybride) | Selimane |
| 1:30–2:30 | Airflow et les tables Gold | Abderrahmane |
| 2:30–3:45 | Démo en direct : rejeu, alertes, score | Selimane |
| 3:45–4:30 | Résultats du modèle et tableau de bord | Salah |
| 4:30–5:00 | Limites et pistes | Abderrahmane |

Enregistre avec OBS ou l'outil de capture du système, en 1080p, et monte avec un outil simple.

### Fin de semaine 4 : vérifications

- [ ] Modèle exporté et transmis à Selimane, deux dépôts d'exemple choisis.
- [ ] Test de cohérence des variables réussi.
- [ ] Tableau de bord final publié.
- [ ] Rapport et vidéo rendus, tag `final` posé.

---

## Questions que le jury peut te poser

1. **Comment as-tu défini la cible, et pourquoi 14 jours ?** Top 10 % des étoiles à 14 jours ; l'horizon est réduit pour tenir en 4 semaines avec 20 jours d'historique.
2. **Pourquoi un découpage temporel plutôt qu'aléatoire ?** Pour simuler l'usage réel (prédire le futur à partir du passé) et éviter les fuites d'information.
3. **Ton modèle fait-il mieux que la règle « plus de N étoiles » ?** Donne les chiffres de test des deux, et la marge d'amélioration.
4. **La vitesse et l'accélération servent-elles vraiment ?** Réponds avec SHAP et l'expérience sans ces variables.
5. **Comment garantis-tu que le modèle reçoit les mêmes variables en production ?** Le même code (`common/features.py`), le même schéma de colonnes, et le test de cohérence sur un dépôt témoin.
6. **Pourquoi la part de comptes faibles n'est-elle pas dans le modèle de production ?** Elle n'est pas calculable en temps réel ; elle sert à l'analyse et au tableau de bord.

## Ce que tu dois savoir expliquer sur les parties des autres

- **Selimane** : le rôle de Kafka et de la clé de partition, le watermark, comment les alertes sont déclenchées.
- **Abderrahmane** : les trois couches, la pseudonymisation, les contrôles de qualité et ce qui se passe quand l'un échoue.
