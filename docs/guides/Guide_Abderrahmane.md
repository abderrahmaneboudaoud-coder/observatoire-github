# Guide d'Abderrahmane : rôle B, lakehouse et orchestration

**Projet fil rouge Big Data : Observatoire du marché des technologies (GitHub)**
Équipe : Selimane (A), Abderrahmane (B), Salah (C) · Version 4 semaines

## Ta mission en une phrase

Tu construis la **couche lots** : télécharger et filtrer l'historique GH Archive, l'envoyer dans Databricks, le transformer en couches Bronze, Silver et Gold (modèle en étoile), contrôler la qualité, et orchestrer le tout avec Airflow.

Tu es le **fournisseur de données** de Salah : ses variables et son tableau de bord dépendent de tes tables. Tiens les dates S2-J4 (Silver) et S3-J1 (Gold).

## Ce que tu livres et ce que tu reçois

| Tu livres | À qui | Quand |
|---|---|---|
| Tableau GitHub Projects, invitation de l'enseignant | tous | S1-J2 |
| Mesures de GH Archive (taille brute et filtrée, événements par type) | Salah (cahier des charges) | S1-J5 |
| Une journée de fichiers filtrés | Selimane | **S2-J2** |
| `bronze.events`, `silver.events`, `silver.comptes` sur toute la période | Salah | **S2-J4** (J2) |
| `gold.fait_activite_horaire`, `gold.dim_depot`, `gold.dim_temps`, `gold.dim_langage` | Salah | **S3-J1** |
| Job Databricks `observatoire_batch` et son identifiant | tous | S3-J4 |
| DAG Airflow et contrôles de qualité | — | S3-J5 (J5) |
| Métadonnées des dépôts (enrichissement) | Salah (tableau de bord) | S3-J5 |

| Tu reçois | De | Quand |
|---|---|---|
| Workspace Databricks prêt (schémas, volumes) et accès | Salah | S1-J3 |
| `common/normalize.py`, `common/schema.py`, `config/settings.py` | Selimane | S1-J5 |
| `scripts/healthcheck_stream.py` | Selimane | S3-J3 |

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

## Semaine 1 : organisation et mesures de GH Archive (J0 + J1)

### Tâche 1.1 : Le tableau GitHub Projects (jours 1 et 2, pour J0)

1. Dans le dépôt créé par Selimane : *Projects → New project → Board*, nommé « Observatoire GitHub », puis lie-le au dépôt.
2. **Colonnes** : `Backlog`, `Sprint (semaine en cours)`, `En cours`, `En relecture`, `Terminé`.
3. **Champs personnalisés** : `Jalon` (J0 à J6), `Semaine` (S1 à S4), `Rôle` (A, B, C).
4. **Étiquettes** : `temps-réel`, `lakehouse`, `ml`, `dashboard`, `docs`, `bloquant`.
5. **Jalons GitHub** (*Issues → Milestones*) : J0 à J6, avec leurs dates (deux par semaine).
6. **Crée une issue par tâche** des trois guides (environ 40 issues), assignée à la bonne personne, avec le bon jalon. C'est ce que l'enseignant regarde pour le suivi Data Driven Scrum.
7. Modèle d'issue `.github/ISSUE_TEMPLATE/tache.md`, avec trois rubriques : *Objectif*, *Definition of Done*, *Dépend de*.
8. Invite l'enseignant sur le tableau.

### Tâche 1.2 : Mesurer GH Archive (jours 3 à 5, pour J1)

Télécharge une journée complète dans un dossier temporaire (pas dans `data/filtered`) :

```bash
mkdir -p /tmp/gha && cd /tmp/gha
wget -q https://data.gharchive.org/2026-11-03-{0..23}.json.gz
du -ch *.json.gz | tail -1                # taille compressée d'une journée
```

> **Attention :** les fichiers de GH Archive ont l'heure **sans zéro initial** (`2026-11-03-0.json.gz` … `2026-11-03-23.json.gz`). Les nôtres l'ont sur deux chiffres (`hour=00`, contrat n°3).

Écris `scripts/stats_gharchive.py`, qui lit ces 24 fichiers en flux et compte :
- le nombre d'événements par type ;
- la taille décompressée ;
- **après le S1-J5**, quand `normalize` est disponible : le nombre et la taille des événements conservés.

Ces chiffres donnent le **taux de réduction du filtrage**. Transmets à Salah pour le cahier des charges : taille d'une journée compressée et décompressée, taille filtrée, événements par type.

Vérifie aussi, avec l'équipe, que la période de `config/periode.yaml` est entièrement disponible (aucune heure manquante sur GH Archive), et que `fin_creation + 14 jours ≤ fin`.

### Tâche 1.3 : Relire le code partagé de Selimane (jours 4 et 5)

Tu es **le premier utilisateur** de `common/normalize.py`. En relisant sa PR, vérifie :
- que le résultat respecte exactement le contrat n°1 (noms, types, ordre) ;
- que `normalize` ne plante sur aucun événement de ta journée de test. Lance-le sur les 24 fichiers et compte les `None` par type ;
- que le temps de traitement est raisonnable (moins de 2 minutes par heure de données).

### Tâche 1.4 : Documents d'interface v0 (jour 5)

- `docs/interfaces/fichiers_historique.md` : copie du contrat n°3.
- `docs/interfaces/tables_delta.md` : copie du contrat n°6, complétée par le type exact de chaque colonne.

### Fin de semaine 1 : vérifications

- [ ] Le tableau et toutes les issues sont créés ; l'enseignant est invité.
- [ ] Les mesures de GH Archive sont transmises à Salah.
- [ ] La PR du code partagé est relue et approuvée.

---

## Semaine 2 : historique filtré, Bronze et Silver (J2)

### Tâche 2.1 : `ingestion/download_gharchive.py` (jours 1 et 2)

Pour chaque heure de la période :
1. télécharger le fichier **en flux**, sans l'écrire tel quel sur le disque ;
2. lire chaque ligne, appeler `normalize(raw, "archive")` et ne garder que les résultats non nuls ;
3. trier par `created_at` ;
4. écrire `data/filtered/date=AAAA-MM-JJ/hour=HH.jsonl.gz` de façon atomique ;
5. **sauter les heures déjà présentes**, ce qui rend le script idempotent et permet de le relancer après une coupure.

```python
"""Télécharge GH Archive, filtre et normalise (contrat n°1), écrit les fichiers du contrat n°3."""
import argparse, gzip, io, json, os, time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import requests
from config.settings import DATA_FILTERED
from common.normalize import normalize

def url(h):
    return f"https://data.gharchive.org/{h:%Y-%m-%d}-{h.hour}.json.gz"   # heure sans zéro initial

def cible(h):
    return DATA_FILTERED / f"date={h:%Y-%m-%d}" / f"hour={h:%H}.jsonl.gz"

def telecharger_heure(h, essais=4):
    dest = cible(h)
    if dest.exists():
        return h, "déjà présent", 0
    for k in range(essais):
        try:
            with requests.get(url(h), stream=True, timeout=120) as r:
                if r.status_code == 404:
                    return h, "absent sur GH Archive", 0
                r.raise_for_status()
                gz = gzip.GzipFile(fileobj=r.raw)
                garder = []
                for ligne in io.TextIOWrapper(gz, encoding="utf-8", errors="replace"):
                    try:
                        ev = normalize(json.loads(ligne), "archive")
                    except (json.JSONDecodeError, KeyError):
                        continue
                    if ev:
                        garder.append(ev)
            garder.sort(key=lambda e: e["created_at"])
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp = dest.with_suffix(".tmp")
            with gzip.open(tmp, "wt", encoding="utf-8") as f:
                for ev in garder:
                    f.write(json.dumps(ev) + "\n")
            os.replace(tmp, dest)          # écriture atomique
            return h, "ok", len(garder)
        except requests.RequestException:
            time.sleep(2 ** k * 5)
    return h, "ÉCHEC", 0

def heures(debut, fin):
    h = debut
    while h <= fin:
        yield h
        h += timedelta(hours=1)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--debut", required=True)    # 2026-11-01T00
    p.add_argument("--fin", required=True)      # 2026-11-20T23
    p.add_argument("--paralleles", type=int, default=4)
    a = p.parse_args()
    d = datetime.strptime(a.debut, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    f = datetime.strptime(a.fin, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    with ThreadPoolExecutor(a.paralleles) as ex:
        for fut in as_completed([ex.submit(telecharger_heure, h) for h in heures(d, f)]):
            h, statut, n = fut.result()
            print(f"{h:%Y-%m-%d %H}h  {statut}  {n} événements")
```

Remarques :
- **Commence par une seule journée** (S2-J1), remets-la à Selimane (S2-J2), puis lance toute la période en arrière-plan (`nohup … &`). 480 heures prennent plusieurs heures : lance-le la nuit.
- **Surveille l'espace disque du Codespace** (`df -h`) : seuls les fichiers filtrés sont stockés, ils doivent tenir dans quelques Go.
- Si une heure est « absente sur GH Archive », note-la. Le contrôle de complétude (tâche 3.3) doit la signaler, pas planter.

### Tâche 2.2 : `ingestion/upload_volume.py` (jour 2)

Envoie les fichiers filtrés dans le Volume `/Volumes/workspace/raw/gharchive/`, en gardant le même chemin relatif. Le SDK Databricks lit `DATABRICKS_HOST` et `DATABRICKS_TOKEN` depuis l'environnement.

```python
import argparse
from databricks.sdk import WorkspaceClient
from config.settings import DATA_FILTERED, CATALOG

VOLUME = f"/Volumes/{CATALOG}/raw/gharchive"
MANIFESTE = DATA_FILTERED / "_envoyes.txt"

def envoyer_fichier(w, f):
    rel = f.relative_to(DATA_FILTERED).as_posix()    # date=…/hour=…jsonl.gz
    with open(f, "rb") as fh:
        w.files.upload(f"{VOLUME}/{rel}", fh, overwrite=True)
    return rel

def main(motif="date=*/hour=*.jsonl.gz"):
    w = WorkspaceClient()
    deja = set(MANIFESTE.read_text().split()) if MANIFESTE.exists() else set()
    with open(MANIFESTE, "a") as m:
        for f in sorted(DATA_FILTERED.glob(motif)):
            rel = f.relative_to(DATA_FILTERED).as_posix()
            if rel in deja:
                continue
            envoyer_fichier(w, f)
            m.write(rel + "\n")
            print("envoyé :", rel)

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--motif", default="date=*/hour=*.jsonl.gz")
    main(p.parse_args().motif)
```

Le manifeste `_envoyes.txt` évite de renvoyer un fichier déjà envoyé. `overwrite=True` rend un renvoi sans danger.

### Tâche 2.3 : Accès au workspace et notebooks (jour 2)

1. Salah t'a donné accès au workspace d'équipe (S1-J3). Si l'invitation est impossible avec l'offre gratuite, la solution de repli est décrite dans `docs/faisabilite_databricks.md` : tu développes dans ton propre workspace sur une journée, et le job final tourne dans celui de Salah.
2. Dans Databricks : *Workspace → Create → Git folder*, avec l'URL du dépôt. Ton jeton GitHub va dans *Settings → Linked accounts*.
3. En haut de chacun de tes notebooks, charge la configuration commune :

```python
# Databricks notebook source
# MAGIC %run ./_config
```

`_config.py` (écrit par Salah) définit `CATALOG`, `DEBUT`, `FIN`, `FIN_CREATION` et ajoute la racine du dépôt au `sys.path`, ce qui te permet d'écrire `from common.schema import EVENT_SCHEMA`.

> **Contraintes du serverless** : pas de `.cache()` ni de `.persist()` (non pris en charge). Le streaming n'accepte que `trigger(availableNow=True)`. Évite les `collect()` volumineux.

### Tâche 2.4 : `databricks/01_bronze.py` (jour 3)

Auto Loader lit les nouveaux fichiers du Volume et les ajoute à `bronze.events`. Le **schéma imposé** est celui du contrat (pas d'inférence).

```python
# Databricks notebook source
# MAGIC %run ./_config

# COMMAND ----------
from pyspark.sql import functions as F
from common.schema import EVENT_SCHEMA

src = f"/Volumes/{CATALOG}/raw/gharchive/"
chk = f"/Volumes/{CATALOG}/raw/checkpoints/bronze"

(spark.readStream.format("cloudFiles")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.schemaLocation", chk + "_schema")
   .option("cloudFiles.inferColumnTypes", "false")
   .schema(EVENT_SCHEMA)
   .load(src)
   .withColumn("ingest_file", F.col("_metadata.file_path"))
   .withColumn("ingest_ts", F.current_timestamp())
   .withColumn("event_date", F.to_date(F.to_timestamp("created_at")))
   .select(*[f.name for f in EVENT_SCHEMA.fields], "ingest_file", "ingest_ts", "event_date")
   .writeStream
   .option("checkpointLocation", chk)
   .partitionBy("event_date")
   .trigger(availableNow=True)
   .toTable(f"{CATALOG}.bronze.events")
   .awaitTermination())
```

- Le `select` final garde **exactement** les colonnes du contrat n°6. Il supprime aussi les colonnes `date` et `hour` qu'Auto Loader peut déduire des noms de dossiers `date=…/hour=…`.
- **Idempotence** : grâce au checkpoint, un fichier n'est lu qu'une seule fois, même si le notebook est relancé.

### Tâche 2.5 : `databricks/02_silver.py` (jours 3 et 4)

```python
# Databricks notebook source
# MAGIC %run ./_config

# COMMAND ----------
dbutils.widgets.text("date", "")
date_param = dbutils.widgets.get("date")

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

bronze = spark.table(f"{CATALOG}.bronze.events")
if date_param:   # traitement incrémental : la date demandée et la veille
    bronze = bronze.where(F.col("event_date").between(F.date_sub(F.lit(date_param), 1), F.lit(date_param)))

w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc())
nouveaux = (bronze
    .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
    .withColumn("created_at", F.to_timestamp("created_at"))
    .withColumn("event_hour", F.date_trunc("hour", "created_at"))
    .where(F.col("repo_name").isNotNull() & F.col("created_at").isNotNull())
    .select("event_id", "event_type", "created_at", "event_date", "event_hour", "repo_id",
            "repo_name", "actor_hash", "is_bot", "action", "ref_type", "source"))

cible = f"{CATALOG}.silver.events"
if not spark.catalog.tableExists(cible):
    nouveaux.write.partitionBy("event_date").saveAsTable(cible)
else:
    (DeltaTable.forName(spark, cible).alias("s")
       .merge(nouveaux.alias("n"), "s.event_id = n.event_id AND s.event_date = n.event_date")
       .whenNotMatchedInsertAll()
       .execute())
```

Ajouter `event_date` dans la condition du `MERGE` permet à Delta de ne lire que les partitions concernées.

**`silver.comptes`** (à la fin du même notebook, recalculé entièrement : c'est simple et idempotent) :

```python
comptes = (spark.table(cible).where(~F.col("is_bot"))
    .groupBy("actor_hash")
    .agg(F.count("*").alias("nb_evenements"),
         F.min("created_at").alias("premier_vu"),
         F.max("created_at").alias("dernier_vu"))
    .withColumn("compte_faible", F.col("nb_evenements") <= 2))
comptes.write.mode("overwrite").saveAsTable(f"{CATALOG}.silver.comptes")
```

Le seuil « au plus 2 événements » vient du contrat n°5 : c'est une version simplifiée de l'idée de He et al., pour qui les comptes derrière les fausses étoiles ont une activité très faible.

**Remise S2-J4 :** préviens Salah dès que `silver.events` couvre toute la période, avec le nombre de lignes et la liste des heures manquantes.

### Fin de semaine 2 : vérifications (rapport J2, tu es rédacteur)

- [ ] Toute la période est téléchargée, filtrée et envoyée dans le Volume.
- [ ] Relancer `01_bronze` ne change pas le nombre de lignes.
- [ ] `silver.events` : nombre de lignes = nombre de `event_id` distincts.
- [ ] Aucun login en clair : `actor_hash` fait toujours 64 caractères hexadécimaux.
- [ ] Tag `J2` posé, avec le volume chargé indiqué dans le rapport.

---

## Semaine 3 : Gold, job Databricks, DAG Airflow et qualité (J4 + J5)

### Tâche 3.1 : `databricks/03_gold.py` (jours 1 et 2) — remise S3-J1

**Table de faits.** Les formules sont celles du contrat n°5, calculées avec des fenêtres `rangeBetween` en secondes : une heure sans ligne compte donc bien pour 0.

```python
# Databricks notebook source
# MAGIC %run ./_config

# COMMAND ----------
from pyspark.sql import functions as F, Window

ev = (spark.table(f"{CATALOG}.silver.events").where(~F.col("is_bot"))
      .join(spark.table(f"{CATALOG}.silver.comptes").select("actor_hash", "compte_faible"),
            "actor_hash", "left"))

def compte(t):
    return F.sum(F.when(F.col("event_type") == t, 1).otherwise(0))

base = (ev.groupBy("repo_name", F.col("event_hour").alias("heure"))
        .agg(compte("WatchEvent").alias("etoiles"),
             compte("ForkEvent").alias("forks"),
             compte("IssuesEvent").alias("issues"),
             compte("PullRequestEvent").alias("pr"),
             compte("ReleaseEvent").alias("releases"),
             F.sum(F.when((F.col("event_type") == "WatchEvent") & F.col("compte_faible"), 1)
                    .otherwise(0)).alias("etoiles_comptes_faibles")))

w = Window.partitionBy("repo_name").orderBy(F.col("heure").cast("long"))
fait = (base
    .withColumn("vitesse", F.col("etoiles").cast("double"))
    # vitesse_lissee(h) = (v(h) + v(h-1) + v(h-2)) / 3 → plage [h-2h ; h]
    .withColumn("vitesse_lissee", F.sum("etoiles").over(w.rangeBetween(-7200, 0)) / 3)
    # vitesse_lissee(h-1) → plage [h-3h ; h-1h]
    .withColumn("_vl_prec", F.coalesce(F.sum("etoiles").over(w.rangeBetween(-10800, -3600)), F.lit(0)) / 3)
    .withColumn("acceleration", F.col("vitesse_lissee") - F.col("_vl_prec"))
    .withColumn("etoiles_cumul",
                F.sum("etoiles").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    .withColumn("event_date", F.to_date("heure"))
    .drop("_vl_prec"))

(fait.write.mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("event_date").saveAsTable(f"{CATALOG}.gold.fait_activite_horaire"))
```

**Dimension dépôt.**

```python
creations = (spark.table(f"{CATALOG}.silver.events")
    .where((F.col("event_type") == "CreateEvent") & (F.col("ref_type") == "repository"))
    .groupBy("repo_name").agg(F.min("created_at").alias("date_creation"),
                              F.first("repo_id").alias("repo_id_c")))
depots = (spark.table(f"{CATALOG}.silver.events")
    .groupBy("repo_name").agg(F.max("repo_id").alias("repo_id"))
    .join(creations, "repo_name", "left")
    .withColumn("repo_id", F.coalesce("repo_id", "repo_id_c")).drop("repo_id_c")
    .withColumn("proprietaire", F.split("repo_name", "/")[0])
    .withColumn("suivi", F.col("date_creation").between(F.lit(DEBUT), F.lit(FIN_CREATION))))

meta_path = f"/Volumes/{CATALOG}/raw/repos_meta/"
try:
    meta = (spark.read.json(meta_path)
            .select("repo_name", "langage", "topics", "est_organisation", "supprime", "enrichi_le")
            .dropDuplicates(["repo_name"]))
except Exception:     # pas encore d'enrichissement : colonnes vides
    meta = spark.createDataFrame([], "repo_name string, langage string, topics array<string>, "
                                     "est_organisation boolean, supprime boolean, enrichi_le timestamp")
dim_depot = depots.join(meta, "repo_name", "left")
dim_depot.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.gold.dim_depot")
```

**Dimensions temps et langage.**

```python
dim_temps = (spark.sql(f"""SELECT explode(sequence(to_timestamp('{DEBUT}'), to_timestamp('{FIN}'),
                                               interval 1 hour)) AS heure""")
    .withColumn("date", F.to_date("heure"))
    .withColumn("heure_du_jour", F.hour("heure"))
    .withColumn("jour_semaine", F.dayofweek("heure"))
    .withColumn("semaine_iso", F.weekofyear("heure")))
dim_temps.write.mode("overwrite").saveAsTable(f"{CATALOG}.gold.dim_temps")

dim_langage = (spark.table(f"{CATALOG}.gold.fait_activite_horaire")
    .join(spark.table(f"{CATALOG}.gold.dim_depot").select("repo_name", "langage"), "repo_name")
    .withColumn("langage", F.coalesce("langage", F.lit("inconnu")))
    .groupBy("langage").agg(F.countDistinct("repo_name").alias("nb_depots"),
                            F.sum("etoiles").alias("etoiles_periode")))
dim_langage.write.mode("overwrite").saveAsTable(f"{CATALOG}.gold.dim_langage")
```

`DEBUT`, `FIN` et `FIN_CREATION` viennent de `_config.py`, sous forme de chaînes `AAAA-MM-JJ HH:MM:SS`.

**Choix à expliquer dans le rapport :** Gold est **recalculé entièrement** à chaque exécution (`overwrite`). C'est simple, idempotent et suffisant pour 20 jours de données. L'amélioration possible, ne recalculer que les derniers jours avec `replaceWhere`, est une piste à citer dans les limites.

**Remise S3-J1 :** préviens Salah, avec le nombre de lignes de chaque table et trois requêtes d'exemple.

### Tâche 3.2 : `ingestion/enrich_repos.py` (jours 2 et 3, si le temps le permet)

Si tu prends du retard, **cette tâche passe à Selimane** (règle de la feuille de route).

1. Liste les dépôts à enrichir : les 2 000 dépôts qui ont le plus d'étoiles sur la période (comptées en lisant les fichiers filtrés avec un `Counter`), plus tous ceux qui ont une alerte dans MongoDB.
2. Pour chacun : `GET https://api.github.com/repos/{repo_name}` avec ton jeton. Garde `language`, `topics`, `owner.type == "Organization"` et `created_at`. **Une réponse 404 donne `supprime = true`** : c'est un signal intéressant, car beaucoup de dépôts aux fausses étoiles sont supprimés.
3. Respecte le quota : une pause de 0,8 s entre deux appels, et une attente si `X-RateLimit-Remaining` passe sous 50.
4. Écris `data/repos_meta/repos_meta_AAAAMMJJ.jsonl.gz` (champs `repo_name`, `langage`, `topics`, `est_organisation`, `supprime`, `enrichi_le`), puis envoie-le dans `/Volumes/workspace/raw/repos_meta/`.

### Tâche 3.3 : `databricks/04_quality_checks.py` (jour 3)

Chaque contrôle écrit une ligne dans `gold.qualite_log`. **Si un contrôle bloquant échoue, le notebook lève une exception** : le job échoue, et Airflow aussi (contrat n°11).

```python
# Databricks notebook source
# MAGIC %run ./_config

# COMMAND ----------
from pyspark.sql import functions as F
from datetime import datetime, timezone

run_ts, resultats = datetime.now(timezone.utc), []

def controle(nom, ok, valeur, detail="", bloquant=True):
    resultats.append((run_ts, nom, "OK" if ok else ("ÉCHEC" if bloquant else "ALERTE"),
                      float(valeur), detail))

s = spark.table(f"{CATALOG}.silver.events")

# 1. Unicité des événements
n, nd = s.count(), s.select("event_id").distinct().count()
controle("unicite_event_id", n == nd, n - nd, "doublons dans silver.events")

# 2. Pseudonymisation : aucun identifiant en clair
mauvais = s.where(~F.col("actor_hash").rlike("^[0-9a-f]{64}$")).count()
controle("pseudonymisation", mauvais == 0, mauvais)

# 3. Complétude : chaque heure de la période a des événements
heures = spark.table(f"{CATALOG}.gold.dim_temps").select("heure")
manquantes = heures.join(s.select(F.col("event_hour").alias("heure")).distinct(), "heure", "left_anti").count()
controle("completude_heures", manquantes <= 3, manquantes, "heures sans données", bloquant=False)

# 4. Volume horaire dans une fourchette normale
vol = s.groupBy("event_hour").count()
q = vol.approxQuantile("count", [0.05, 0.95], 0.01)
hors = vol.where((F.col("count") < q[0] * 0.3) | (F.col("count") > q[1] * 3)).count()
controle("volume_horaire", hors == 0, hors, f"fourchette p5={q[0]} p95={q[1]}", bloquant=False)

# 5. Champs obligatoires
nuls = s.where(F.col("repo_name").isNull() | F.col("created_at").isNull()).count()
controle("champs_obligatoires", nuls == 0, nuls)

# 6. Cohérence du cumul dans Gold : jamais décroissant
from pyspark.sql import Window
w = Window.partitionBy("repo_name").orderBy("heure")
decroit = (spark.table(f"{CATALOG}.gold.fait_activite_horaire")
           .withColumn("prec", F.lag("etoiles_cumul").over(w))
           .where(F.col("etoiles_cumul") < F.col("prec")).count())
controle("cumul_monotone", decroit == 0, decroit)

# 7. Part des robots (information, non bloquant)
part_bots = s.where("is_bot").count() / max(n, 1)
controle("part_bots", True, part_bots, "information", bloquant=False)

(spark.createDataFrame(resultats, "run_ts timestamp, controle string, statut string, valeur double, detail string")
      .write.mode("append").saveAsTable(f"{CATALOG}.gold.qualite_log"))

echecs = [r for r in resultats if r[2] == "ÉCHEC"]
if echecs:
    raise Exception(f"Contrôles de qualité en échec : {echecs}")
```

### Tâche 3.4 : Le job Databricks `observatoire_batch` (jour 4) — remise S3-J4

1. *Jobs & Pipelines → Create job*, nommé `observatoire_batch`, avec quatre tâches *Notebook* depuis le dossier Git (source *Git provider*, branche `main`, pour que le job tourne toujours sur le code fusionné) : `01_bronze` → `02_silver` → `03_gold` → `04_quality_checks`, chacune dépendant de la précédente. Calcul : *Serverless*.
2. Paramètre de job : `date`, valeur par défaut vide.
3. Lance-le une fois à la main, sur toute la période.
4. Crée un jeton personnel : *Settings → Developer → Access tokens*.
5. Communique en privé à l'équipe `DATABRICKS_HOST`, `DATABRICKS_TOKEN` et `DATABRICKS_JOB_ID`, à mettre dans le `.env`. **Jamais dans Git.**

**Si l'API ou le jeton ne sont pas disponibles avec l'offre gratuite :** planifie le job dans Databricks (toutes les heures). Airflow ne fait alors que télécharger et envoyer les fichiers, et Auto Loader traite les nouveaux fichiers au passage suivant. Note ce choix dans le rapport.

### Tâche 3.5 : Les DAG Airflow (jours 4 et 5)

Reprends la configuration Docker du Lab 7. Ajoute le service Airflow au `docker-compose.yml`, avec **le dépôt monté dans le conteneur** et le `.env` transmis :

```yaml
  airflow:
    image: apache/airflow:2.10.4-python3.11
    container_name: airflow
    command: standalone
    ports: ["8080:8080"]
    env_file: .env
    environment:
      PYTHONPATH: /opt/observatoire
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
      _PIP_ADDITIONAL_REQUIREMENTS: "databricks-sdk python-dotenv pyyaml pymongo"
    volumes:
      - ./:/opt/observatoire
      - ./dags:/opt/airflow/dags
```

> Dans le conteneur, MongoDB n'est pas sur `localhost` mais sur `mongo:27017`. Pour la tâche de santé du streaming, passe `MONGO_URI=mongodb://mongo:27017` dans `environment`.

**`dags/github_pipeline.py`** (toutes les heures, sur les données récentes) :

```python
import subprocess, time, requests, pendulum
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from config.settings import DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_JOB_ID
from ingestion.download_gharchive import telecharger_heure
from ingestion.upload_volume import main as envoyer

def heure_cible(data_interval_start):
    # GH Archive publie chaque heure avec un peu de retard : on traite l'heure précédente
    return data_interval_start.subtract(hours=1)

def t_telecharger(data_interval_start, **_):
    h, statut, n = telecharger_heure(heure_cible(data_interval_start))
    if statut == "ÉCHEC":
        raise RuntimeError(f"téléchargement en échec pour {h}")

def t_envoyer(data_interval_start, **_):
    h = heure_cible(data_interval_start)
    envoyer(f"date={h:%Y-%m-%d}/hour={h:%H}.jsonl.gz")

def t_databricks(data_interval_start, **_):
    h = heure_cible(data_interval_start)
    entete = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}
    r = requests.post(f"{DATABRICKS_HOST}/api/2.1/jobs/run-now", headers=entete, timeout=30,
                      json={"job_id": int(DATABRICKS_JOB_ID),
                            "job_parameters": {"date": h.strftime("%Y-%m-%d")}})
    r.raise_for_status()
    run_id = r.json()["run_id"]
    while True:
        etat = requests.get(f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get", headers=entete,
                            params={"run_id": run_id}, timeout=30).json()["state"]
        if etat["life_cycle_state"] in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            if etat.get("result_state") != "SUCCESS":
                raise RuntimeError(f"Job Databricks en échec : {etat}")
            return
        time.sleep(30)

def t_sante_stream(**_):
    subprocess.run(["python", "/opt/observatoire/scripts/healthcheck_stream.py"], check=True)

with DAG("github_pipeline", schedule="@hourly", catchup=False, max_active_runs=1,
         start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
         default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
         tags=["observatoire"]) as dag:
    telecharger = PythonOperator(task_id="telecharger_filtrer", python_callable=t_telecharger)
    envoi = PythonOperator(task_id="envoyer_volume", python_callable=t_envoyer)
    job = PythonOperator(task_id="job_databricks", python_callable=t_databricks,
                         execution_timeout=timedelta(minutes=60))
    sante = PythonOperator(task_id="sante_streaming", python_callable=t_sante_stream)
    telecharger >> envoi >> job
    sante
```

**`dags/github_backfill.py`** : un DAG sans planification (`schedule=None`) avec deux paramètres, `debut` et `fin`. Il télécharge toute la plage avec 4 téléchargements en parallèle, envoie les fichiers, puis lance **un seul** job Databricks avec `date` vide. C'est lui qui charge la période d'étude et qui sert pendant la démo.

### Tâche 3.6 : Tests de l'orchestration (jour 5)

- Laisse `github_pipeline` tourner **au moins 3 heures de suite** sans intervention.
- **Test d'idempotence** : relance une heure déjà traitée (*Clear* dans l'interface Airflow). Le nombre de lignes de `silver.events` ne doit pas changer.
- **Test d'échec** : provoque volontairement un échec (par exemple en insérant un doublon dans une table de test), et vérifie que le job Databricks échoue et que la tâche Airflow passe en rouge.
- Fais des captures d'écran du graphe du DAG et de `gold.qualite_log` pour le rapport.

### Fin de semaine 3 : vérifications (rapport J5, tu es rédacteur)

- [ ] Gold remis à Salah en S3-J1.
- [ ] Le job `observatoire_batch` fonctionne, lancé à la main et par Airflow.
- [ ] Un contrôle en échec bloque bien la suite.
- [ ] Le DAG a tourné 3 heures de suite.
- [ ] Tag `J5` posé.

---

## Semaine 4 : intégration, reproductibilité et rapport (J6)

### Tâche 4.1 : Intégration (jours 1 à 3)

- Relance `github_backfill` sur toute la période pour repartir d'un état propre avant la démo, puis vérifie `gold.qualite_log`.
- Aide Salah à vérifier que le tableau de bord lit bien les dernières tables.
- Participe au test de reproductibilité : **c'est toi qui relances la partie Databricks à partir du README**, dans un autre workspace si possible.

### Tâche 4.2 : README et rapport (jours 3 à 5)

- **README**, partie « Lakehouse et orchestration » : création des schémas, envoi de l'historique, création du job, lancement des DAG, commande par commande.
- **Ta section du rapport IEEE** (à rendre à Salah S4-J3) : « Données, lakehouse et qualité ». Elle couvre les sources, la volumétrie mesurée, le filtrage, les trois couches, le modèle en étoile (avec un schéma), les contrôles de qualité, l'idempotence, la pseudonymisation et la loi 09-08, et les contraintes de Databricks Free Edition. Environ 2 pages.
- **Vidéo** : la séquence « Airflow et Databricks » (environ 1 minute) : le DAG en vert, puis les tables Gold.

### Fin de semaine 4 : vérifications

- [ ] La relance complète depuis le README a réussi.
- [ ] Ta section du rapport est rendue.

---

## Questions que le jury peut te poser

1. **Pourquoi passer par le Codespace pour télécharger GH Archive ?** L'offre gratuite de Databricks limite l'accès Internet sortant ; on garde aussi le contrôle du filtrage et de la pseudonymisation avant l'entrée dans le lakehouse.
2. **Quelle différence entre Bronze, Silver et Gold dans ton projet ?** Bronze : les fichiers tels quels ; Silver : typé, dédoublonné, comptes agrégés ; Gold : modèle en étoile prêt pour l'analyse.
3. **Comment évites-tu les doublons si un fichier est envoyé deux fois ?** Checkpoint Auto Loader, `MERGE` sur `event_id`, et `overwrite` en Gold.
4. **Comment calcules-tu l'accélération quand une heure n'a aucun événement ?** Avec des fenêtres `rangeBetween` en secondes : l'heure absente compte pour 0.
5. **Que se passe-t-il si un contrôle de qualité échoue ?** Exception dans le notebook, le job échoue, Airflow passe en échec et réessaie, et le résultat est enregistré dans `qualite_log`.
6. **Pourquoi une architecture Lambda et pas Kappa ?** Le serverless n'accepte pas de streaming continu, et l'historique se traite mieux par lots.

## Ce que tu dois savoir expliquer sur les parties des autres

- **Selimane** : la clé de partition Kafka, le watermark, le rôle de `foreachBatch` dans le calcul de l'accélération.
- **Salah** : la cible du modèle, pourquoi les variables sont calculées par le même code qu'en temps réel, ce que montre le tableau de bord.
