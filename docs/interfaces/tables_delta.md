# Interface : tables Delta (contrat n°6), version 0

Catalogue : `workspace` · Fuseau : UTC · Propriétaire des couches Bronze, Silver et Gold : Abderrahmane

## bronze.events (partition : event_date)

| Colonne | Type | Remarque |
|---|---|---|
| event_id | STRING | identifiant GitHub de l'événement |
| event_type | STRING | un des 6 types conservés |
| created_at | STRING | ISO 8601 avec Z, tel que reçu |
| repo_id | BIGINT | peut être nul |
| repo_name | STRING | `owner/repo` en minuscules |
| actor_hash | STRING | 64 caractères hexadécimaux |
| is_bot | BOOLEAN | |
| action | STRING | peut être nul |
| ref_type | STRING | rempli pour CreateEvent seulement |
| source | STRING | `archive` |
| ingest_file | STRING | chemin du fichier lu |
| ingest_ts | TIMESTAMP | heure de chargement |
| event_date | DATE | date de created_at |

## silver.events (partition : event_date)

Même contenu que Bronze, dédoublonné par `event_id`, typé :

| Colonne | Type | Remarque |
|---|---|---|
| event_id | STRING | **unique** |
| event_type | STRING | |
| created_at | TIMESTAMP | |
| event_date | DATE | |
| event_hour | TIMESTAMP | début de l'heure |
| repo_id | BIGINT | |
| repo_name | STRING | |
| actor_hash | STRING | |
| is_bot | BOOLEAN | |
| action | STRING | |
| ref_type | STRING | |
| source | STRING | |

## silver.comptes

| Colonne | Type | Remarque |
|---|---|---|
| actor_hash | STRING | clé |
| nb_evenements | BIGINT | hors robots, sur toute la période |
| premier_vu | TIMESTAMP | |
| dernier_vu | TIMESTAMP | |
| compte_faible | BOOLEAN | nb_evenements ≤ 2 |

## gold.fait_activite_horaire (partition : event_date)

Une ligne par dépôt et par heure **active** ; robots exclus ; formules du contrat n°5.

| Colonne | Type | Remarque |
|---|---|---|
| repo_name | STRING | |
| heure | TIMESTAMP | début de l'heure |
| etoiles | BIGINT | WatchEvent |
| forks | BIGINT | ForkEvent |
| issues | BIGINT | IssuesEvent ouvertes |
| pr | BIGINT | PullRequestEvent ouvertes |
| releases | BIGINT | ReleaseEvent publiées |
| etoiles_comptes_faibles | BIGINT | étoiles venant de comptes faibles |
| vitesse | DOUBLE | = etoiles |
| vitesse_lissee | DOUBLE | moyenne sur h, h−1, h−2 (heure vide = 0) |
| acceleration | DOUBLE | vitesse_lissee(h) − vitesse_lissee(h−1) |
| etoiles_cumul | BIGINT | depuis le début de la période |
| event_date | DATE | |

## gold.dim_depot

| Colonne | Type | Remarque |
|---|---|---|
| repo_name | STRING | clé |
| repo_id | BIGINT | |
| proprietaire | STRING | partie avant `/` |
| date_creation | TIMESTAMP | nul si créé avant la période |
| suivi | BOOLEAN | créé entre debut et fin_creation |
| langage | STRING | enrichissement, peut être nul |
| topics | ARRAY<STRING> | enrichissement |
| est_organisation | BOOLEAN | enrichissement |
| supprime | BOOLEAN | enrichissement (404 sur l'API) |
| enrichi_le | TIMESTAMP | |

## gold.dim_temps

| Colonne | Type | Remarque |
|---|---|---|
| heure | TIMESTAMP | clé, une ligne par heure de la période |
| date | DATE | |
| heure_du_jour | INT | 0 à 23 |
| jour_semaine | INT | convention Spark : 1 = dimanche … 7 = samedi |
| semaine_iso | INT | |

## gold.dim_langage

| Colonne | Type |
|---|---|
| langage | STRING (`inconnu` si non enrichi) |
| nb_depots | BIGINT |
| etoiles_periode | BIGINT |

## gold.qualite_log

| Colonne | Type | Remarque |
|---|---|---|
| run_ts | TIMESTAMP | |
| controle | STRING | nom du contrôle |
| statut | STRING | OK, ÉCHEC ou ALERTE |
| valeur | DOUBLE | |
| detail | STRING | |

## Tables de Salah (pour mémoire)

- `ml.features` : repo_name, date_creation, variables `f_*`, y_etoiles_14j, y_top.
- `ml.predictions` : repo_name, score, y_top, jeu, modele_version, predit_le.

## Volumes

`raw.gharchive`, `raw.repos_meta`, `raw.checkpoints`, `ml.modeles` (créés par Salah dans 00_setup).
