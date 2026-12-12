# Interface : collections MongoDB (contrat n°7), version 0

Base de données : `observatoire` · Propriétaire : Selimane · Lecteurs : `streaming/score_stream.py`, `dashboard/alertes_app.py`

Toutes les écritures sont des **upserts sur `_id`**, ce qui garantit l'idempotence en cas de redémarrage ou de rejeu.

## Collections

| Collection | `_id` | Champs | Écrivain | Lecteurs |
|---|---|---|---|---|
| `activite_horaire` | `"<repo_name>\|<heure ISO>"` | `repo_name`, `heure` (date UTC), `etoiles`, `forks`, `issues`, `pr`, `releases`, `maj_le` | `velocity_job` | `score_stream` |
| `vitesse_glissante` | `"<repo_name>\|<fenetre_fin ISO>"` | `repo_name`, `fenetre_fin` (date UTC), `vitesse`, `acceleration`, `forks`, `autres`, `cond_decollage` | `velocity_job` | `velocity_job`, `alertes_app` |
| `depots` | `"<repo_name>"` | `repo_name`, `date_creation` (date UTC), `vu_le` | `velocity_job` | `score_stream` |
| `alertes` | `"<repo_name>\|<type>\|<fenetre_fin ISO>"` | `repo_name`, `type` (`"decollage"` ou `"suspect"`), `fenetre_fin`, `vitesse`, `acceleration`, `forks`, `score_modele` (`null` jusqu'en S4), `regle_version`, `cree_le` | `velocity_job`, `score_stream` | `alertes_app` |
| `scores` | `"<repo_name>"` | `repo_name`, `score` (float), `modele_version`, `temps_logique`, `variables` (dict `f_*`) | `score_stream` | `alertes_app` |

## Compatibilité avec le modèle (`common/features.py`)

Les champs `heure`, `etoiles`, `forks`, `issues`, `pr`, `releases` de la collection `activite_horaire` ont **exactement les mêmes noms** que les colonnes de `gold.fait_activite_horaire` (contrat n°6). Cela permet d'appeler la même fonction `compute_features(hourly, date_creation)` (contrat n°9) à l'entraînement dans Databricks et au scoring en temps réel dans le Codespace.

## Exemple de document `alertes`

```json
{
  "_id": "owner/repo|decollage|2025-08-05T22:00:00Z",
  "repo_name": "owner/repo",
  "type": "decollage",
  "fenetre_fin": "2025-08-05T22:00:00Z",
  "vitesse": 42,
  "acceleration": 17,
  "forks": 8,
  "score_modele": null,
  "regle_version": 1,
  "cree_le": "2025-08-05T22:00:12Z"
}
```
