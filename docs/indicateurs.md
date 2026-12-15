# Indicateurs

Pour chaque question métier (QM1 à QM5) : indicateur, table Gold, idée de requête (Salah, tâche 1.3).

Règles communes (contrat n°5) : robots exclus (`is_bot = false`), dates en UTC, noms de dépôts en minuscules.
Noms de tables et de colonnes : `docs/interfaces/tables_delta.md` (version 0).

## Vue d'ensemble

| Question métier | Indicateur | Grain | Table(s) | Page du tableau de bord |
|---|---|---|---|---|
| QM1 Technologies montantes | Étoiles et forks par langage, progression d'une semaine à l'autre | langage, semaine | `fait_activite_horaire`, `dim_depot` | Marché |
| QM2 Dépôts qui décollent | Vitesse, vitesse lissée, accélération | dépôt, heure | `fait_activite_horaire` | Décollages |
| QM3 Croissance suspecte | Part des étoiles venant de comptes faibles, dépôt supprimé | dépôt (48 h) | `fait_activite_horaire`, `dim_depot` | Suspects |
| QM4 Futurs dépôts du haut du classement | Score de décollage (probabilité d'être dans les 10 % les plus étoilés à 14 jours) | dépôt | `ml.predictions`, `dim_depot` | Décollages |
| QM5 Part des robots | Événements émis par des robots / total | jour | `silver.events` | Marché |

## Définitions (contrat n°5)

| Indicateur | Définition |
|---|---|
| `vitesse(h)` | étoiles reçues pendant l'heure `h` |
| `vitesse_lissee(h)` | `(vitesse(h) + vitesse(h−1) + vitesse(h−2)) / 3`, heure sans événement = 0 |
| `acceleration(h)` | `vitesse_lissee(h) − vitesse_lissee(h−1)` |
| `etoiles_cumul(h)` | étoiles depuis le début de la période jusqu'à `h` incluse |
| Compte faible | `actor_hash` avec au plus 2 événements sur toute la période (`silver.comptes.compte_faible`) |
| Part de comptes faibles | `etoiles_comptes_faibles / etoiles` sur les 48 premières heures du dépôt |
| Progression d'un langage | `(etoiles(semaine) − etoiles(semaine − 1)) / etoiles(semaine − 1)` |
| Part des robots | `événements is_bot / événements` par jour |
| Score de décollage | sortie du modèle LightGBM (`ml.predictions.score`) |

La version temps réel (alertes MongoDB) utilise une fenêtre glissante d'une heure, pas de 15 minutes, sans lissage : voir le contrat n°5.

## QM1 : quels langages gagnent le plus d'étoiles et de forks, en valeur et en progression ?

```sql
WITH s AS (
  SELECT COALESCE(d.langage, 'inconnu') AS langage,
         date_trunc('week', f.heure)    AS semaine,
         SUM(f.etoiles) AS etoiles, SUM(f.forks) AS forks
  FROM workspace.gold.fait_activite_horaire f
  JOIN workspace.gold.dim_depot d USING (repo_name)
  GROUP BY ALL)
SELECT langage, semaine, etoiles, forks,
       (etoiles - LAG(etoiles) OVER (PARTITION BY langage ORDER BY semaine))
         / NULLIF(LAG(etoiles) OVER (PARTITION BY langage ORDER BY semaine), 0) AS progression
FROM s ORDER BY semaine DESC, etoiles DESC;
```

Limite : le langage et les topics viennent de l'enrichissement, limité aux dépôts signalés ou du top (périmètre réduit) ; les autres sont `inconnu`.

## QM2 : quels dépôts récents sont en train de décoller ?

```sql
SELECT f.repo_name, d.langage,
       MAX(f.acceleration) AS accel_max, SUM(f.etoiles) AS etoiles_24h
FROM workspace.gold.fait_activite_horaire f
JOIN workspace.gold.dim_depot d USING (repo_name)
WHERE f.heure >= (SELECT MAX(heure) FROM workspace.gold.fait_activite_horaire) - INTERVAL 24 HOURS
GROUP BY ALL
HAVING accel_max > 0
ORDER BY accel_max DESC LIMIT 25;
```

## QM3 : quels dépôts présentent une croissance suspecte ?

```sql
SELECT d.repo_name, d.supprime,
       SUM(f.etoiles)                                           AS etoiles_48h,
       SUM(f.etoiles_comptes_faibles) / NULLIF(SUM(f.etoiles), 0) AS part_comptes_faibles
FROM workspace.gold.dim_depot d
JOIN workspace.gold.fait_activite_horaire f USING (repo_name)
WHERE d.suivi AND f.heure < date_trunc('hour', d.date_creation) + INTERVAL 48 HOURS
GROUP BY ALL
HAVING etoiles_48h >= 20 AND part_comptes_faibles >= 0.5
ORDER BY etoiles_48h DESC;
```

Seuils provisoires (20 étoiles, 50 %) : calibrés en S3 avec `config/alertes.yaml`.

## QM4 : quels dépôts récents seront dans le haut du classement à 14 jours ?

```sql
SELECT p.repo_name, d.langage, p.score, p.y_top
FROM workspace.ml.predictions p
JOIN workspace.gold.dim_depot d USING (repo_name)
WHERE p.jeu = 'test'
ORDER BY p.score DESC LIMIT 50;
```

Cible : `y_top = 1` si le dépôt est dans les 10 % les plus étoilés à 14 jours (`config/ml.yaml`, `quantile_top: 0.90`).

## QM5 : quelle part de l'activité provient de robots ?

```sql
SELECT event_date, AVG(CAST(is_bot AS INT)) AS part_bots, COUNT(*) AS evenements
FROM workspace.silver.events
GROUP BY event_date ORDER BY event_date;
```
