# Faisabilité : API GitHub Events (jalon J1)

Propriétaire : Selimane (tâche 1.2) · Script : `scripts/mesure_api_events.py`

## Protocole

Deux campagnes de mesure de 30 minutes (`1800` s), sur les pages 1 à 3 (`per_page=100`), avec authentification `GITHUB_TOKEN` et en-tête `If-None-Match` (ETag) :

```bash
python scripts/mesure_api_events.py --duree 1800 --pages 3 --sortie docs/mesure_api_events_matin.csv
python scripts/mesure_api_events.py --duree 1800 --pages 3 --sortie docs/mesure_api_events_soir.csv
```

## Résultats mesurés (pour Salah / cahier des charges)

| Mesure | Session 1 (après-midi, 16h27–16h56 UTC) | Session 2 (nuit, 00h16–00h45 UTC) | Notes |
|---|---|---|---|
| Événements uniques collectés | `7 916` | `7 356` | Sur 30 min (pages 1 à 3) |
| Événements conservés (6 types du contrat) | `3 394` (`42,9 %`) | `3 196` (`43,4 %`) | Avant filtrage `ref_type`/`action` |
| Événements reçus / minute | `263,9` /min | `245,2` /min | Soit ~`15 000`–`15 800` /h (~`350 000`–`380 000` /j) |
| Requêtes consommées (30 min → 1 h) | `81` (`162` /h) | `75` (`150` /h) | ~`3,2 %` du quota horaire de `5 000` req/h |
| Réponses HTTP 304 | `0` | `0` | La page 1 évolue à chaque cycle de `60` s |
| Latence médiane globale (tous types) | `427,13` s (~7,1 min) | `302,80` s (~5,0 min) | |
| Latence 95e centile globale (tous types) | `97 520,86` s (~27,1 h) | `106 273,00` s (~29,5 h) | Biaisée par des événements anciens sur pages 2–3 |
| **Latence `WatchEvent` (médiane / p95)** | **`301,6` s / `304,0` s** | **`300,2` s / `302,7` s** | Quasi constante autour de 5 min |

Fichiers bruts (sans identifiant ni nom de dépôt) : `docs/mesure_api_events_matin.csv` et `docs/mesure_api_events_soir.csv`.

## Observations techniques et impact sur l'architecture

- **Intervalle de polling et quota** : `X-Poll-Interval` retourné par GitHub vaut `60` s. Avec 3 pages par cycle, la consommation est d'environ `150` à `162` requêtes/heure (`< 4 %` du quota de `5 000` req/h). Aucune réponse `304` n'est observée car l'activité publique mondiale renouvelle l'ETag à chaque minute.
- **Échantillonnage** : l'API renvoie au plus ~`245`–`264` événements/minute (~`350 000`–`380 000` /jour) contre ~`3,75` millions/jour observés sur GH Archive le 5 août 2025. Le flux en direct est donc un **échantillon (~10 %)** ; la démonstration et l'entraînement s'appuient sur l'historique GH Archive (`replay_simulator.py`), et les scores temps réel en mode direct seront sous-estimés (limite à documenter dans le rapport).
- **Choix du `WATERMARK` en mode direct (tâche 3.1)** : la médiane et le p95 des `WatchEvent` sont stables à ~`302`–`304` s (~5 minutes), alors que le p95 global (> 27 h) provient d'événements anciens remontés sur les pages 2–3. Un watermark de `15 minutes` à `30 minutes` (`WATERMARK=30 minutes` par défaut) suffit pour absorber la latence de publication des étoiles sans conserver 27 h d'état Spark en mémoire.
- **Schéma après octobre 2025** : `ForkEvent` porte `payload.action = "forked"` (sans impact sur `common/normalize.py`, qui conserve tous les `ForkEvent`).
