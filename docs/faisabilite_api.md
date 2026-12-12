# Faisabilité : API GitHub Events (jalon J1)

Propriétaire : Selimane (tâche 1.2) · Script : `scripts/mesure_api_events.py`

## Protocole

Lancer deux mesures de 30 minutes à des heures différentes (matin et soir) avec `GITHUB_TOKEN` configuré dans `.env` :

```bash
python scripts/mesure_api_events.py --duree 1800 --pages 3 --sortie docs/mesure_api_events.csv
```

## Résultats à reporter (pour Salah / cahier des charges)

| Mesure | Session 1 (matin) | Session 2 (soir) | Notes |
|---|---|---|---|
| Latence médiane (s) | `[à mesurer]` | `[à mesurer]` | |
| Latence 95e centile (s) | `[à mesurer]` | `[à mesurer]` | Fixe `WATERMARK` en mode direct (tâche 3.1) |
| Événements reçus / minute | `[à mesurer]` | `[à mesurer]` | |
| Requêtes consommées / heure | `[à mesurer]` | `[à mesurer]` | Avec `If-None-Match` (ETag) |
| Réponses HTTP 304 | `[à mesurer]` | `[à mesurer]` | |
| Événements uniques sur pages 1 à 3 | `[à mesurer]` | `[à mesurer]` | |

## Observations techniques préliminaires

- `X-Poll-Interval` renvoyé par l'API : `60` secondes.
- Après le changement d'octobre 2025, `ForkEvent` inclut `payload.action = "forked"` (sans impact sur `common/normalize.py`, qui conserve tous les `ForkEvent`).
- L'API ne retourne qu'un échantillon de l'activité publique : la démonstration s'appuie sur le mode rejeu (`replay_simulator.py`), et les comptages en direct sont sous-estimés (à documenter dans le rapport).
