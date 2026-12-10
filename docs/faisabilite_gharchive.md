# Faisabilité : GH Archive (jalon J1)

## Constat : forte baisse du volume depuis octobre 2025

Le 7 octobre 2025, GitHub a modifié l'API Events (contenus allégés, disponibilité quasi immédiate).
Depuis, GH Archive ne capte plus qu'une petite partie de l'activité publique.

| Heure (12 h UTC) | Événements | Étoiles (WatchEvent) | Taille compressée |
|---|---|---|---|
| 2025-08-05 | 168 639 | 5 296 | 92 Mo |
| 2025-10-14 | 1 776 | 51 | 0,4 Mo |
| 2026-12-01 | 7 499 | 149 | 3,6 Mo |

Journée complète du 2026-11-03 : 105 654 événements, 6 202 étoiles (voir mesure_gharchive_2026-11-03.md).
Journée complète du 2025-08-05 : voir mesure_gharchive_2025-08-05.md.

## Champs utilisés par le contrat n°1

`payload.action` et `payload.ref_type` sont présents avant et après le changement.
Seule différence : `ForkEvent` porte `action = "forked"` depuis le changement (absent avant) ; sans effet, tous les forks sont conservés.

## Décision proposée

Période d'étude : **du 2025-08-04 au 2025-08-23** (20 jours, avant les premiers tests de GitHub du 8 septembre 2025).
- Historique complet et volumineux, adapté à la question de recherche.
- Le flux en direct (API actuelle) reste un échantillon : la démo se fait en mode rejeu,
  et les scores en direct sont sous-estimés (limite à documenter dans le rapport).

## Mesure d'une journée complète de la période retenue (5 août 2025)

| Journée complète | 2025-08-05 | 2026-11-03 | Rapport |
|---|---|---|---|
| Événements | 3 753 576 | 105 654 | × 36 |
| Étoiles (WatchEvent) | 136 260 | 6 202 | × 22 |
| Forks (ForkEvent) | 32 320 | 1 158 | × 28 |
| Taille compressée | 2,0 Go | 97 Mo | × 21 |
| Taille décompressée | 14,7 Go | 461 Mo | × 32 |

Détail par type : mesure_gharchive_2025-08-05.md.

## Volumétrie estimée de la période (20 jours)

- À télécharger : environ 40 Go compressés (300 Go décompressés), filtrés à la volée.
- Après filtrage (contrat n°1) : environ 12 % des événements, soit environ 9 millions d'événements
  et environ 1 Go de fichiers filtrés (estimation ; mesure exacte avec `--normalize` quand normalize sera fusionné).

## Disponibilité de la période

Les 480 fichiers horaires du 4 au 23 août 2025 sont tous disponibles sur GH Archive (vérifié le 10 décembre 2026).
