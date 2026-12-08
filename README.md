# Observatoire du marché des technologies (GitHub)

Projet fil rouge du module **Big Data & Applications** (ENSIAS, 2026-2027).

> **Question de recherche.** Les signaux d'activité des 48 premières heures d'un dépôt permettent-ils de distinguer un décollage authentique d'une campagne de fausses étoiles, et de prédire sa popularité à 14 jours ?

## Équipe

| Rôle | Membre |
|---|---|
| A : Temps réel (Kafka, Spark Structured Streaming, MongoDB) | Selimane |
| B : Lakehouse et orchestration (Databricks, Delta Lake, Airflow) | Abderrahmane |
| C : Analytics et restitution (ML, MLflow, tableau de bord) | Salah |

## Architecture

Architecture Lambda hybride :
- **couche vitesse** dans le Codespace : API GitHub Events ou rejeu → Kafka → Spark Structured Streaming → MongoDB ;
- **couche lots** dans Databricks Free Edition : GH Archive → Volume → Bronze → Silver → Gold → modèle (MLflow) → tableau de bord AI/BI ;
- **orchestration** par Airflow.

Le détail est dans `docs/cahier_des_charges/` et dans les guides de `docs/guides/`.

## Démarrage rapide

```bash
cp .env.example .env              # puis remplir les valeurs
pip install -r requirements.txt
docker compose up -d              # Kafka, MongoDB (et Airflow à partir de la semaine 3)
pytest                            # les tests du code partagé doivent passer
```

*(Section à compléter au fil des jalons : temps réel par Selimane, lakehouse et orchestration par Abderrahmane, modèle et tableau de bord par Salah.)*

## Organisation

- Suivi : tableau GitHub Projects du dépôt (méthode Data Driven Scrum).
- Un tag Git par jalon : `J0` à `J6`, puis `final`.
- Règles de travail : section 0.17 des guides (branches, pull requests, relectures).

## Sources et licences

- Données : [GH Archive](https://www.gharchive.org/), licence CC-BY 4.0 ; API GitHub Events, selon les conditions d'utilisation de GitHub.
- Les identifiants de comptes sont pseudonymisés dès l'ingestion (loi 09-08).
