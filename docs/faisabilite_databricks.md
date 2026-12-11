# Faisabilité : Databricks Free Edition

Résultats de Salah (tâche 1.2) : accès réseau, installation de paquets, envoi vers un Volume, accès des membres au workspace, décision d'architecture.

## 1. Workspace d'équipe (tâche 1.1)

| Point | Résultat (date du test) |
|---|---|
| Workspace d'équipe | workspace de Salah |
| Invitation d'Abderrahmane | à remplir : OK / refusé (message d'erreur) |
| Invitation de Selimane | à remplir : OK / refusé (message d'erreur) |
| Droits sur le catalogue `workspace` | à remplir |
| Dossier Git relié au dépôt | OK (10/12/2026) : jeton GitHub classique (`repo`) ; un jeton fine-grained ne donne pas accès à un dépôt d'un autre propriétaire |
| `00_setup.py` : schémas `raw`, `bronze`, `silver`, `gold`, `ml` et 4 volumes | OK (10/12/2026) : 5 schémas et volumes `raw.gharchive`, `raw.repos_meta`, `raw.checkpoints`, `ml.modeles` |
| `%run ./_config` depuis le dossier Git | OK : `DEBUT, FIN` = `2025-08-04 00:00:00`, `2025-08-23 23:00:00` (le chemin du notebook est bien le répertoire courant en serverless) |

**Solution d'accès retenue :** à remplir.
- Si l'invitation marche : tout le monde travaille dans le workspace de Salah.
- Sinon (solution de repli) : chacun développe dans son propre workspace sur une journée de données, avec le même code depuis Git ; le job final et le tableau de bord tournent dans le workspace de Salah, et Salah partage en privé un jeton avec Abderrahmane pour Airflow.

## 2. Accès réseau et paquets (tâche 1.2)

Sortie de `databricks/99_faisabilite.py` (calcul serverless, 10/12/2026) :

| Test | Résultat |
|---|---|
| `data.gharchive.org` (fichier du 2025-08-05, 12 h) | **Joignable** : statut 200, 0,3 s |
| `pypi.org` | **Joignable** : statut 200, 0,1 s |
| `%pip install lightgbm shap` | **OK** : lightgbm 4.7.0, shap 0.54.1, installés via le proxy de paquets de Databricks |
| `api.github.com/rate_limit` | Serveur joint en 0,2 s, mais statut 404 sur une requête HEAD. GitHub répond aussi 404 à un HEAD sur cette adresse (200 en GET) : à confirmer par un GET (cellule corrigée) |
| Écriture et lecture dans `/Volumes/workspace/raw/gharchive` | **OK** (`dbutils.fs.put` puis `head`) |
| Envoi d'un fichier depuis le Codespace vers le Volume (SDK Databricks) | à tester |

Environnement observé : Python 3.12, numpy 2.3.4, pandas 2.3.3, scikit-learn 1.7.2, processeurs ARM (aarch64).

## 3. Décision d'architecture

- Databricks joint GH Archive et PyPI : le modèle LightGBM et l'analyse SHAP peuvent tourner dans Databricks, comme prévu.
- L'architecture Lambda hybride est **maintenue** : le temps réel (Kafka, Spark Structured Streaming, MongoDB) reste dans le Codespace, car le serverless n'accepte que `availableNow`.
- Le téléchargement filtré de GH Archive reste dans le Codespace (contrôle du filtrage et de la pseudonymisation avant l'envoi dans le Volume, et économie du quota de calcul). Le téléchargement direct depuis Databricks devient une solution de repli possible.
