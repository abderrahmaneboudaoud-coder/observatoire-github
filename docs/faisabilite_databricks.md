# Faisabilité : Databricks Free Edition

Résultats de Salah (tâche 1.2) : accès réseau, installation de paquets, envoi vers un Volume, accès des membres au workspace, décision d'architecture.

## 1. Workspace d'équipe (tâche 1.1)

| Point | Résultat (date du test) |
|---|---|
| Workspace d'équipe | workspace de Salah |
| Invitation d'Abderrahmane | à remplir : OK / refusé (message d'erreur) |
| Invitation de Selimane | à remplir : OK / refusé (message d'erreur) |
| Droits sur le catalogue `workspace` | à remplir |
| Dossier Git relié au dépôt | à remplir |
| `00_setup.py` : schémas `raw`, `bronze`, `silver`, `gold`, `ml` et 4 volumes | à remplir |

**Solution d'accès retenue :** à remplir.
- Si l'invitation marche : tout le monde travaille dans le workspace de Salah.
- Sinon (solution de repli) : chacun développe dans son propre workspace sur une journée de données, avec le même code depuis Git ; le job final et le tableau de bord tournent dans le workspace de Salah, et Salah partage en privé un jeton avec Abderrahmane pour Airflow.

## 2. Accès réseau et paquets (tâche 1.2)

À remplir avec la sortie de `databricks/99_faisabilite.py`.
