# Databricks notebook source
"""
Création des schémas et des volumes (à lancer une fois, relançable sans risque).

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 1.1
Contrat      : docs/guides (section 0, contrat n°6)
"""

# COMMAND ----------

CATALOG = "workspace"
for schema in ["raw", "bronze", "silver", "gold", "ml"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
for vol in ["raw.gharchive", "raw.repos_meta", "raw.checkpoints", "ml.modeles"]:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{vol}")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# Vérification : les 4 volumes du contrat n°6 existent
volumes = {f"{s}.{r.volume_name}"
           for s in ["raw", "ml"]
           for r in spark.sql(f"SHOW VOLUMES IN {CATALOG}.{s}").collect()}
manquants = {"raw.gharchive", "raw.repos_meta", "raw.checkpoints", "ml.modeles"} - volumes
assert not manquants, f"Volumes manquants : {manquants}"
print("OK : schémas et volumes prêts", sorted(volumes))
