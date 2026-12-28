# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from datetime import datetime, timezone

run_ts, resultats = datetime.now(timezone.utc), []

def controle(nom, ok, valeur, detail="", bloquant=True):
    resultats.append((run_ts, nom, "OK" if ok else ("ÉCHEC" if bloquant else "ALERTE"), float(valeur), detail))
    print(f"{'OK    ' if ok else ('ÉCHEC ' if bloquant else 'ALERTE')} {nom} = {valeur} {detail}")

s = spark.table(f"{CATALOG}.silver.events")
n = s.count()

# Unicité (bloquant)
nd = s.select("event_id").distinct().count()
controle("unicite_event_id", n == nd, n - nd, "doublons dans silver.events")

# Pseudonymisation (bloquant)
mauvais = s.where(~F.col("actor_hash").rlike("^[0-9a-f]{64}$")).count()
controle("pseudonymisation", mauvais == 0, mauvais, "actor_hash invalides")

# Champs obligatoires (bloquant)
nuls = s.where(F.col("repo_name").isNull() | F.col("created_at").isNull()).count()
controle("champs_obligatoires", nuls == 0, nuls, "lignes sans repo_name ou created_at")

# Complétude des heures (alerte)
manquantes = (spark.table(f"{CATALOG}.gold.dim_temps").select("heure")
              .join(s.select(F.col("event_hour").alias("heure")).distinct(), "heure", "left_anti").count())
controle("completude_heures", manquantes == 0, manquantes, "heures sans données", bloquant=False)

# Volume horaire anormal (alerte) : détecte des pics comme celui des issues du 8 au 10 août
par_type = s.groupBy("event_hour", "event_type").count()
q = {r["event_type"]: r["med"] for r in par_type.groupBy("event_type")
        .agg(F.percentile_approx("count", 0.5).alias("med")).collect()}
anomalies = par_type.where(F.expr("count > 3 * " + "CASE " +
             " ".join(f"WHEN event_type = '{t}' THEN {m}" for t, m in q.items()) + " END"))
na = anomalies.count()
controle("volume_horaire", na == 0, na, "heures × type au-dessus de 3 fois la médiane", bloquant=False)
display(anomalies.groupBy("event_type").agg(F.count("*").alias("heures_anormales"),
        F.min("event_hour").alias("debut"), F.max("event_hour").alias("fin")))

# Cumul jamais décroissant dans Gold (bloquant)
w = Window.partitionBy("repo_name").orderBy("heure")
decroit = (spark.table(f"{CATALOG}.gold.fait_activite_horaire")
           .withColumn("prec", F.lag("etoiles_cumul").over(w))
           .where(F.col("etoiles_cumul") < F.col("prec")).count())
controle("cumul_monotone", decroit == 0, decroit, "cumuls décroissants")

# Part des robots (information)
controle("part_bots", True, round(100 * s.where("is_bot").count() / n, 2), "% d'événements de robots", bloquant=False)

# COMMAND ----------

(spark.createDataFrame(resultats, "run_ts timestamp, controle string, statut string, valeur double, detail string")
      .write.mode("append").saveAsTable(f"{CATALOG}.gold.qualite_log"))

echecs = [r[1] for r in resultats if r[2] == "ÉCHEC"]
if echecs:
    raise Exception(f"Contrôles de qualité en échec : {echecs}")
print("Tous les contrôles bloquants sont OK.")

# COMMAND ----------

pic = s.where((F.col("event_type") == "IssuesEvent") & F.col("event_date").between("2025-08-08", "2025-08-10"))
print("issues pendant le pic :", pic.count(), "| dépôts :", pic.select("repo_name").distinct().count(),
      "| comptes :", pic.select("actor_hash").distinct().count())
display(pic.groupBy("repo_name").count().orderBy(F.col("count").desc()).limit(10))

# COMMAND ----------



# COMMAND ----------

# Test d'orchestration (tâche 3.6) : simule l'échec d'un contrôle bloquant, sans toucher aux données.
dbutils.widgets.text("test_echec", "non")
if dbutils.widgets.get("test_echec") == "oui":
    raise Exception("Échec simulé d'un contrôle bloquant (test d'orchestration 3.6)")
