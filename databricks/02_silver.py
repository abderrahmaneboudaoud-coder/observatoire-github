# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

dbutils.widgets.text("date", "")              
date_param = dbutils.widgets.get("date")

bronze = spark.table(f"{CATALOG}.bronze.events")
if date_param:                                 #
    bronze = bronze.where(F.col("event_date").between(F.date_sub(F.lit(date_param), 1), F.lit(date_param)))

w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").desc())
nouveaux = (bronze
    .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")      
    .withColumn("created_at", F.to_timestamp("created_at"))
    .withColumn("event_hour", F.date_trunc("hour", "created_at"))
    .where(F.col("repo_name").isNotNull() & F.col("created_at").isNotNull())
    .select("event_id", "event_type", "created_at", "event_date", "event_hour", "repo_id",
            "repo_name", "actor_hash", "is_bot", "action", "ref_type", "source"))

CIBLE = f"{CATALOG}.silver.events"
if not spark.catalog.tableExists(CIBLE):
    nouveaux.write.partitionBy("event_date").saveAsTable(CIBLE)
else:
    (DeltaTable.forName(spark, CIBLE).alias("s")
       .merge(nouveaux.alias("n"), "s.event_id = n.event_id AND s.event_date = n.event_date")
       .whenNotMatchedInsertAll()
       .execute())
print("silver.events à jour.")

# COMMAND ----------

comptes = (spark.table(CIBLE).where(~F.col("is_bot"))
    .groupBy("actor_hash")
    .agg(F.count("*").alias("nb_evenements"),
         F.min("created_at").alias("premier_vu"),
         F.max("created_at").alias("dernier_vu"))
    .withColumn("compte_faible", F.col("nb_evenements") <= 2))
comptes.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.comptes")

s = spark.table(CIBLE)
print("silver.events :", s.count(), "lignes,", s.select("event_id").distinct().count(), "event_id distincts")
print("silver.comptes:", spark.table(f"{CATALOG}.silver.comptes").count(), "comptes")
print("comptes faibles:", spark.table(f"{CATALOG}.silver.comptes").where("compte_faible").count())
print("robots :", s.where("is_bot").count())

# COMMAND ----------

s = spark.table(f"{CATALOG}.silver.events")
print("heures présentes :", s.select("event_hour").distinct().count(), "/ 480")
print("dates :", s.select("event_date").distinct().count(), "/ 20")
print("actor_hash invalides :", s.where(~F.col("actor_hash").rlike("^[0-9a-f]{64}$")).count())
print("part des robots :", round(100 * s.where("is_bot").count() / s.count(), 1), "%")

# COMMAND ----------


