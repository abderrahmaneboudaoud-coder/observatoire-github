# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./_config

# COMMAND ----------

# Bronze : Auto Loader lit les nouveaux fichiers du Volume et les ajoute à bronze.events
from pyspark.sql import functions as F
from common.schema import EVENT_SCHEMA

SOURCE = f"/Volumes/{CATALOG}/raw/gharchive/"
CHECKPOINT = f"/Volumes/{CATALOG}/raw/checkpoints/bronze"
CIBLE = f"{CATALOG}.bronze.events"

(spark.readStream.format("cloudFiles")
   .option("cloudFiles.format", "json")
   .option("cloudFiles.schemaLocation", CHECKPOINT + "_schema")
   .schema(EVENT_SCHEMA)                              # schéma imposé (contrat n°1), pas d'inférence
   .load(SOURCE)
   .withColumn("ingest_file", F.col("_metadata.file_path"))
   .withColumn("ingest_ts", F.current_timestamp())
   .withColumn("event_date", F.to_date(F.to_timestamp("created_at")))
   .select(*[f.name for f in EVENT_SCHEMA.fields], "ingest_file", "ingest_ts", "event_date")
   .writeStream
   .option("checkpointLocation", CHECKPOINT)
   .partitionBy("event_date")
   .trigger(availableNow=True)                        # seul déclencheur accepté en serverless
   .toTable(CIBLE)
   .awaitTermination())

print("Bronze à jour.")

# COMMAND ----------

df = spark.table(f"{CATALOG}.bronze.events")
print("lignes :", df.count())
display(df.groupBy("event_date", "event_type").count().orderBy("event_date", "event_type"))
display(df.limit(3))
