# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql import functions as F, Window

ev = (spark.table(f"{CATALOG}.silver.events").where(~F.col("is_bot"))
      .join(spark.table(f"{CATALOG}.silver.comptes").select("actor_hash", "compte_faible"),
            "actor_hash", "left"))

def compte(t):
    return F.sum(F.when(F.col("event_type") == t, 1).otherwise(0))

base = (ev.groupBy("repo_name", F.col("event_hour").alias("heure"))
        .agg(compte("WatchEvent").alias("etoiles"),
             compte("ForkEvent").alias("forks"),
             compte("IssuesEvent").alias("issues"),
             compte("PullRequestEvent").alias("pr"),
             compte("ReleaseEvent").alias("releases"),
             F.sum(F.when((F.col("event_type") == "WatchEvent") & F.col("compte_faible"), 1)
                    .otherwise(0)).alias("etoiles_comptes_faibles")))


w = Window.partitionBy("repo_name").orderBy(F.col("heure").cast("long"))
fait = (base
    .withColumn("vitesse", F.col("etoiles").cast("double"))
    .withColumn("vitesse_lissee", F.sum("etoiles").over(w.rangeBetween(-7200, 0)) / 3)
    .withColumn("_vl_prec", F.coalesce(F.sum("etoiles").over(w.rangeBetween(-10800, -3600)), F.lit(0)) / 3)
    .withColumn("acceleration", F.col("vitesse_lissee") - F.col("_vl_prec"))
    .withColumn("etoiles_cumul",
                F.sum("etoiles").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
    .withColumn("event_date", F.to_date("heure"))
    .drop("_vl_prec"))

(fait.write.mode("overwrite").option("overwriteSchema", "true")
     .partitionBy("event_date").saveAsTable(f"{CATALOG}.gold.fait_activite_horaire"))
print("gold.fait_activite_horaire à jour.")

# COMMAND ----------

f = spark.table(f"{CATALOG}.gold.fait_activite_horaire")
print("lignes :", f.count(), "| dépôts :", f.select("repo_name").distinct().count())
print("étoiles totales :", f.agg(F.sum("etoiles")).first()[0])
# Les dépôts qui ont le plus accéléré sur une heure
display(f.orderBy(F.col("acceleration").desc()).limit(10))

# COMMAND ----------

# ── dim_depot : date de création, suivi, et enrichissement s'il existe ──
creations = (spark.table(f"{CATALOG}.silver.events")
    .where((F.col("event_type") == "CreateEvent") & (F.col("ref_type") == "repository"))
    .groupBy("repo_name").agg(F.min("created_at").alias("date_creation")))
depots = (spark.table(f"{CATALOG}.silver.events")
    .groupBy("repo_name").agg(F.max("repo_id").alias("repo_id"))
    .join(creations, "repo_name", "left")
    .withColumn("proprietaire", F.split("repo_name", "/")[0])
    .withColumn("suivi", F.coalesce(F.col("date_creation").between(F.lit(DEBUT), F.lit(FIN_CREATION)), F.lit(False))))


META_SCHEMA = ("repo_name string, langage string, topics array<string>, "
               "est_organisation boolean, supprime boolean, enrichi_le timestamp")
META_DIR = f"/Volumes/{CATALOG}/raw/repos_meta/"
fichiers_meta = [f for f in dbutils.fs.ls(META_DIR) if f.name.endswith(".jsonl.gz")]
if fichiers_meta:   # enrichissement disponible (tâche 3.2)
    meta = (spark.read.schema(META_SCHEMA).json(META_DIR)
            .select("repo_name", "langage", "topics", "est_organisation", "supprime", "enrichi_le")
            .dropDuplicates(["repo_name"]))
else:               # pas encore d'enrichissement : colonnes vides, remplies plus tard
    meta = spark.createDataFrame([], META_SCHEMA)
print("fichiers d'enrichissement :", len(fichiers_meta))


(depots.join(meta, "repo_name", "left")
   .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.gold.dim_depot"))

# ── dim_temps : une ligne par heure de la période ──
(spark.sql(f"SELECT explode(sequence(to_timestamp('{DEBUT}'), to_timestamp('{FIN}'), interval 1 hour)) AS heure")
   .withColumn("date", F.to_date("heure"))
   .withColumn("heure_du_jour", F.hour("heure"))
   .withColumn("jour_semaine", F.dayofweek("heure"))
   .withColumn("semaine_iso", F.weekofyear("heure"))
   .write.mode("overwrite").saveAsTable(f"{CATALOG}.gold.dim_temps"))

# ── dim_langage : « inconnu » tant que l'enrichissement n'est pas fait ──
(spark.table(f"{CATALOG}.gold.fait_activite_horaire")
   .join(spark.table(f"{CATALOG}.gold.dim_depot").select("repo_name", "langage"), "repo_name")
   .withColumn("langage", F.coalesce("langage", F.lit("inconnu")))
   .groupBy("langage").agg(F.countDistinct("repo_name").alias("nb_depots"),
                           F.sum("etoiles").alias("etoiles_periode"))
   .write.mode("overwrite").saveAsTable(f"{CATALOG}.gold.dim_langage"))

d = spark.table(f"{CATALOG}.gold.dim_depot")
print("dim_depot :", d.count(), "dépôts | créés dans la période :", d.where("date_creation IS NOT NULL").count(),
      "| suivis (créés du 4 au 8 août) :", d.where("suivi").count())
print("dim_temps :", spark.table(f"{CATALOG}.gold.dim_temps").count(), "heures (480 attendues)")
display(spark.table(f"{CATALOG}.gold.dim_depot").where("repo_name IN ('openai/gpt-oss', 'gabhammer/solana-ultra-fast-pumpfun-raydium-sniper-bot')"))

# COMMAND ----------

top = (spark.table(f"{CATALOG}.gold.fait_activite_horaire")
       .groupBy("repo_name").agg(F.max("acceleration").alias("accel_max"))
       .orderBy(F.col("accel_max").desc()).limit(1000)
       .join(spark.table(f"{CATALOG}.gold.dim_depot").select("repo_name", "date_creation", "repo_id"), "repo_name"))
print("parmi les 1000 dépôts qui accélèrent le plus :")
print("  avec une date de création dans la période :", top.where("date_creation IS NOT NULL").count())
print("  sans date (créés avant, ou privés puis rendus publics) :", top.where("date_creation IS NULL").count())

# COMMAND ----------

display(spark.sql(f"""
  SELECT COUNT(*) AS depots,
         COUNT(langage) AS avec_langage,
         SUM(CASE WHEN supprime THEN 1 ELSE 0 END) AS supprimes,
         SUM(CASE WHEN est_organisation THEN 1 ELSE 0 END) AS organisations
  FROM {CATALOG}.gold.dim_depot
  WHERE supprime IS NOT NULL"""))
display(spark.sql(f"SELECT * FROM {CATALOG}.gold.dim_langage ORDER BY 1 LIMIT 15"))

# COMMAND ----------

display(spark.sql(f"""
  SELECT d.supprime,
         COUNT(DISTINCT f.repo_name) AS depots,
         ROUND(SUM(f.etoiles_comptes_faibles) / SUM(f.etoiles), 3) AS part_comptes_faibles,
         ROUND(SUM(f.forks) / SUM(f.etoiles), 3) AS forks_par_etoile
  FROM {CATALOG}.gold.fait_activite_horaire f
  JOIN {CATALOG}.gold.dim_depot d USING (repo_name)
  WHERE d.supprime IS NOT NULL
  GROUP BY d.supprime"""))

# COMMAND ----------

display(spark.sql(f"""
  WITH par_depot AS (
    SELECT f.repo_name, d.supprime,
           SUM(f.etoiles_comptes_faibles) / SUM(f.etoiles) AS part_faibles,
           SUM(f.forks) / SUM(f.etoiles) AS forks_etoile
    FROM {CATALOG}.gold.fait_activite_horaire f
    JOIN {CATALOG}.gold.dim_depot d USING (repo_name)
    WHERE d.supprime IS NOT NULL
    GROUP BY f.repo_name, d.supprime
    HAVING SUM(f.etoiles) >= 50)
  SELECT supprime,
         COUNT(*) AS depots,
         ROUND(PERCENTILE(part_faibles, 0.5), 3) AS mediane_faibles,
         ROUND(PERCENTILE(forks_etoile, 0.5), 3) AS mediane_forks,
         SUM(CASE WHEN part_faibles >= 0.8 AND forks_etoile < 0.02 THEN 1 ELSE 0 END) AS profil_suspect
  FROM par_depot GROUP BY supprime"""))

# COMMAND ----------


