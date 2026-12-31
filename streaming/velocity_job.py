"""
Spark Structured Streaming : vitesse, accélération, alertes MongoDB.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 3.1
Contrat      : docs/guides (section 0, contrats n°5, n°7 et n°8)
"""
import os
from datetime import datetime, timedelta, timezone

# Important : PySpark convertit les timestamps au fuseau du processus Python lors du collect()
os.environ.setdefault("TZ", "UTC")

from pymongo import MongoClient, UpdateOne

from common.schema import EVENT_SCHEMA
from config.settings import (
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    MONGO_DB,
    MONGO_URI,
    WATERMARK,
    charger_yaml,
)


def iso(dt: datetime) -> str:
    """Formate un datetime en ISO 8601 UTC (AAAA-MM-JJTHH:MM:SSZ)."""
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_naive_ou_aware(dt: datetime) -> datetime:
    """Assure un datetime UTC explicite pour les comparaisons et écritures MongoDB."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def mongo():
    """Retourne la base MongoDB configurée."""
    return MongoClient(MONGO_URI)[MONGO_DB]


def ecrire_horaire_lignes(lignes, db=None, maintenant: datetime | None = None) -> int:
    """Écrit/met à jour les agrégats horaires dans MongoDB (collection activite_horaire)."""
    if not lignes:
        return 0
    if db is None:
        db = mongo()
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)

    ops = []
    for r in lignes:
        heure = utc_naive_ou_aware(r["heure"])
        ops.append(
            UpdateOne(
                {"_id": f"{r['repo_name']}|{iso(heure)}"},
                {
                    "$set": {
                        "repo_name": r["repo_name"],
                        "heure": heure,
                        "etoiles": int(r["etoiles"]),
                        "forks": int(r["forks"]),
                        "issues": int(r["issues"]),
                        "pr": int(r["pr"]),
                        "releases": int(r["releases"]),
                        "maj_le": maintenant,
                    }
                },
                upsert=True,
            )
        )
    db.activite_horaire.bulk_write(ops, ordered=False)
    return len(ops)


def traiter_glissant_lignes(lignes, cfg: dict, db=None, maintenant: datetime | None = None) -> tuple[int, int]:
    """Calcule vitesse, accélération et alertes (decollage, suspect) puis écrit dans MongoDB."""
    if not lignes:
        return 0, 0
    if db is None:
        db = mongo()
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)

    d, s = cfg["decollage"], cfg["suspect"]
    lignes_triees = sorted(lignes, key=lambda r: utc_naive_ou_aware(r["fenetre_fin"]))

    cles = set()
    for r in lignes_triees:
        fin = utc_naive_ou_aware(r["fenetre_fin"])
        cles.add(f"{r['repo_name']}|{iso(fin - timedelta(hours=1))}")
        cles.add(f"{r['repo_name']}|{iso(fin - timedelta(minutes=15))}")

    prec = {x["_id"]: x for x in db.vitesse_glissante.find({"_id": {"$in": list(cles)}})}
    ops_v, ops_a = [], []

    for r in lignes_triees:
        repo = r["repo_name"]
        fin = utc_naive_ou_aware(r["fenetre_fin"])
        cle = f"{repo}|{iso(fin)}"

        v = int(r["etoiles"])
        forks = int(r["forks"])
        autres = int(r["issues"]) + int(r["pr"])
        v_1h = int(prec.get(f"{repo}|{iso(fin - timedelta(hours=1))}", {}).get("vitesse", 0))
        a = v - v_1h

        cond = v >= d["vitesse_min"] and a > d["acceleration_min"]
        cond_prec = bool(prec.get(f"{repo}|{iso(fin - timedelta(minutes=15))}", {}).get("cond_decollage", False))

        doc = {
            "repo_name": repo,
            "fenetre_fin": fin,
            "vitesse": v,
            "acceleration": a,
            "forks": forks,
            "autres": autres,
            "cond_decollage": cond,
        }
        prec[cle] = doc
        ops_v.append(UpdateOne({"_id": cle}, {"$set": doc}, upsert=True))

        alertes = []
        if cond and (d["fenetres_consecutives"] <= 1 or cond_prec):
            alertes.append("decollage")
        if (
            a >= s["acceleration_min"]
            and forks / max(v, 1) <= s["ratio_forks_max"]
            and (not s["sans_autre_activite"] or autres == 0)
        ):
            alertes.append("suspect")

        for type_alerte in alertes:
            ops_a.append(
                UpdateOne(
                    {"_id": f"{repo}|{type_alerte}|{iso(fin)}"},
                    {
                        "$set": {
                            "repo_name": repo,
                            "type": type_alerte,
                            "fenetre_fin": fin,
                            "vitesse": v,
                            "acceleration": a,
                            "forks": forks,
                            "regle_version": cfg["version"],
                        },
                        "$setOnInsert": {
                            "cree_le": maintenant,
                            "score_modele": None,
                        },
                    },
                    upsert=True,
                )
            )

    db.vitesse_glissante.bulk_write(ops_v, ordered=False)
    if ops_a:
        db.alertes.bulk_write(ops_a, ordered=False)
    return len(ops_v), len(ops_a)


def ecrire_creations_lignes(lignes, db=None, maintenant: datetime | None = None) -> int:
    """Enregistre les créations de dépôts dans MongoDB (collection depots)."""
    if not lignes:
        return 0
    if db is None:
        db = mongo()
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)

    ops = [
        UpdateOne(
            {"_id": r["repo_name"]},
            {
                "$min": {"date_creation": utc_naive_ou_aware(r["event_ts"])},
                "$set": {"repo_name": r["repo_name"], "vu_le": maintenant},
            },
            upsert=True,
        )
        for r in lignes
    ]
    db.depots.bulk_write(ops, ordered=False)
    return len(ops)


def main():
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("velocity_job")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
    ev = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .where(~F.col("is_bot"))
        .withColumn("event_ts", F.to_timestamp("created_at"))
        .where(F.col("event_ts").isNotNull())
    )

    def compte(type_):
        return F.sum(F.when(F.col("event_type") == type_, 1).otherwise(0))

    compteurs = [
        compte("WatchEvent").alias("etoiles"),
        compte("ForkEvent").alias("forks"),
        compte("IssuesEvent").alias("issues"),
        compte("PullRequestEvent").alias("pr"),
        compte("ReleaseEvent").alias("releases"),
    ]

    def ecrire_horaire(df, batch_id):
        rows = df.select(
            "repo_name",
            F.col("w.start").alias("heure"),
            "etoiles",
            "forks",
            "issues",
            "pr",
            "releases",
        ).collect()
        ecrire_horaire_lignes([r.asDict() for r in rows])

    def traiter_glissant(df, batch_id):
        cfg = charger_yaml("alertes.yaml")  # relu à chaque lot : seuils modifiables à chaud
        rows = df.select(
            "repo_name",
            F.col("w.end").alias("fenetre_fin"),
            "etoiles",
            "forks",
            "issues",
            "pr",
        ).collect()
        traiter_glissant_lignes([r.asDict() for r in rows], cfg)

    def ecrire_creations(df, batch_id):
        rows = df.select("repo_name", "event_ts").collect()
        ecrire_creations_lignes([r.asDict() for r in rows])

    q1 = (
        ev.withWatermark("event_ts", WATERMARK)
        .groupBy(F.window("event_ts", "1 hour").alias("w"), "repo_name")
        .agg(*compteurs)
        .writeStream.outputMode("update")
        .foreachBatch(ecrire_horaire)
        .option("checkpointLocation", "checkpoints/horaire")
        .trigger(processingTime="1 minute")
        .start()
    )

    q2 = (
        ev.withWatermark("event_ts", WATERMARK)
        .groupBy(F.window("event_ts", "1 hour", "15 minutes").alias("w"), "repo_name")
        .agg(*compteurs)
        .writeStream.outputMode("update")
        .foreachBatch(traiter_glissant)
        .option("checkpointLocation", "checkpoints/glissante")
        .trigger(processingTime="1 minute")
        .start()
    )

    q3 = (
        ev.where(F.col("event_type") == "CreateEvent")
        .writeStream.foreachBatch(ecrire_creations)
        .option("checkpointLocation", "checkpoints/creations")
        .trigger(processingTime="1 minute")
        .start()
    )

    _ = (q1, q2, q3)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
