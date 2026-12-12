"""
Schéma Spark EVENT_SCHEMA de l'événement normalisé (contrat n°1).
Utilisé dans le Codespace ET dans Databricks.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 1.3
Contrat      : docs/guides (section 0, contrat commun)
"""
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

EVENT_SCHEMA = StructType([
    StructField("event_id",   StringType(),  False),
    StructField("event_type", StringType(),  False),
    StructField("created_at", StringType(),  False),
    StructField("repo_id",    LongType(),    True),
    StructField("repo_name",  StringType(),  False),
    StructField("actor_hash", StringType(),  False),
    StructField("is_bot",     BooleanType(), False),
    StructField("action",     StringType(),  True),
    StructField("ref_type",   StringType(),  True),
    StructField("source",     StringType(),  False),
])

CHAMPS = [f.name for f in EVENT_SCHEMA.fields]
