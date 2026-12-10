# Databricks notebook source
"""
Configuration commune, chargée par %run ./_config en tête de tous les notebooks.

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 1.1
Contrat      : docs/guides (section 0, contrats n°4 et n°6)
"""

# COMMAND ----------

import os, sys, yaml

# Les notebooks sont dans databricks/ : la racine du dépôt est le dossier parent
RACINE = os.path.abspath(os.path.join(os.getcwd(), ".."))
_periode = os.path.join(RACINE, "config", "periode.yaml")
assert os.path.exists(_periode), (
    f"{_periode} introuvable : ouvre ce notebook depuis le dossier Git du dépôt (Workspace → Git folder)")
if RACINE not in sys.path:
    sys.path.append(RACINE)

with open(_periode, encoding="utf-8") as f:
    PERIODE = yaml.safe_load(f)

def _ts(s):   # "2026-11-01T00:00:00Z" -> "2026-11-01 00:00:00"
    return s.replace("T", " ").replace("Z", "")

CATALOG = "workspace"
DEBUT, FIN, FIN_CREATION = _ts(PERIODE["debut"]), _ts(PERIODE["fin"]), _ts(PERIODE["fin_creation"])
spark.conf.set("spark.sql.session.timeZone", "UTC")
