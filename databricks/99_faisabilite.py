# Databricks notebook source
"""
Test d'accès réseau depuis Databricks Free Edition. Le résultat décide de l'architecture
(cahier des charges, section 7) et se reporte dans docs/faisabilite_databricks.md.

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 1.2
Contrat      : docs/guides (section 0, contrat commun)
"""

# COMMAND ----------

import requests, time
tests = {
    "api.github.com":     "https://api.github.com/rate_limit",
    "data.gharchive.org": "https://data.gharchive.org/2025-08-05-12.json.gz",  # une heure de la période d'étude
    "pypi.org":           "https://pypi.org/simple/lightgbm/",
}
for nom, url in tests.items():
    t0 = time.time()
    try:
        # GET en flux (corps non téléchargé) : certains serveurs répondent 404 à un HEAD
        with requests.get(url, timeout=15, stream=True) as r:
            print(f"{nom:20} OK      statut={r.status_code}  {time.time()-t0:.1f}s")
    except Exception as e:
        print(f"{nom:20} BLOQUÉ  {type(e).__name__}")

# COMMAND ----------

# MAGIC %pip install lightgbm shap

# COMMAND ----------

import lightgbm, shap
print("lightgbm", lightgbm.__version__, "| shap", shap.__version__)

# COMMAND ----------

# Écriture et lecture dans un Volume (créé par 00_setup).
# L'envoi depuis le Codespace (SDK Databricks) se teste à part : voir docs/faisabilite_databricks.md.
chemin = "/Volumes/workspace/raw/gharchive/_test_faisabilite.txt"
dbutils.fs.put(chemin, "test", overwrite=True)
print(dbutils.fs.head(chemin))
dbutils.fs.rm(chemin)
