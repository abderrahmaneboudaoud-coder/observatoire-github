"""
Test d'orchestration n°3 (tâche 3.6) : relancer le job sur la même date ne doit créer aucun doublon.
Usage : python -m tests.test_idempotence [--date 2025-08-23]
"""
import argparse, os, time
from datetime import timedelta

import config.settings  # charge le .env
from config.settings import CATALOG
from databricks.sdk import WorkspaceClient

REQUETES = {
    "silver.events (lignes)":         f"SELECT COUNT(*) FROM {CATALOG}.silver.events",
    "silver.events (event_id uniques)": f"SELECT COUNT(DISTINCT event_id) FROM {CATALOG}.silver.events",
    "gold.fait_activite_horaire":     f"SELECT COUNT(*) FROM {CATALOG}.gold.fait_activite_horaire",
    "gold.dim_depot":                 f"SELECT COUNT(*) FROM {CATALOG}.gold.dim_depot",
}


def compter(w, entrepot):
    res = {}
    for nom, req in REQUETES.items():
        r = w.statement_execution.execute_statement(warehouse_id=entrepot, statement=req, wait_timeout="50s")
        while r.status.state.value in ("PENDING", "RUNNING"):
            time.sleep(5)
            r = w.statement_execution.get_statement(r.statement_id)
        res[nom] = int(r.result.data_array[0][0])
    return res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--date", default="2025-08-23")
    a = p.parse_args()
    w = WorkspaceClient()
    entrepot = next(iter(w.warehouses.list())).id

    avant = compter(w, entrepot)
    print("Comptage avant : OK")
    print(f"Relance du job pour {a.date}…", flush=True)
    run = w.jobs.run_now(job_id=int(os.environ["DATABRICKS_JOB_ID"]),
                         job_parameters={"date": a.date}).result(timeout=timedelta(hours=1))
    print(f"Job : {run.state.result_state}")
    apres = compter(w, entrepot)

    ok = True
    print(f"\n{'Table':36s} {'avant':>12s} {'après':>12s}")
    for nom in REQUETES:
        egal = avant[nom] == apres[nom]
        ok &= egal
        print(f"{nom:36s} {avant[nom]:>12,} {apres[nom]:>12,}  {'OK' if egal else 'DIFFÉRENT'}")
    unique = apres["silver.events (lignes)"] == apres["silver.events (event_id uniques)"]
    print(f"\nAucun doublon d'event_id dans Silver : {'OK' if unique else 'ÉCHEC'}")
    print("RÉSULTAT :", "IDEMPOTENT" if ok and unique else "NON IDEMPOTENT")


if __name__ == "__main__":
    main()
