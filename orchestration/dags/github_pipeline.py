"""
DAG de l'observatoire (Abderrahmane, tâche 3.5).
- github_pipeline : quotidien, traite la veille ({{ ds }}).
- github_backfill : rejoue la période d'étude du 2025-08-04 au 2025-08-23, un jour à la fois.
Chaque exécution : contrôle de santé du flux temps réel, puis job Databricks observatoire_batch.
"""
import os, subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

JOB_ID = int(os.environ["DATABRICKS_JOB_ID"])
PROJET = Path("/opt/projet")                      # le dépôt, monté en lecture seule


def sante_flux():
    """Lance healthcheck_stream.py (Selimane) s'il existe ; sinon, signale son absence et continue."""
    scripts = sorted(PROJET.glob("*/healthcheck_stream.py")) + sorted(PROJET.glob("*/*/healthcheck_stream.py"))
    if not scripts:
        print("healthcheck_stream.py absent (pas encore livré) : contrôle du flux ignoré.")
        return
    r = subprocess.run(["python", str(scripts[0])], capture_output=True, text=True, timeout=300)
    print(r.stdout, r.stderr)
    if r.returncode != 0:
        raise RuntimeError(f"Flux temps réel en mauvaise santé (code {r.returncode})")


DEFAUTS = {"owner": "abderrahmane", "retries": 1, "retry_delay": timedelta(minutes=5)}


def construire(dag_id, **options):
    with DAG(dag_id, default_args=DEFAUTS, max_active_runs=1, tags=["observatoire"], **options) as dag:
        sante = PythonOperator(task_id="sante_flux", python_callable=sante_flux)
        lot = DatabricksRunNowOperator(
            task_id="lot_databricks",
            databricks_conn_id="databricks_default",
            job_id=JOB_ID,
            job_parameters={"date": "{{ ds }}", "test_echec": "{{ dag_run.conf.get('test_echec', 'non') }}"},
            wait_for_termination=True,
            polling_period_seconds=30)
        sante >> lot
    return dag


github_pipeline = construire(
    "github_pipeline", schedule="@daily", start_date=datetime(2026, 12, 1), catchup=False,
    description="Traitement quotidien : santé du flux, puis Bronze, Silver, Gold et Qualité")

github_backfill = construire(
    "github_backfill", schedule="@daily", start_date=datetime(2025, 8, 4),
    end_date=datetime(2025, 8, 23), catchup=True,
    description="Rejeu de la période d'étude (4 au 23 août 2025), un jour à la fois")
