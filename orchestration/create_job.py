"""
Crée (ou met à jour) le job Databricks observatoire_batch :
01_bronze -> 02_silver -> 03_gold -> 04_quality_checks, notebooks lus depuis GitHub.
Propriétaire : Abderrahmane (Guide_Abderrahmane.md, tâche 3.4)
Usage : python -m orchestration.create_job [--branche main]
"""
import argparse, subprocess
import config.settings  # charge le .env (DATABRICKS_HOST, DATABRICKS_TOKEN)
import config.settings  # charge le .env (DATABRICKS_HOST, DATABRICKS_TOKEN)
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

NOM = "observatoire_batch"
DEPOT = "https://github.com/abderrahmaneboudaoud-coder/observatoire-github"
NOTEBOOKS = ["01_bronze", "02_silver", "03_gold", "04_quality_checks"]


def git(*args):
    return subprocess.run(["git", *args], capture_output=True, text=True, check=True).stdout


def chemins_notebooks():
    """Cherche le chemin de chaque notebook dans toutes les branches distantes."""
    trouves = {}
    for b in git("branch", "-r", "--format=%(refname:short)").split():
        if "/" not in b or b.endswith("/HEAD"):
            continue
        for f in git("ls-tree", "-r", "--name-only", b).splitlines():
            for n in NOTEBOOKS:
                if f == f"{n}.py" or f.endswith(f"/{n}.py"):
                    trouves.setdefault(n, f[:-3])      # chemin relatif, sans .py
    manquants = [n for n in NOTEBOOKS if n not in trouves]
    if manquants:
        raise SystemExit(f"Notebooks introuvables sur GitHub : {manquants}")
    return trouves


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--branche", default="main")
    a = p.parse_args()

    git("fetch", "--all", "--quiet")
    chemins = chemins_notebooks()
    for n in NOTEBOOKS:
        print(f"  {n:20s} -> {chemins[n]}")

    taches, precedente = [], None
    for n in NOTEBOOKS:
        taches.append(jobs.Task(
            task_key=n,
            notebook_task=jobs.NotebookTask(notebook_path=chemins[n], source=jobs.Source.GIT),
            depends_on=[jobs.TaskDependency(task_key=precedente)] if precedente else None))
        precedente = n                                  # pas de cluster : serverless (Free Edition)

    reglages = dict(
        name=NOM,
        git_source=jobs.GitSource(git_url=DEPOT, git_provider=jobs.GitProvider.GIT_HUB,
                                  git_branch=a.branche),
        tasks=taches,
        parameters=[jobs.JobParameterDefinition(name="date", default="2025-08-23"),
                    jobs.JobParameterDefinition(name="test_echec", default="non")],
        max_concurrent_runs=1)                          # jamais deux lancements en même temps (checkpoints)

    w = WorkspaceClient()
    existant = next(iter(w.jobs.list(name=NOM)), None)
    if existant:
        w.jobs.reset(job_id=existant.job_id, new_settings=jobs.JobSettings(**reglages))
        job_id = existant.job_id
        print(f"Job mis à jour (branche {a.branche})")
    else:
        job_id = w.jobs.create(**reglages).job_id
        print(f"Job créé (branche {a.branche})")
    print(f"DATABRICKS_JOB_ID={job_id}")


if __name__ == "__main__":
    main()
