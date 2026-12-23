"""
Envoie les fichiers filtrés (contrat n°3) dans le Volume Databricks, en gardant le même chemin :
data/filtered/date=…/hour=….jsonl.gz  →  /Volumes/workspace/raw/gharchive/date=…/hour=….jsonl.gz

Propriétaire : Abderrahmane (Guide_Abderrahmane.md, tâche 2.2)
Usage (depuis la racine du dépôt) :
    python -m ingestion.upload_volume                                   # tous les fichiers pas encore envoyés
    python -m ingestion.upload_volume --motif "date=2025-08-05/hour=12.jsonl.gz"   # un seul fichier
"""
import argparse
import time

from databricks.sdk import WorkspaceClient

from config.settings import CATALOG, DATA_FILTERED

VOLUME = f"/Volumes/{CATALOG}/raw/gharchive"
MANIFESTE = DATA_FILTERED / "_envoyes.txt"


def main(motif="date=*/hour=*.jsonl.gz"):
    w = WorkspaceClient()  # lit DATABRICKS_HOST et DATABRICKS_TOKEN (chargés par config.settings)
    deja = set(MANIFESTE.read_text().split()) if MANIFESTE.exists() else set()
    fichiers = sorted(DATA_FILTERED.glob(motif))   # seuls les fichiers complets existent (écriture atomique)
    a_envoyer = [f for f in fichiers if f.relative_to(DATA_FILTERED).as_posix() not in deja]
    print(f"{len(fichiers)} fichier(s) trouvé(s), {len(a_envoyer)} à envoyer", flush=True)

    t0, octets = time.time(), 0
    with open(MANIFESTE, "a") as m:
        for i, f in enumerate(a_envoyer, 1):
            rel = f.relative_to(DATA_FILTERED).as_posix()
            with open(f, "rb") as fh:
                w.files.upload(f"{VOLUME}/{rel}", fh, overwrite=True)   # renvoi sans danger
            m.write(rel + "\n")
            m.flush()
            octets += f.stat().st_size
            print(f"[{i}/{len(a_envoyer)}] envoyé : {rel}", flush=True)
    print(f"Terminé : {len(a_envoyer)} fichier(s), {octets / 1e6:.1f} Mo en {time.time() - t0:.0f} s")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Envoi des fichiers filtrés vers le Volume Databricks")
    p.add_argument("--motif", default="date=*/hour=*.jsonl.gz")
    main(p.parse_args().motif)
