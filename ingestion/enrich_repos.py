"""
Enrichit les dépôts les plus étoilés de la période avec l'API GitHub Repos :
langage, sujets, type de propriétaire, dépôt supprimé (404).
Écrit data/repos_meta/repos_meta_AAAAMMJJ.jsonl.gz puis l'envoie dans /Volumes/workspace/raw/repos_meta/.

Propriétaire : Abderrahmane (Guide_Abderrahmane.md, tâche 3.2)
Usage (depuis la racine du dépôt) :
    python -m ingestion.enrich_repos --top 20          # test
    python -m ingestion.enrich_repos --top 2000        # vrai lancement (reprend où il s'était arrêté)
"""
import argparse, gzip, json, time
from collections import Counter
from datetime import datetime, timezone

import requests
from databricks.sdk import WorkspaceClient

from config.settings import CATALOG, DATA_FILTERED, GITHUB_TOKEN, RACINE

DOSSIER = RACINE / "data" / "repos_meta"
CACHE = DOSSIER / "_cache.jsonl"          # une ligne par dépôt déjà interrogé : permet la reprise
EXEMPLES = ["openai/gpt-oss", "gabhammer/solana-ultra-fast-pumpfun-raydium-sniper-bot",
            "oursources/worldofpixels-server"]
HEADERS = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
if GITHUB_TOKEN:
    HEADERS["Authorization"] = f"Bearer {GITHUB_TOKEN}"


def maintenant():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def top_depots(n):
    """Compte les étoiles hors robots dans les fichiers filtrés (contrat n°3)."""
    etoiles = Counter()
    fichiers = sorted(DATA_FILTERED.glob("date=*/hour=*.jsonl.gz"))
    for i, f in enumerate(fichiers, 1):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for ligne in fh:
                ev = json.loads(ligne)
                if ev["event_type"] == "WatchEvent" and not ev["is_bot"]:
                    etoiles[ev["repo_name"]] += 1
        if i % 48 == 0:
            print(f"  comptage : {i}/{len(fichiers)} fichiers", flush=True)
    return [r for r, _ in etoiles.most_common(n)]


def top_depots_databricks(n_etoiles, n_accel=500):
    """Dépôts à enrichir, pris dans la couche Gold : les plus étoilés et ceux qui ont le plus accéléré."""
    w = WorkspaceClient()
    entrepot = next(iter(w.warehouses.list())).id
    req = f"""
      SELECT repo_name FROM (
        SELECT repo_name FROM {CATALOG}.gold.fait_activite_horaire
        GROUP BY repo_name ORDER BY SUM(etoiles) DESC LIMIT {n_etoiles})
      UNION
      SELECT repo_name FROM (
        SELECT repo_name FROM {CATALOG}.gold.fait_activite_horaire
        GROUP BY repo_name ORDER BY MAX(acceleration) DESC LIMIT {n_accel})"""
    res = w.statement_execution.execute_statement(warehouse_id=entrepot, statement=req, wait_timeout="50s")
    while res.status.state.value in ("PENDING", "RUNNING"):   # l'entrepôt SQL peut mettre un peu de temps à démarrer
        time.sleep(5)
        res = w.statement_execution.get_statement(res.statement_id)
    if res.status.state.value != "SUCCEEDED":
        raise RuntimeError(f"Requête SQL en échec : {res.status}")
    return [ligne[0] for ligne in (res.result.data_array or [])]


def interroger(nom):
    """Retourne le dict d'enrichissement du contrat, en gérant le quota et les erreurs."""
    for essai in range(4):
        try:
            r = requests.get(f"https://api.github.com/repos/{nom}", headers=HEADERS, timeout=30)
        except requests.RequestException:
            time.sleep(5 * 2 ** essai)
            continue
        reste = int(r.headers.get("X-RateLimit-Remaining", "1"))
        if r.status_code in (403, 429) and reste == 0:
            pause = max(int(r.headers.get("X-RateLimit-Reset", time.time() + 60)) - time.time(), 5)
            print(f"  quota épuisé, pause de {pause:.0f} s", flush=True)
            time.sleep(pause)
            continue
        base = {"repo_name": nom, "enrichi_le": maintenant()}
        if r.status_code in (404, 451):          # supprimé, rendu privé ou bloqué
            return {**base, "langage": None, "topics": None, "est_organisation": None, "supprime": True}
        if r.ok:
            d = r.json()
            return {**base, "langage": d.get("language"), "topics": d.get("topics") or [],
                    "est_organisation": (d.get("owner") or {}).get("type") == "Organization",
                    "supprime": False, "date_creation_api": d.get("created_at"),
                    "etoiles_total_api": d.get("stargazers_count")}
        time.sleep(5 * 2 ** essai)
    return None


def main():
    p = argparse.ArgumentParser(description="Enrichissement des dépôts via l'API GitHub Repos")
    p.add_argument("--top", type=int, default=2000)
    a = p.parse_args()
    DOSSIER.mkdir(parents=True, exist_ok=True)

    print("1/3 Liste des dépôts depuis la couche Gold (Databricks)…", flush=True)
    liste = list(dict.fromkeys(top_depots_databricks(a.top) + EXEMPLES))

    deja = {}
    if CACHE.exists():
        for l in CACHE.read_text(encoding="utf-8").splitlines():
            d = json.loads(l); deja[d["repo_name"]] = d
    a_faire = [r for r in liste if r not in deja]
    print(f"2/3 Interrogation de l'API : {len(liste)} dépôts, {len(a_faire)} à faire", flush=True)

    with open(CACHE, "a", encoding="utf-8") as c:
        for i, nom in enumerate(a_faire, 1):
            res = interroger(nom)
            if res:
                c.write(json.dumps(res) + "\n"); c.flush(); deja[nom] = res
            if i % 50 == 0:
                print(f"  {i}/{len(a_faire)}", flush=True)
            time.sleep(0.8)                       # reste bien sous le quota de 5 000 requêtes par heure

    sortie = DOSSIER / f"repos_meta_{datetime.now(timezone.utc):%Y%m%d}.jsonl.gz"
    lignes = [deja[r] for r in liste if r in deja]
    with gzip.open(sortie, "wt", encoding="utf-8") as f:
        for d in lignes:
            f.write(json.dumps(d) + "\n")
    print(f"3/3 Envoi de {sortie.name} ({len(lignes)} dépôts, dont {sum(d['supprime'] for d in lignes)} supprimés)", flush=True)
    with open(sortie, "rb") as fh:
        WorkspaceClient().files.upload(f"/Volumes/{CATALOG}/raw/repos_meta/{sortie.name}", fh, overwrite=True)
    print("Terminé.")


if __name__ == "__main__":
    main()
