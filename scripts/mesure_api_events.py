"""
Mesure la latence, le débit et la consommation de quota de l'API GitHub Events (J1).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 1.2
Contrat      : docs/guides (section 0, contrat commun)
"""
import argparse
import csv
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
import os
import requests

RACINE = Path(__file__).resolve().parents[1]
load_dotenv(RACINE / ".env")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")

URL = "https://api.github.com/events"


def construire_headers(token: str) -> dict:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def main(duree_s: int = 1800, pages_max: int = 1, sortie_csv: str = "docs/mesure_api_events.csv"):
    headers = construire_headers(GITHUB_TOKEN)
    etag, vus, lignes, n_304, n_req = None, set(), [], 0, 0
    fin = time.time() + duree_s

    while time.time() < fin:
        h = dict(headers)
        if etag:
            h["If-None-Match"] = etag
        r = requests.get(URL, headers=h, params={"per_page": 100, "page": 1}, timeout=30)
        n_req += 1
        recu = datetime.now(timezone.utc)

        if r.status_code == 304:
            n_304 += 1
        elif r.ok:
            etag = r.headers.get("ETag")
            reponses = [r.json()]
            for p in range(2, pages_max + 1):
                rp = requests.get(URL, headers=headers, params={"per_page": 100, "page": p}, timeout=30)
                n_req += 1
                if rp.ok:
                    reponses.append(rp.json())
            for page_evts in reponses:
                for e in page_evts:
                    eid = str(e["id"])
                    if eid in vus:
                        continue
                    vus.add(eid)
                    cree = datetime.fromisoformat(e["created_at"].replace("Z", "+00:00"))
                    lignes.append([
                        eid,
                        e["type"],
                        e["created_at"],
                        recu.isoformat(),
                        round((recu - cree).total_seconds(), 3),
                    ])

        print(
            f"{recu:%H:%M:%S} statut={r.status_code} "
            f"restant={r.headers.get('X-RateLimit-Remaining')} nouveaux={len(vus)}"
        )
        attente = int(r.headers.get("X-Poll-Interval", 60))
        restant = fin - time.time()
        if restant <= 0:
            break
        time.sleep(min(attente, restant))

    csv_path = RACINE / sortie_csv
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows([["id", "type", "created_at", "recu_le", "latence_s"], *lignes])

    if lignes:
        lat = sorted(l[4] for l in lignes)
        p95_idx = min(int(0.95 * len(lat)), len(lat) - 1)
        print("événements :", len(lignes), "| par minute :", round(len(lignes) / (duree_s / 60), 1))
        print("latence médiane (s) :", round(statistics.median(lat), 2), "| p95 (s) :", round(lat[p95_idx], 2))
    else:
        print("aucun événement collecté")
    print("requêtes :", n_req, "| réponses 304 :", n_304)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--duree", type=int, default=1800, help="Durée de la mesure en secondes (défaut: 1800)")
    parser.add_argument("--pages", type=int, default=1, help="Nombre de pages par cycle (1 à 3)")
    parser.add_argument("--sortie", default="docs/mesure_api_events.csv")
    args = parser.parse_args()
    main(duree_s=args.duree, pages_max=args.pages, sortie_csv=args.sortie)
