"""
Télécharge GH Archive heure par heure, filtre et normalise (contrat n°1),
puis écrit les fichiers du contrat n°3 : data/filtered/date=AAAA-MM-JJ/hour=HH.jsonl.gz

Propriétaire : Abderrahmane (Guide_Abderrahmane.md, tâche 2.1)
Usage (depuis la racine du dépôt) :
    python -m ingestion.download_gharchive --debut 2025-08-05T00 --fin 2025-08-05T23
"""
import argparse
import gzip
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

import requests

from common.normalize import normalize
from config.settings import DATA_FILTERED


def url(h):
    # Sur GH Archive, l'heure n'a pas de zéro initial : 2025-08-05-0.json.gz
    return f"https://data.gharchive.org/{h:%Y-%m-%d}-{h.hour}.json.gz"


def cible(h):
    return DATA_FILTERED / f"date={h:%Y-%m-%d}" / f"hour={h:%H}.jsonl.gz"


def telecharger_heure(h, essais=4):
    """Retourne (heure, statut, nombre d'événements conservés). Idempotent."""
    dest = cible(h)
    if dest.exists():
        return h, "déjà présent", 0
    for k in range(essais):
        try:
            with requests.get(url(h), stream=True, timeout=120) as r:
                if r.status_code == 404:
                    return h, "absent sur GH Archive", 0
                r.raise_for_status()
                gz = gzip.GzipFile(fileobj=r.raw)
                garder = []
                for ligne in io.TextIOWrapper(gz, encoding="utf-8", errors="replace"):
                    try:
                        ev = normalize(json.loads(ligne), "archive")
                    except (json.JSONDecodeError, KeyError, TypeError):
                        continue
                    if ev:
                        garder.append(ev)
            garder.sort(key=lambda e: e["created_at"])
            dest.parent.mkdir(parents=True, exist_ok=True)
            tmp = dest.with_name(dest.name + ".tmp")
            with gzip.open(tmp, "wt", encoding="utf-8") as f:
                for ev in garder:
                    f.write(json.dumps(ev) + "\n")
            os.replace(tmp, dest)  # écriture atomique : un fichier présent est complet
            return h, "ok", len(garder)
        except (requests.RequestException, OSError, EOFError) as e:
            attente = 5 * 2 ** k
            print(f"{h:%Y-%m-%d %H}h  erreur ({type(e).__name__}), nouvel essai dans {attente} s", flush=True)
            time.sleep(attente)
    return h, "ÉCHEC", 0


def heures(debut, fin):
    h = debut
    while h <= fin:
        yield h
        h += timedelta(hours=1)


def lire_heure(s):
    return datetime.strptime(s, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)


def main():
    p = argparse.ArgumentParser(description="Téléchargement filtré de GH Archive")
    p.add_argument("--debut", required=True, help="première heure, ex. 2025-08-04T00")
    p.add_argument("--fin", required=True, help="dernière heure, ex. 2025-08-23T23")
    p.add_argument("--paralleles", type=int, default=4)
    a = p.parse_args()

    liste = list(heures(lire_heure(a.debut), lire_heure(a.fin)))
    t0, total, echecs = time.time(), 0, []
    with ThreadPoolExecutor(a.paralleles) as ex:
        futs = [ex.submit(telecharger_heure, h) for h in liste]
        for i, fut in enumerate(as_completed(futs), 1):
            h, statut, n = fut.result()
            total += n
            if statut == "ÉCHEC":
                echecs.append(h)
            print(f"[{i}/{len(liste)}] {h:%Y-%m-%d %H}h  {statut}  {n} événements", flush=True)

    duree = (time.time() - t0) / 60
    print(f"\nTerminé en {duree:.1f} min : {total} événements conservés, {len(echecs)} échec(s).")
    if echecs:
        print("Heures en échec (relancer la même commande) :", ", ".join(f"{h:%Y-%m-%dT%H}" for h in echecs))


if __name__ == "__main__":
    main()
