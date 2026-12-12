"""
API GitHub Events → Kafka (source = live).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 2.2
Contrat      : docs/guides (section 0, contrats n°1 et n°2)
"""
import argparse
import json
import logging
import time
from collections import OrderedDict

import requests
from confluent_kafka import Producer

from common.normalize import normalize
from config.settings import GITHUB_TOKEN, KAFKA_BOOTSTRAP, KAFKA_TOPIC

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
URL = "https://api.github.com/events"


def construire_headers(token: str) -> dict:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


class MemoireIds:
    """Mémoire bornée des identifiants déjà publiés."""

    def __init__(self, taille: int = 20000):
        self.taille = taille
        self.ids = OrderedDict()

    def deja_vu(self, event_id: str) -> bool:
        if event_id in self.ids:
            return True
        self.ids[event_id] = None
        if len(self.ids) > self.taille:
            self.ids.popitem(last=False)
        return False


def attendre_quota(r: requests.Response) -> None:
    reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
    pause = max(reset - time.time(), 5)
    logging.warning("Quota épuisé, pause de %.0f s", pause)
    time.sleep(pause)


def produire_evenement(prod: Producer, topic: str, ev: dict) -> None:
    cle = ev["repo_name"].encode("utf-8")
    valeur = json.dumps(ev).encode("utf-8")
    while True:
        try:
            prod.produce(topic, key=cle, value=valeur)
            break
        except BufferError:
            prod.poll(0.1)


def executer_cycle(prod: Producer, headers: dict, memoire: MemoireIds, etag: str | None, stats: dict):
    """Exécute un cycle d'interrogation (pages 1 à 3) et retourne (nouvel_etag, pause_s, quota_restant)."""
    h = dict(headers)
    if etag:
        h["If-None-Match"] = etag

    r = requests.get(URL, headers=h, params={"per_page": 100, "page": 1}, timeout=30)
    if r.status_code in (403, 429) and r.headers.get("X-RateLimit-Remaining") == "0":
        attendre_quota(r)
        return etag, 0, "0"

    pages = []
    quota_restant = r.headers.get("X-RateLimit-Remaining")
    if r.status_code == 200:
        etag = r.headers.get("ETag")
        pages.append(r.json())
        for p in (2, 3):
            rp = requests.get(URL, headers=headers, params={"per_page": 100, "page": p}, timeout=30)
            quota_restant = rp.headers.get("X-RateLimit-Remaining", quota_restant)
            if rp.status_code in (403, 429) and rp.headers.get("X-RateLimit-Remaining") == "0":
                attendre_quota(rp)
                break
            if rp.status_code == 200:
                pages.append(rp.json())
    elif r.status_code != 304:
        r.raise_for_status()

    for evts in pages:
        for raw in evts:
            stats["recus"] += 1
            if memoire.deja_vu(str(raw["id"])):
                continue
            ev = normalize(raw, "live")
            if ev is None:
                stats["jetes"] += 1
                continue
            produire_evenement(prod, KAFKA_TOPIC, ev)
            stats["publies"] += 1

    prod.flush(10)
    pause = int(r.headers.get("X-Poll-Interval", 60))
    return etag, pause, quota_restant


def main(max_cycles: int = 0) -> None:
    if not GITHUB_TOKEN:
        logging.warning("GITHUB_TOKEN absent : limite à 60 requêtes/heure (renseigner .env)")

    headers = construire_headers(GITHUB_TOKEN)
    prod = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "linger.ms": 50,
        "enable.idempotence": True,
    })
    memoire, etag, attente_err = MemoireIds(), None, 2
    stats = {"recus": 0, "publies": 0, "jetes": 0}
    cycles = 0

    try:
        while max_cycles == 0 or cycles < max_cycles:
            try:
                etag, pause, quota = executer_cycle(prod, headers, memoire, etag, stats)
                cycles += 1
                logging.info("%s | quota restant %s", stats, quota)
                attente_err = 2
                if max_cycles == 0 or cycles < max_cycles:
                    time.sleep(pause)
            except requests.RequestException as e:
                logging.error("Erreur réseau : %s, nouvel essai dans %s s", e, attente_err)
                time.sleep(attente_err)
                attente_err = min(attente_err * 2, 300)
    except KeyboardInterrupt:
        logging.info("Arrêt demandé, flush Kafka...")
    finally:
        prod.flush(10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-cycles", type=int, default=0, help="Nombre maximal de cycles (0 = infini)")
    args = parser.parse_args()
    main(max_cycles=args.max_cycles)
