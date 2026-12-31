"""
Fichiers filtrés → Kafka à débit réglable (source = replay).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 2.3
Contrat      : docs/guides (section 0, contrats n°1, n°2 et n°3)
"""
import argparse
import gzip
import json
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from config.settings import DATA_FILTERED, KAFKA_BOOTSTRAP, KAFKA_TOPIC


def heures(debut: datetime, fin: datetime):
    h = debut
    while h <= fin:
        yield h
        h += timedelta(hours=1)


def chemin(h: datetime):
    return DATA_FILTERED / f"date={h:%Y-%m-%d}" / f"hour={h:%H}.jsonl.gz"


def lire_ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def produire_evenement(prod: Producer, topic: str, ev: dict) -> None:
    cle = ev["repo_name"].encode("utf-8")
    valeur = json.dumps(ev).encode("utf-8")
    while True:
        try:
            prod.produce(topic, key=cle, value=valeur)
            break
        except BufferError:
            prod.poll(0.1)


def rejouer(debut: datetime, fin: datetime, vitesse: float = 1.0, boucle: bool = False, prod: Producer | None = None) -> int:
    if prod is None:
        prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 20})

    total = 0
    while True:
        t0_reel, t0_evt, n = time.monotonic(), None, 0
        for h in heures(debut, fin):
            f = chemin(h)
            if not f.exists():
                print("absent :", f)
                continue
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for ligne in fh:
                    ligne = ligne.strip()
                    if not ligne:
                        continue
                    ev = json.loads(ligne)
                    ts = lire_ts(ev["created_at"])
                    t0_evt = t0_evt or ts
                    if vitesse > 0:
                        retard = (ts - t0_evt).total_seconds() / vitesse - (time.monotonic() - t0_reel)
                        if retard > 0:
                            time.sleep(retard)
                    ev["source"] = "replay"
                    produire_evenement(prod, KAFKA_TOPIC, ev)
                    n += 1
                    total += 1
                    if n % 10000 == 0:
                        prod.poll(0)
                        print(f"{n} événements rejoués, temps logique {ts:%Y-%m-%d %H:%M}")
        prod.flush()
        print(f"Passe terminée : {n} événements rejoués.")
        if not boucle:
            break
    return total


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--debut", required=True, help="Début (ex: 2025-08-05T00)")
    p.add_argument("--fin", required=True, help="Fin (ex: 2025-08-05T23)")
    p.add_argument("--vitesse", type=float, default=1.0, help="Facteur d'accélération (ex: 100)")
    p.add_argument("--boucle", action="store_true", help="Reboucler indéfiniment")
    a = p.parse_args()

    debut = datetime.strptime(a.debut, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    fin = datetime.strptime(a.fin, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    rejouer(debut, fin, vitesse=a.vitesse, boucle=a.boucle)


if __name__ == "__main__":
    main()
