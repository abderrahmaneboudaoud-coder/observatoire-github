"""
Vérifie que les messages Kafka respectent le contrat n°1 et le contrat n°2.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 2.4
Contrat      : docs/guides (section 0, contrats n°1 et n°2)
"""
import argparse
import json
import re
import sys
from collections import Counter
from datetime import datetime

from confluent_kafka import Consumer

from common.normalize import TYPES_CONSERVES
from common.schema import CHAMPS
from config.settings import KAFKA_BOOTSTRAP, KAFKA_TOPIC

HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
SOURCES_VALIDES = {"live", "archive", "replay"}


def valider_message(cle_bytes: bytes | None, valeur_bytes: bytes) -> dict:
    """Valide un message Kafka brut selon les contrats n°1 et n°2. Lève ValueError si invalide."""
    try:
        ev = json.loads(valeur_bytes.decode("utf-8"))
    except Exception as exc:
        raise ValueError(f"JSON UTF-8 invalide : {exc}") from exc

    if not isinstance(ev, dict):
        raise ValueError("Le message JSON n'est pas un objet")

    if list(ev.keys()) != CHAMPS:
        raise ValueError(f"Champs attendus {CHAMPS}, reçus {list(ev.keys())}")

    if not isinstance(ev["event_id"], str) or not ev["event_id"]:
        raise ValueError("event_id invalide")
    if ev["event_type"] not in TYPES_CONSERVES:
        raise ValueError(f"event_type inconnu : {ev['event_type']}")

    try:
        datetime.fromisoformat(ev["created_at"].replace("Z", "+00:00"))
    except Exception as exc:
        raise ValueError(f"created_at invalide : {ev['created_at']}") from exc

    repo_id = ev["repo_id"]
    if repo_id is not None and (isinstance(repo_id, bool) or not isinstance(repo_id, int)):
        raise ValueError(f"repo_id invalide : {repo_id!r}")

    repo_name = ev["repo_name"]
    if not isinstance(repo_name, str) or "/" not in repo_name or repo_name != repo_name.lower():
        raise ValueError(f"repo_name invalide : {repo_name!r}")

    if not isinstance(ev["actor_hash"], str) or not HEX64_RE.match(ev["actor_hash"]):
        raise ValueError(f"actor_hash invalide : {ev['actor_hash']!r}")

    if not isinstance(ev["is_bot"], bool):
        raise ValueError(f"is_bot doit être booléen : {ev['is_bot']!r}")

    if ev["action"] is not None and not isinstance(ev["action"], str):
        raise ValueError("action invalide")
    if ev["ref_type"] is not None and not isinstance(ev["ref_type"], str):
        raise ValueError("ref_type invalide")
    if ev["source"] not in SOURCES_VALIDES:
        raise ValueError(f"source invalide : {ev['source']!r}")

    if cle_bytes is None:
        raise ValueError("Clé Kafka absente")
    cle = cle_bytes.decode("utf-8")
    if cle != repo_name:
        raise ValueError(f"Clé Kafka {cle!r} != repo_name {repo_name!r}")

    return ev


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--nombre", type=int, default=1000, help="Nombre de messages à vérifier (défaut: 1000)")
    p.add_argument("--source", choices=["live", "replay"], default=None, help="Filtrer sur une source précise")
    p.add_argument("--depuis-debut", action="store_true", help="Lire depuis le début du topic (earliest)")
    p.add_argument("--timeout", type=int, default=30, help="Arrêt si aucun message pendant N secondes")
    a = p.parse_args()

    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"verifier-topic-{int(datetime.now().timestamp())}",
        "auto.offset.reset": "earliest" if a.depuis_debut else "latest",
        "enable.auto.commit": False,
    }
    cons = Consumer(conf)
    cons.subscribe([KAFKA_TOPIC])

    lus, valides, erreurs = 0, 0, 0
    par_source, par_type = Counter(), Counter()
    sans_msg = 0

    try:
        while valides < a.nombre:
            msg = cons.poll(1.0)
            if msg is None:
                sans_msg += 1
                if sans_msg >= a.timeout:
                    break
                continue
            sans_msg = 0
            if msg.error():
                print(f"Erreur Kafka : {msg.error()}", file=sys.stderr)
                erreurs += 1
                continue
            lus += 1
            try:
                ev = valider_message(msg.key(), msg.value())
            except ValueError as e:
                print(f"Message invalide (#{lus}) : {e}", file=sys.stderr)
                erreurs += 1
                continue

            if a.source and ev["source"] != a.source:
                continue
            valides += 1
            par_source[ev["source"]] += 1
            par_type[ev["event_type"]] += 1
    finally:
        cons.close()

    print(f"Messages lus={lus} | conformes={valides} | erreurs={erreurs}")
    print("Par source :", dict(par_source))
    print("Par type   :", dict(par_type))

    if erreurs > 0 or valides == 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
