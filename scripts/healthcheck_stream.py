"""
Contrôle de santé du flux temps réel (Kafka + MongoDB).
Appelé par le DAG Airflow (`orchestration/dags/github_pipeline.py`) sans argument.
Code 0 si le streaming est vivant, 1 sinon.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 3.3 & Note_Selimane_S3.md
Contrat      : docs/guides (section 0, contrat commun)
"""
import os
import socket
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pymongo import MongoClient


def charger_env_si_absent() -> None:
    """Charge .env à la racine du projet avec la stdlib (sans dépendre de python-dotenv)."""
    env_path = Path(__file__).resolve().parents[1] / ".env"
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def verifier_kafka_tcp(bootstrap: str, timeout_s: float = 5.0) -> tuple[bool, str]:
    """Vérifie qu'au moins un broker Kafka répond en TCP."""
    hotes = [h.strip() for h in bootstrap.split(",") if h.strip()]
    erreurs = []
    for hote in hotes:
        host, _, port_str = hote.partition(":")
        port = int(port_str or "9092")
        try:
            with socket.create_connection((host, port), timeout=timeout_s):
                return True, f"{host}:{port}"
        except OSError as exc:
            erreurs.append(f"{host}:{port} ({exc})")
    return False, "; ".join(erreurs) or "aucun broker configuré"


def verifier_mongo(mongo_uri: str, mongo_db: str, max_age_min: int = 10, maintenant: datetime | None = None) -> tuple[bool, str]:
    """Vérifie que MongoDB répond et que activite_horaire a été mise à jour récemment."""
    if maintenant is None:
        maintenant = datetime.now(timezone.utc)
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")
        db = client[mongo_db]
        dernier = db.activite_horaire.find_one(sort=[("maj_le", -1)])
        if dernier is None or not dernier.get("maj_le"):
            return False, "aucun document dans activite_horaire"

        maj_le = dernier["maj_le"]
        if maj_le.tzinfo is None:
            maj_le = maj_le.replace(tzinfo=timezone.utc)
        age = maintenant - maj_le
        if age > timedelta(minutes=max_age_min):
            age_min = int(age.total_seconds() // 60)
            return False, f"streaming inactif depuis {age_min} min (seuil {max_age_min} min)"

        nb_docs = db.activite_horaire.count_documents({})
        age_sec = max(int(age.total_seconds()), 0)
        return True, f"{nb_docs} fenêtres horaires en base, dernière mise à jour il y a {age_sec} s"
    except Exception as exc:
        return False, f"erreur MongoDB ({exc})"
    finally:
        client.close()


def executer_healthcheck() -> tuple[bool, str]:
    """Exécute les vérifications Kafka + MongoDB et retourne (ok, message)."""
    charger_env_si_absent()
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    mongo_uri = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_db = os.getenv("MONGO_DB", "observatoire")
    max_age_min = int(os.getenv("HEALTHCHECK_MAX_AGE_MIN", "10"))

    kafka_ok, kafka_msg = verifier_kafka_tcp(kafka_bootstrap)
    if not kafka_ok:
        return False, f"KO : Kafka injoignable ({kafka_msg})"

    mongo_ok, mongo_msg = verifier_mongo(mongo_uri, mongo_db, max_age_min=max_age_min)
    if not mongo_ok:
        return False, f"KO : {mongo_msg} (Kafka OK sur {kafka_msg})"

    return True, f"OK : Kafka {kafka_msg} joignable ; {mongo_msg}"


def main() -> int:
    ok, msg = executer_healthcheck()
    print(msg)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
