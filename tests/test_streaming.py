"""
Tests unitaires de la couche temps réel S3 (velocity_job, init_mongo, healthcheck_stream).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâches 3.1 à 3.3
"""
from datetime import datetime, timedelta, timezone

from config.settings import charger_yaml
from scripts import healthcheck_stream, init_mongo
from streaming import velocity_job


class FausseCollection:
    """Simule une collection MongoDB avec support de UpdateOne ($set, $setOnInsert, $min)."""

    def __init__(self):
        self.docs = {}
        self.indexes = []

    def create_index(self, keys):
        self.indexes.append(keys)
        return "_".join(f"{k}_{d}" for k, d in keys)

    def find(self, filtre=None):
        if not filtre:
            return list(self.docs.values())
        ids = set((filtre.get("_id") or {}).get("$in") or [])
        return [d for _id, d in self.docs.items() if _id in ids]

    def find_one(self, sort=None):
        if not self.docs:
            return None
        items = list(self.docs.values())
        if sort:
            champ, direction = sort[0]
            items.sort(key=lambda d: d.get(champ), reverse=(direction == -1))
        return items[0]

    def count_documents(self, filtre):
        return len(self.docs)

    def bulk_write(self, ops, ordered=False):
        for op in ops:
            _id = op._filter["_id"]
            update = op._doc
            existe = _id in self.docs
            doc = dict(self.docs.get(_id, {"_id": _id}))
            if "$set" in update:
                doc.update(update["$set"])
            if "$setOnInsert" in update and not existe:
                doc.update(update["$setOnInsert"])
            if "$min" in update:
                for k, v in update["$min"].items():
                    if k not in doc or v < doc[k]:
                        doc[k] = v
            self.docs[_id] = doc


class FausseBD:
    def __init__(self):
        self.activite_horaire = FausseCollection()
        self.vitesse_glissante = FausseCollection()
        self.depots = FausseCollection()
        self.alertes = FausseCollection()


def test_ecrire_horaire_et_idempotence():
    db = FausseBD()
    t = datetime(2025, 8, 5, 14, 0, tzinfo=timezone.utc)
    lignes = [
        {"repo_name": "org/repo", "heure": t, "etoiles": 15, "forks": 2, "issues": 1, "pr": 0, "releases": 0}
    ]
    velocity_job.ecrire_horaire_lignes(lignes, db=db, maintenant=t)
    velocity_job.ecrire_horaire_lignes(lignes, db=db, maintenant=t + timedelta(minutes=1))

    assert len(db.activite_horaire.docs) == 1
    doc = db.activite_horaire.docs["org/repo|2025-08-05T14:00:00Z"]
    assert doc["etoiles"] == 15
    assert doc["maj_le"] == t + timedelta(minutes=1)


def test_traiter_glissant_decollage_suspect_et_idempotence():
    db = FausseBD()
    cfg = charger_yaml("alertes.yaml")  # version 2 calibrée par Salah
    t0 = datetime(2025, 8, 5, 14, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(minutes=15)
    t_creation = datetime(2025, 8, 5, 14, 5, tzinfo=timezone.utc)

    # Deux fenêtres consécutives >= 12 étoiles avec accélération > 0 -> alerte decollage à t1
    # Pour suspect : org/bot-star a accel >= 20, forks/v <= 0.02 et issues+pr == 0
    lignes = [
        {"repo_name": "org/bon-projet", "fenetre_fin": t0, "etoiles": 14, "forks": 3, "issues": 2, "pr": 1},
        {"repo_name": "org/bon-projet", "fenetre_fin": t1, "etoiles": 18, "forks": 4, "issues": 2, "pr": 1},
        {"repo_name": "org/bot-star", "fenetre_fin": t0, "etoiles": 25, "forks": 0, "issues": 0, "pr": 0},
    ]
    velocity_job.traiter_glissant_lignes(lignes, cfg, db=db, maintenant=t_creation)

    assert "org/bon-projet|decollage|2025-08-05T14:00:00Z" not in db.alertes.docs
    assert "org/bon-projet|decollage|2025-08-05T14:15:00Z" in db.alertes.docs
    assert "org/bot-star|suspect|2025-08-05T14:00:00Z" in db.alertes.docs
    assert "org/bon-projet|suspect|2025-08-05T14:00:00Z" not in db.alertes.docs

    alerte_dec = db.alertes.docs["org/bon-projet|decollage|2025-08-05T14:15:00Z"]
    assert alerte_dec["score_modele"] is None
    assert alerte_dec["regle_version"] == cfg["version"]
    assert alerte_dec["cree_le"] == t_creation

    # Relancer le même lot ne duplique aucune alerte et conserve cree_le
    velocity_job.traiter_glissant_lignes(lignes, cfg, db=db, maintenant=t_creation + timedelta(minutes=5))
    assert len(db.alertes.docs) == 2
    assert db.alertes.docs["org/bon-projet|decollage|2025-08-05T14:15:00Z"]["cree_le"] == t_creation


def test_ecrire_creations_garde_min_date():
    db = FausseBD()
    t1 = datetime(2025, 8, 5, 10, 0, tzinfo=timezone.utc)
    t2 = datetime(2025, 8, 5, 12, 0, tzinfo=timezone.utc)

    velocity_job.ecrire_creations_lignes([{"repo_name": "org/a", "event_ts": t2}], db=db, maintenant=t2)
    velocity_job.ecrire_creations_lignes([{"repo_name": "org/a", "event_ts": t1}], db=db, maintenant=t2)
    assert db.depots.docs["org/a"]["date_creation"] == t1


def test_init_mongo_cree_les_4_index():
    db = FausseBD()
    noms = init_mongo.creer_index(db)
    assert len(noms) == 4
    assert db.alertes.indexes == [[("fenetre_fin", -1)]]
    assert db.activite_horaire.indexes == [[("repo_name", 1), ("heure", 1)]]
    assert db.vitesse_glissante.indexes == [[("repo_name", 1), ("fenetre_fin", 1)]]
    assert db.depots.indexes == [[("date_creation", 1)]]


def test_healthcheck_stream_etats(monkeypatch):
    maintenant = datetime(2026, 12, 29, 0, 30, tzinfo=timezone.utc)
    db = FausseBD()

    class FauxClient:
        def __init__(self, *args, **kwargs):
            self.admin = self

        def command(self, name):
            return {"ok": 1}

        def __getitem__(self, name):
            return db

        def close(self):
            pass

    monkeypatch.setattr(healthcheck_stream, "MongoClient", FauxClient)
    monkeypatch.setattr(healthcheck_stream, "verifier_kafka_tcp", lambda *a, **kw: (True, "localhost:9092"))

    # Cas 1 : base vide -> KO
    ok, msg = healthcheck_stream.executer_healthcheck()
    assert ok is False
    assert "aucun document" in msg

    # Cas 2 : document trop ancien (> 10 min) -> KO
    db.activite_horaire.docs["x"] = {"maj_le": datetime.now(timezone.utc) - timedelta(minutes=15)}
    ok, msg = healthcheck_stream.executer_healthcheck()
    assert ok is False
    assert "inactif" in msg

    # Cas 3 : document récent + Kafka OK -> OK
    db.activite_horaire.docs["x"] = {"maj_le": datetime.now(timezone.utc) - timedelta(seconds=30)}
    ok, msg = healthcheck_stream.executer_healthcheck()
    assert ok is True
    assert msg.startswith("OK :")

    # Cas 4 : Kafka injoignable -> KO
    monkeypatch.setattr(healthcheck_stream, "verifier_kafka_tcp", lambda *a, **kw: (False, "localhost:9092"))
    ok, msg = healthcheck_stream.executer_healthcheck()
    assert ok is False
    assert "Kafka injoignable" in msg
