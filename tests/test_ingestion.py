"""
Tests unitaires de la couche d'ingestion S2 (producer, replay_simulator, verifier_topic).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâches 2.2 à 2.4
"""
import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from common.normalize import normalize
from common.schema import CHAMPS
from ingestion import producer, replay_simulator
from scripts.verifier_topic import valider_message

FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "events_bruts.json"


class FauxProducer:
    """Producteur Kafka en mémoire pour les tests sans broker."""

    def __init__(self):
        self.messages = []
        self.flushed = False

    def produce(self, topic, key=None, value=None):
        self.messages.append((topic, key, value))

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=10):
        self.flushed = True
        return 0


class FausseReponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload or []
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_memoire_ids_bornee():
    mem = producer.MemoireIds(taille=2)
    assert mem.deja_vu("1") is False
    assert mem.deja_vu("1") is True
    assert mem.deja_vu("2") is False
    assert mem.deja_vu("3") is False  # évince "1"
    assert mem.deja_vu("1") is False


def test_producer_executer_cycle_et_dedoublonnage(monkeypatch):
    bruts = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    appels = []

    def faux_get(url, headers=None, params=None, timeout=30):
        appels.append((params.get("page"), headers.get("If-None-Match")))
        if params.get("page") == 1:
            return FausseReponse(
                200,
                payload=bruts,
                headers={"ETag": '"etag-1"', "X-RateLimit-Remaining": "4999", "X-Poll-Interval": "60"},
            )
        return FausseReponse(200, payload=[], headers={"X-RateLimit-Remaining": "4998"})

    monkeypatch.setattr(producer.requests, "get", faux_get)

    prod = FauxProducer()
    mem = producer.MemoireIds()
    stats = {"recus": 0, "publies": 0, "jetes": 0}

    etag, pause, quota = producer.executer_cycle(prod, {"Accept": "application/json"}, mem, None, stats)
    assert etag == '"etag-1"'
    assert pause == 60
    assert quota == "4998"
    # 10 fixtures : 7 conservées (6 types + 1 bot IssuesEvent opened), 3 rejetées (PushEvent, branch, closed)
    assert stats["recus"] == 10
    assert stats["publies"] == 7
    assert stats["jetes"] == 3
    assert prod.flushed is True

    # Chaque message produit doit passer valider_message avec source == "live"
    for _, key, val in prod.messages:
        ev = valider_message(key, val)
        assert ev["source"] == "live"
        assert list(ev.keys()) == CHAMPS

    # 2e cycle en 304 : ETag envoyé, aucun nouvel événement publié
    def faux_get_304(url, headers=None, params=None, timeout=30):
        appels.append((params.get("page"), headers.get("If-None-Match")))
        return FausseReponse(304, headers={"X-RateLimit-Remaining": "4998", "X-Poll-Interval": "60"})

    monkeypatch.setattr(producer.requests, "get", faux_get_304)
    prod2 = FauxProducer()
    etag2, _, _ = producer.executer_cycle(prod2, {"Accept": "application/json"}, mem, etag, stats)
    assert etag2 == '"etag-1"'
    assert appels[-1] == (1, '"etag-1"')
    assert len(prod2.messages) == 0


def test_replay_simulator_et_valider_message(tmp_path, monkeypatch):
    monkeypatch.setattr(replay_simulator, "DATA_FILTERED", tmp_path)

    bruts = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    normalises = [ev for raw in bruts if (ev := normalize(raw, "archive")) is not None]
    normalises.sort(key=lambda e: e["created_at"])

    dossier = tmp_path / "date=2025-08-05"
    dossier.mkdir(parents=True)
    fichier = dossier / "hour=12.jsonl.gz"
    with gzip.open(fichier, "wt", encoding="utf-8") as fh:
        for ev in normalises:
            fh.write(json.dumps(ev) + "\n")

    prod = FauxProducer()
    h = datetime(2025, 8, 5, 12, tzinfo=timezone.utc)
    n = replay_simulator.rejouer(h, h, vitesse=100000.0, boucle=False, prod=prod)

    assert n == len(normalises)
    assert prod.flushed is True
    for _, key, val in prod.messages:
        ev = valider_message(key, val)
        assert ev["source"] == "replay"
        assert list(ev.keys()) == CHAMPS


def test_valider_message_rejette_cle_differente():
    bruts = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    ev = normalize(bruts[0], "live")
    with pytest.raises(ValueError, match="Clé Kafka"):
        valider_message(b"autre/depot", json.dumps(ev).encode("utf-8"))
