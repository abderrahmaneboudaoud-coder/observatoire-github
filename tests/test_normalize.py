"""
Tests de common/normalize.py et common/schema.py.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 1.3
Contrat      : docs/guides (section 0, contrat n°1)
"""
import json
import re
from pathlib import Path

from common.normalize import BOTS_CONNUS, est_bot, normalize, pseudonymiser
from common.schema import CHAMPS, EVENT_SCHEMA

FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "events_bruts.json"


def _charger_fixtures():
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _par_condition(events, event_type, **payload_match):
    for ev in events:
        if ev.get("type") != event_type:
            continue
        pl = ev.get("payload") or {}
        if all(pl.get(k) == v for k, v in payload_match.items()):
            return ev
    raise AssertionError(f"Fixture introuvable pour {event_type} {payload_match}")


def test_six_types_conserves_et_ordre_champs():
    fixtures = _charger_fixtures()
    attendus = [
        ("WatchEvent", {}),
        ("ForkEvent", {}),
        ("CreateEvent", {"ref_type": "repository"}),
        ("IssuesEvent", {"action": "opened"}),
        ("PullRequestEvent", {"action": "opened"}),
        ("ReleaseEvent", {"action": "published"}),
    ]
    for ev_type, match in attendus:
        raw = _par_condition(fixtures, ev_type, **match)
        res = normalize(raw, "live")
        assert res is not None, f"{ev_type} aurait dû être conservé"
        assert list(res.keys()) == CHAMPS
        assert len(res) == len(EVENT_SCHEMA.fields)
        assert res["event_type"] == ev_type
        assert res["source"] == "live"
        if ev_type == "CreateEvent":
            assert res["ref_type"] == "repository"
        else:
            assert res["ref_type"] is None


def test_evenements_rejetes():
    fixtures = _charger_fixtures()
    push = _par_condition(fixtures, "PushEvent")
    create_branch = _par_condition(fixtures, "CreateEvent", ref_type="branch")
    issue_closed = _par_condition(fixtures, "IssuesEvent", action="closed")
    issue_opened = _par_condition(fixtures, "IssuesEvent", action="opened")

    assert normalize(push, "live") is None
    assert normalize(create_branch, "archive") is None
    assert normalize(issue_closed, "live") is None
    assert normalize(issue_opened, "live") is not None


def test_release_non_published_et_pr_closed_rejetes():
    fixtures = _charger_fixtures()
    pr = dict(_par_condition(fixtures, "PullRequestEvent", action="opened"))
    pr["payload"] = {"action": "closed"}
    rel = dict(_par_condition(fixtures, "ReleaseEvent", action="published"))
    rel["payload"] = {"action": "created"}

    assert normalize(pr, "live") is None
    assert normalize(rel, "live") is None


def test_repo_name_en_minuscules():
    fixtures = _charger_fixtures()
    raw = dict(_par_condition(fixtures, "WatchEvent"))
    raw["repo"] = {"id": 42, "name": "MonOrg/MonDepot-Test"}
    res = normalize(raw, "archive")
    assert res is not None
    assert res["repo_name"] == "monorg/mondepot-test"


def test_pseudonymisation_sha256_et_determinisme():
    fixtures = _charger_fixtures()
    raw = dict(_par_condition(fixtures, "WatchEvent"))
    raw["actor"] = {"id": 1, "login": "AliceExample"}
    res = normalize(raw, "live")
    assert res is not None

    h = res["actor_hash"]
    assert len(h) == 64
    assert re.fullmatch(r"[0-9a-f]{64}", h) is not None
    assert "alice" not in h.lower()

    # Même login (insensible à la casse) -> même hachage ; autre login -> hachage différent
    assert pseudonymiser("AliceExample") == pseudonymiser("aliceexample")
    assert pseudonymiser("AliceExample") != pseudonymiser("BobExample")


def test_detection_bots():
    fixtures = _charger_fixtures()
    raw = dict(_par_condition(fixtures, "IssuesEvent", action="opened"))
    raw["actor"] = {"id": 49699333, "login": "dependabot[bot]"}
    res = normalize(raw, "live")
    assert res is not None
    assert res["is_bot"] is True

    raw_humain = dict(raw)
    raw_humain["actor"] = {"id": 2, "login": "alice_dev"}
    res_humain = normalize(raw_humain, "live")
    assert res_humain is not None
    assert res_humain["is_bot"] is False

    for bot in BOTS_CONNUS:
        assert est_bot(bot) is True
        assert est_bot(bot.upper()) is True


def test_entrees_incompletes_retournent_none():
    assert normalize({}, "live") is None
    assert normalize({"type": "WatchEvent", "id": "1", "created_at": "2026-12-12T00:00:00Z"}, "live") is None
    assert normalize(
        {
            "id": "1",
            "type": "WatchEvent",
            "created_at": "2026-12-12T00:00:00Z",
            "actor": {"login": "alice"},
            "repo": {"id": 1, "name": "sans-slash"},
        },
        "live",
    ) is None
