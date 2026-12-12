"""
Événement brut GitHub (API ou GH Archive) → événement normalisé (contrat n°1).
Utilisé par producer.py ET download_gharchive.py.

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 1.3
Contrat      : docs/guides (section 0, contrat commun)
"""
import hashlib
from config.settings import PSEUDO_SALT

# None = toutes les actions acceptées ; sinon, ensemble des actions acceptées
TYPES_CONSERVES = {
    "WatchEvent": None,
    "ForkEvent": None,
    "CreateEvent": None,            # filtré sur ref_type plus bas
    "IssuesEvent": {"opened"},
    "PullRequestEvent": {"opened"},
    "ReleaseEvent": {"published"},
}

BOTS_CONNUS = {
    "dependabot",
    "dependabot-preview",
    "renovate",
    "github-actions",
    "greenkeeper",
    "snyk-bot",
    "codecov",
    "imgbot",
    "allcontributors",
}


def est_bot(login: str) -> bool:
    """Retourne True si le compte correspond à un robot connu ou finit par [bot]."""
    l = login.lower()
    return l.endswith("[bot]") or l in BOTS_CONNUS


def pseudonymiser(login: str) -> str:
    """Hache le login en minuscules avec le sel partagé (SHA-256 hexadécimal)."""
    return hashlib.sha256((PSEUDO_SALT + login.lower()).encode("utf-8")).hexdigest()


def normalize(raw: dict, source: str):
    """Retourne un dict conforme au contrat n°1, ou None si l'événement est à jeter."""
    if not isinstance(raw, dict):
        return None
    t = raw.get("type")
    if t not in TYPES_CONSERVES:
        return None

    payload = raw.get("payload") or {}
    if not isinstance(payload, dict):
        return None
    action, ref_type = payload.get("action"), payload.get("ref_type")

    if t == "CreateEvent" and ref_type != "repository":
        return None
    actions = TYPES_CONSERVES[t]
    if actions is not None and action not in actions:
        return None

    login = (raw.get("actor") or {}).get("login") or ""
    repo = raw.get("repo") or {}
    nom = (repo.get("name") or "").lower()
    event_id = raw.get("id")
    if event_id is None or not login or "/" not in nom or not raw.get("created_at"):
        return None

    return {
        "event_id": str(event_id),
        "event_type": t,
        "created_at": raw["created_at"],
        "repo_id": repo.get("id"),
        "repo_name": nom,
        "actor_hash": pseudonymiser(login),
        "is_bot": est_bot(login),
        "action": action,
        "ref_type": ref_type if t == "CreateEvent" else None,
        "source": source,
    }
