"""
Variables du modèle (contrat n°9) : compute_features, FEATURES.
Utilisé à l'entraînement (Databricks) ET en temps réel (score_stream.py).

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 2.1
Contrat      : docs/guides (section 0, contrat commun)

Toute modification doit être relue par Selimane et Abderrahmane.
"""
import numpy as np
import pandas as pd

FENETRE_OBS_H = 48
COLONNES = ["heure", "etoiles", "forks", "issues", "pr", "releases"]
FEATURES = [
    "f_etoiles_48h", "f_vitesse_max", "f_vitesse_moy", "f_accel_max",
    "f_heures_accel_pos", "f_part_etoiles_24h", "f_premiere_etoile_h",
    "f_forks_48h", "f_ratio_forks_etoiles", "f_issues_48h", "f_pr_48h",
    "f_release_48h", "f_heures_actives", "f_heure_creation", "f_jour_creation",
]


def grille_48h(hourly: pd.DataFrame, date_creation) -> pd.DataFrame:
    """Une ligne par heure sur [création arrondie à l'heure ; +48 h[, heures absentes = 0."""
    debut = pd.Timestamp(date_creation)
    if debut.tzinfo is not None:
        debut = debut.tz_convert("UTC").tz_localize(None)
    index = pd.date_range(debut.floor("h"), periods=FENETRE_OBS_H, freq="h")
    if hourly is None or len(hourly) == 0:
        return pd.DataFrame(0.0, index=index, columns=COLONNES[1:])
    h = hourly[COLONNES].copy()
    h["heure"] = pd.to_datetime(h["heure"], utc=True).dt.tz_localize(None).dt.floor("h")
    return h.groupby("heure")[COLONNES[1:]].sum().reindex(index, fill_value=0).astype(float)


def compute_features(hourly: pd.DataFrame, date_creation) -> dict:
    """hourly : une ligne par heure active, colonnes COLONNES (heures en UTC).
    Retourne {nom: valeur} pour chaque nom de FEATURES, dans cet ordre."""
    g = grille_48h(hourly, date_creation)
    v = g["etoiles"]
    # Contrat n°5 : avant la création, la vitesse vaut 0, donc on divise toujours par 3.
    # Différence calculée sur les sommes (entières) : évite de faux « acc > 0 » dus aux arrondis.
    somme_3h = v.rolling(3, min_periods=1).sum().round()
    acc = somme_3h.diff().fillna(somme_3h.iloc[0]) / 3
    total = float(v.sum())
    debut = g.index[0]
    f = {
        "f_etoiles_48h": total,
        "f_vitesse_max": float(v.max()),
        "f_vitesse_moy": float(v.mean()),
        "f_accel_max": float(acc.max()),
        "f_heures_accel_pos": int((acc > 0).sum()),
        "f_part_etoiles_24h": float(v.iloc[:24].sum() / total) if total > 0 else 0.0,
        "f_premiere_etoile_h": int(np.argmax(v.values > 0)) if total > 0 else FENETRE_OBS_H,
        "f_forks_48h": float(g["forks"].sum()),
        "f_ratio_forks_etoiles": float(g["forks"].sum() / max(total, 1.0)),
        "f_issues_48h": float(g["issues"].sum()),
        "f_pr_48h": float(g["pr"].sum()),
        "f_release_48h": int(g["releases"].sum() > 0),
        "f_heures_actives": int((g.sum(axis=1) > 0).sum()),
        "f_heure_creation": int(debut.hour),
        "f_jour_creation": int(debut.day_of_week),
    }
    return {k: f[k] for k in FEATURES}
