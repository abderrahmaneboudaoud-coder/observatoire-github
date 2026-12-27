"""
Tests de common/features.py : cas fabriqués à la main, au résultat connu.

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 2.1
Contrat      : docs/guides (section 0, contrat n°9)
"""
import pandas as pd
import pytest

from common.features import COLONNES, FEATURES, compute_features

CREATION = "2025-08-05 21:37:00"          # un mardi


def _heures(*lignes):
    """Chaque ligne : (heure, etoiles[, forks, issues, pr, releases])."""
    return pd.DataFrame([list(l) + [0] * (6 - len(l)) for l in lignes], columns=COLONNES)


@pytest.mark.parametrize("vide", [None, _heures()])
def test_aucun_evenement(vide):
    f = compute_features(vide, CREATION)
    assert list(f) == FEATURES
    assert f["f_etoiles_48h"] == 0
    assert f["f_premiere_etoile_h"] == 48
    assert f["f_part_etoiles_24h"] == 0
    assert f["f_accel_max"] == 0


def test_acceleration_contrat_5():
    # vl = [1, 1, 1, 0, …] donc acc = [1, 0, 0, -1, 0, …]
    f = compute_features(_heures(("2025-08-05 21:00", 3)), CREATION)
    assert f["f_accel_max"] == pytest.approx(1)
    assert f["f_heures_accel_pos"] == 1
    assert f["f_vitesse_max"] == 3
    assert f["f_vitesse_moy"] == pytest.approx(3 / 48)
    assert f["f_premiere_etoile_h"] == 0


def test_vitesse_constante_pas_d_acceleration_parasite():
    # 1 étoile par heure : l'accélération est positive aux 3 premières heures, puis nulle
    h = _heures(*[(t, 1) for t in pd.date_range("2025-08-05 21:00", periods=48, freq="h")])
    f = compute_features(h, CREATION)
    assert f["f_heures_accel_pos"] == 3
    assert f["f_part_etoiles_24h"] == 0.5


def test_fenetre_de_48_heures():
    h = _heures(("2025-08-05 20:00", 7),   # avant la création : ignorée
                ("2025-08-07 20:00", 2),   # 48e heure : comptée
                ("2025-08-07 21:00", 9))   # 49e heure : ignorée
    f = compute_features(h, CREATION)
    assert f["f_etoiles_48h"] == 2
    assert f["f_premiere_etoile_h"] == 47


def test_ordre_et_minutes_sans_effet():
    ronde = _heures(("2025-08-05 21:00", 1), ("2025-08-05 23:00", 4, 2), ("2025-08-06 05:00", 2))
    desordre = _heures(("2025-08-06 05:12", 2), ("2025-08-05 23:59", 4, 2), ("2025-08-05 21:37", 1))
    assert compute_features(ronde, CREATION) == compute_features(desordre, CREATION)


def test_fuseau_sans_effet():
    h = _heures(("2025-08-05 21:00", 1), ("2025-08-05 23:00", 4))
    attendu = compute_features(h, CREATION)
    h_utc = h.assign(heure=pd.to_datetime(h["heure"], utc=True))
    assert compute_features(h_utc, "2025-08-05T21:37:00Z") == attendu
    assert compute_features(h, "2025-08-05T22:37:00+01:00") == attendu


def test_autres_variables():
    h = _heures(("2025-08-05 21:00", 4, 1, 2, 3, 0), ("2025-08-05 22:00", 0, 1, 0, 0, 2))
    f = compute_features(h, CREATION)
    assert f["f_forks_48h"] == 2
    assert f["f_ratio_forks_etoiles"] == 0.5
    assert (f["f_issues_48h"], f["f_pr_48h"], f["f_release_48h"]) == (2, 3, 1)
    assert f["f_heures_actives"] == 2
    assert (f["f_heure_creation"], f["f_jour_creation"]) == (21, 1)
