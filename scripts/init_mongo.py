"""
Création des index MongoDB (contrat n°7).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 3.1
Contrat      : docs/guides (section 0, contrat n°7)
"""
from pymongo import MongoClient

from config.settings import MONGO_DB, MONGO_URI


def creer_index(db) -> list[str]:
    """Crée les index attendus sur les collections MongoDB de l'observatoire."""
    noms = [
        db.alertes.create_index([("fenetre_fin", -1)]),
        db.activite_horaire.create_index([("repo_name", 1), ("heure", 1)]),
        db.vitesse_glissante.create_index([("repo_name", 1), ("fenetre_fin", 1)]),
        db.depots.create_index([("date_creation", 1)]),
    ]
    return noms


def main() -> None:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]
    noms = creer_index(db)
    print(f"Index MongoDB créés dans '{MONGO_DB}' : {', '.join(noms)}")


if __name__ == "__main__":
    main()
