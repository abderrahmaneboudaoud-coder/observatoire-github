"""
Lecture du .env et constantes du contrat (contrat 0.3).

Propriétaire : Selimane
Référence    : docs/guides/Guide_Selimane.md, tâche 1.3
Contrat      : docs/guides (section 0, contrat commun)
"""
import os
from pathlib import Path
import yaml
from dotenv import load_dotenv

RACINE = Path(__file__).resolve().parents[1]
load_dotenv(RACINE / ".env")

GITHUB_TOKEN      = os.getenv("GITHUB_TOKEN", "")
PSEUDO_SALT       = os.environ["PSEUDO_SALT"]          # obligatoire : échoue s'il manque
KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC       = os.getenv("KAFKA_TOPIC", "github.events")
MONGO_URI         = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB          = os.getenv("MONGO_DB", "observatoire")
WATERMARK         = os.getenv("WATERMARK", "30 minutes")
DATABRICKS_HOST   = os.getenv("DATABRICKS_HOST", "")
DATABRICKS_TOKEN  = os.getenv("DATABRICKS_TOKEN", "")
DATABRICKS_JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")
CATALOG           = os.getenv("CATALOG", "workspace")

DATA_FILTERED = RACINE / "data" / "filtered"
MODELES       = RACINE / "models"


def charger_yaml(nom: str):
    """Charge un fichier YAML depuis le dossier config/."""
    with open(RACINE / "config" / nom, encoding="utf-8") as f:
        return yaml.safe_load(f)
