"""
Test de faisabilité : envoi d'un fichier depuis le Codespace (ou un PC) vers le Volume Databricks.

Propriétaire : Salah
Référence    : docs/guides/Guide_Salah.md, tâche 1.2 ; résultat dans docs/faisabilite_databricks.md
Usage        : python scripts/test_envoi_volume.py   (lit DATABRICKS_HOST et DATABRICKS_TOKEN dans .env)
"""
import io, time
from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient

# shortcut: lit .env directement, à remplacer par config.settings quand Selimane l'aura fusionné
load_dotenv()

CHEMIN = "/Volumes/workspace/raw/gharchive/_test_envoi_codespace.txt"
contenu = f"test envoi {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}".encode()

w = WorkspaceClient()  # utilise DATABRICKS_HOST et DATABRICKS_TOKEN
t0 = time.time()
w.files.upload(CHEMIN, io.BytesIO(contenu), overwrite=True)
duree = time.time() - t0
relu = w.files.download(CHEMIN).contents.read()
w.files.delete(CHEMIN)

assert relu == contenu, f"Contenu relu différent : {relu!r}"
print(f"OK : envoi vers {CHEMIN} en {duree:.1f} s, relu à l'identique, puis supprimé")
