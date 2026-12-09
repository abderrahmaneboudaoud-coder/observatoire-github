"""
Statistiques d'une journée de GH Archive (jalon J1).
Propriétaire : Abderrahmane (Guide_Abderrahmane.md, tâche 1.2)

Usage :
    python scripts/stats_gharchive.py --dossier /tmp/gha
    python scripts/stats_gharchive.py --dossier /tmp/gha --normalize
"""
import argparse, gzip, io, json, sys
from collections import Counter
from pathlib import Path


def taille_lisible(n):
    for unite in ["o", "Ko", "Mo", "Go"]:
        if n < 1024:
            return f"{n:.1f} {unite}"
        n /= 1024
    return f"{n:.1f} To"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dossier", default="/tmp/gha")
    p.add_argument("--normalize", action="store_true")
    p.add_argument("--sortie", default="docs/mesure_gharchive.md")
    a = p.parse_args()

    fichiers = sorted(Path(a.dossier).glob("*.json.gz"))
    if not fichiers:
        sys.exit(f"Aucun fichier .json.gz dans {a.dossier}")

    normalize = None
    if a.normalize:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from common.normalize import normalize

    par_type, gardes = Counter(), Counter()
    taille_gz = taille_brute = n_total = n_garde = n_err = 0
    tampon = io.BytesIO()
    gz_garde = gzip.GzipFile(fileobj=tampon, mode="wb") if normalize else None

    for f in fichiers:
        taille_gz += f.stat().st_size
        with gzip.open(f, "rb") as fh:
            for ligne in fh:
                taille_brute += len(ligne)
                n_total += 1
                try:
                    ev = json.loads(ligne)
                except json.JSONDecodeError:
                    n_err += 1
                    continue
                par_type[ev.get("type", "inconnu")] += 1
                if normalize:
                    res = normalize(ev, "archive")
                    if res:
                        n_garde += 1
                        gardes[res["event_type"]] += 1
                        gz_garde.write((json.dumps(res) + "\n").encode("utf-8"))
        print(f"lu : {f.name}", file=sys.stderr)
    if gz_garde:
        gz_garde.close()

    L = [f"# Mesure de GH Archive : {len(fichiers)} fichiers horaires", "",
         "| Mesure | Valeur |", "|---|---|",
         f"| Taille compressée | {taille_lisible(taille_gz)} |",
         f"| Taille décompressée | {taille_lisible(taille_brute)} |",
         f"| Événements | {n_total} |",
         f"| Lignes illisibles | {n_err} |"]
    if normalize:
        t = tampon.getbuffer().nbytes
        L += [f"| Conservés (contrat n°1) | {n_garde} ({100*n_garde/max(n_total,1):.1f} %) |",
              f"| Taille conservée, recompressée | {taille_lisible(t)} |"]
    L += ["", "## Événements par type", "", "| Type | Nombre | Part |", "|---|---|---|"]
    for t, n in par_type.most_common():
        L.append(f"| {t} | {n} | {100*n/n_total:.1f} % |")
    texte = "\n".join(L) + "\n"
    print(texte)
    Path(a.sortie).parent.mkdir(parents=True, exist_ok=True)
    Path(a.sortie).write_text(texte, encoding="utf-8")


if __name__ == "__main__":
    main()
