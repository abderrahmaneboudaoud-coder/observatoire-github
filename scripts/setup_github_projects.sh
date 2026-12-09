#!/usr/bin/env bash
# =============================================================================
# Mise en place du suivi de projet sur GitHub (Guide_Abderrahmane, tâche 1.1)
#   - étiquettes, jalons J0 à J6
#   - projet « Observatoire GitHub » lié au dépôt, avec les champs Étape, Jalon, Semaine, Rôle
#   - une issue par tâche d'Abderrahmane (S1 à S4), ajoutée au projet et renseignée
#   - invitations des collaborateurs (facultatif)
#
# Relançable sans risque : ce qui existe déjà n'est pas recréé.
# Prérequis : gh connecté avec les droits « project » et « repo » (voir le message d'accompagnement).
# =============================================================================
set -euo pipefail

# ------------------------------- À ADAPTER -----------------------------------
OWNER="abderrahmaneboudaoud-coder"
REPO_NOM="observatoire-github"
REPO="$OWNER/$REPO_NOM"
TITRE_PROJET="Observatoire GitHub"
MOI="$OWNER"

# Noms d'utilisateur GitHub à inviter, séparés par des espaces (laisser vide pour ne rien faire)
# ex. COLLABORATEURS="selimane-xxx salah-xxx nom-du-prof"
COLLABORATEURS=""

# Rendre le projet visible de tous (utile pour que l'enseignant le voie sans invitation)
PROJET_PUBLIC="oui"

# Échéances des jalons (calendrier 4 semaines : S1 commence le lundi 7 décembre 2026)
declare -A ECHEANCE=(
  [J0]="2026-12-08" [J1]="2026-12-11"
  [J2]="2026-12-16" [J3]="2026-12-18"
  [J4]="2026-12-23" [J5]="2026-12-25"
  [J6]="2026-12-30"
)
declare -A DESC_JALON=(
  [J0]="Équipe constituée et sujet validé"
  [J1]="Cahier des charges : sources testées, volumétrie, questions métier, contraintes légales"
  [J2]="Couches Bronze et Silver : ingestion par lots de l'historique"
  [J3]="Producteur branché sur l'API et simulateur de rejeu"
  [J4]="Alertes en temps réel dans MongoDB"
  [J5]="DAG Airflow de collecte et de contrôle qualité"
  [J6]="Pipeline intégré, démonstration de bout en bout"
)
# -----------------------------------------------------------------------------

info() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '    \033[32m✓\033[0m %s\n' "$*"; }

# 0. Vérifications ------------------------------------------------------------
command -v gh >/dev/null || { echo "gh n'est pas installé."; exit 1; }
if ! gh auth status 2>&1 | grep -q "project"; then
  echo "Le jeton gh n'a pas le droit « project »."
  echo "Dans le Codespace, lance d'abord :"
  echo "    unset GITHUB_TOKEN && gh auth login -h github.com -s project,repo -w"
  exit 1
fi
gh repo view "$REPO" >/dev/null || { echo "Dépôt $REPO introuvable."; exit 1; }

# 1. Étiquettes ---------------------------------------------------------------
info "Étiquettes"
etiquette() { gh label create "$1" --repo "$REPO" --color "$2" --description "$3" --force >/dev/null; ok "$1"; }
etiquette "temps-réel" "1d4ed8" "Kafka, Spark Structured Streaming, MongoDB (rôle A)"
etiquette "lakehouse"  "0f766e" "GH Archive, Databricks, Delta, Airflow (rôle B)"
etiquette "ml"         "b45309" "Variables, modèle, MLflow (rôle C)"
etiquette "dashboard"  "7c3aed" "Tableau de bord AI/BI et page des alertes"
etiquette "docs"       "64748b" "Documentation, rapports, cahier des charges"
etiquette "bloquant"   "b91c1c" "Bloque le travail d'un autre membre"

# 2. Jalons -------------------------------------------------------------------
info "Jalons J0 à J6"
existants=$(gh api "repos/$REPO/milestones?state=all&per_page=100" --jq '.[].title')
for j in J0 J1 J2 J3 J4 J5 J6; do
  if grep -qx "$j" <<<"$existants"; then
    ok "$j (existe déjà)"
  else
    gh api "repos/$REPO/milestones" -f title="$j" -f description="${DESC_JALON[$j]}" \
       -f due_on="${ECHEANCE[$j]}T23:59:59Z" >/dev/null
    ok "$j : échéance ${ECHEANCE[$j]}"
  fi
done

# 3. Projet -------------------------------------------------------------------
info "Projet « $TITRE_PROJET »"
NUM=$(gh project list --owner "$OWNER" --format json \
        --jq ".projects[] | select(.title == \"$TITRE_PROJET\") | .number" | head -1)
if [ -z "$NUM" ]; then
  NUM=$(gh project create --owner "$OWNER" --title "$TITRE_PROJET" --format json --jq '.number')
  ok "créé (n°$NUM)"
else
  ok "existe déjà (n°$NUM)"
fi
gh project link "$NUM" --owner "$OWNER" --repo "$REPO_NOM" >/dev/null 2>&1 || true
ok "lié au dépôt $REPO"
if [ "$PROJET_PUBLIC" = "oui" ]; then
  gh project edit "$NUM" --owner "$OWNER" --visibility PUBLIC >/dev/null && ok "visibilité : public"
fi
PID=$(gh project view "$NUM" --owner "$OWNER" --format json --jq '.id')

# 4. Champs du projet ---------------------------------------------------------
info "Champs du projet"
noms_champs=$(gh project field-list "$NUM" --owner "$OWNER" --format json --jq '.fields[].name')
champ() {
  if grep -qx "$1" <<<"$noms_champs"; then
    ok "$1 (existe déjà)"
  else
    gh project field-create "$NUM" --owner "$OWNER" --name "$1" \
       --data-type SINGLE_SELECT --single-select-options "$2" >/dev/null
    ok "$1 : $2"
  fi
}
champ "Étape"   "Backlog,Sprint,En cours,En relecture,Terminé"
champ "Jalon"   "J0,J1,J2,J3,J4,J5,J6"
champ "Semaine" "S1,S2,S3,S4"
champ "Rôle"    "A,B,C"

# Identifiants des champs et des options (mis en cache)
CHAMPS_JSON=$(mktemp)
gh project field-list "$NUM" --owner "$OWNER" --format json > "$CHAMPS_JSON"
id_champ() {
  python3 - "$CHAMPS_JSON" "$1" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
print(next(f["id"] for f in d["fields"] if f["name"] == sys.argv[2]))
PY
}
id_option() {
  python3 - "$CHAMPS_JSON" "$1" "$2" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
f = next(f for f in d["fields"] if f["name"] == sys.argv[2])
print(next(o["id"] for o in f["options"] if o["name"] == sys.argv[3]))
PY
}

# 5. Issues d'Abderrahmane ----------------------------------------------------
info "Issues (tâches d'Abderrahmane)"
GUIDE="docs/guides/Guide_Abderrahmane.md"

# tache "<titre>" <jalon> <semaine> <étape> <étiquette> "<n° de tâche>" "<DoD séparée par |>"
tache() {
  local titre="$1" jalon="$2" semaine="$3" etape="$4" label="$5" num="$6" dod="$7"
  local url corps item
  url=$(gh issue list --repo "$REPO" --state all --limit 200 --json title,url \
          --jq ".[] | select(.title == \"$titre\") | .url" | head -1)
  if [ -z "$url" ]; then
    corps="## Objectif"$'\n'"Référence : \`$GUIDE\`, tâche $num."$'\n\n'"## Definition of Done"$'\n'
    IFS='|' read -ra items <<<"$dod"
    for i in "${items[@]}"; do corps+="- [ ] $i"$'\n'; done
    url=$(gh issue create --repo "$REPO" --title "$titre" --body "$corps" \
            --assignee "$MOI" --milestone "$jalon" --label "$label")
  fi
  item=$(gh project item-add "$NUM" --owner "$OWNER" --url "$url" --format json --jq '.id')
  for paire in "Jalon=$jalon" "Semaine=$semaine" "Rôle=B" "Étape=$etape"; do
    local nom="${paire%%=*}" val="${paire#*=}"
    gh project item-edit --id "$item" --project-id "$PID" \
       --field-id "$(id_champ "$nom")" --single-select-option-id "$(id_option "$nom" "$val")" >/dev/null
  done
  ok "[$semaine/$jalon] $titre"
}

# Semaine 1
tache "[S1] Tableau GitHub Projects, jalons et étiquettes" J0 S1 "Terminé" docs "1.1" \
  "Projet créé et lié au dépôt|Jalons J0 à J6 et étiquettes créés|Enseignant invité"
tache "[S1] Mesurer une journée de GH Archive" J1 S1 "Sprint" lakehouse "1.2" \
  "Tailles compressée et décompressée mesurées|Événements par type comptés|Taille après filtrage (normalize) mesurée|Chiffres transmis à Salah"
tache "[S1] Relire le code partagé de Selimane (normalize, schema, settings)" J1 S1 "Sprint" lakehouse "1.3" \
  "normalize testé sur 24 h de GH Archive sans erreur|Respect du contrat n°1 vérifié|PR approuvée"
tache "[S1] Documents d'interface v0 : fichiers d'historique et tables Delta" J1 S1 "Sprint" docs "1.4" \
  "docs/interfaces/fichiers_historique.md|docs/interfaces/tables_delta.md avec les types"

# Semaine 2
tache "[S2] download_gharchive.py : téléchargement filtré de la période" J2 S2 "Backlog" lakehouse "2.1" \
  "Une journée remise à Selimane (S2-J2)|Toute la période téléchargée|Relance sans doublon (idempotent)"
tache "[S2] upload_volume.py : envoi vers le Volume Databricks" J2 S2 "Backlog" lakehouse "2.2" \
  "Fichiers dans /Volumes/workspace/raw/gharchive|Manifeste des envois"
tache "[S2] Accès au workspace Databricks et dossier Git" J2 S2 "Backlog" lakehouse "2.3" \
  "Dossier Git relié au dépôt|%run ./_config fonctionne"
tache "[S2] 01_bronze : Auto Loader vers bronze.events" J2 S2 "Backlog" lakehouse "2.4" \
  "Schéma imposé (contrat n°1)|Relance sans doublon"
tache "[S2] 02_silver : silver.events et silver.comptes" J2 S2 "Backlog" lakehouse "2.5" \
  "Dédoublonnage par event_id|Aucun identifiant en clair|Remise à Salah (S2-J4)"

# Semaine 3
tache "[S3] 03_gold : fait_activite_horaire et dimensions" J4 S3 "Backlog" lakehouse "3.1" \
  "Formules du contrat n°5 respectées|Remise à Salah (S3-J1)"
tache "[S3] enrich_repos.py : métadonnées des dépôts" J5 S3 "Backlog" lakehouse "3.2" \
  "Langage, sujets, supprimé|Fichier envoyé dans raw/repos_meta"
tache "[S3] 04_quality_checks : contrôles de qualité" J5 S3 "Backlog" lakehouse "3.3" \
  "Résultats dans gold.qualite_log|Un échec bloque le job"
tache "[S3] Job Databricks observatoire_batch" J5 S3 "Backlog" lakehouse "3.4" \
  "Quatre tâches enchaînées|Identifiant communiqué à l'équipe (S3-J4)"
tache "[S3] DAG Airflow github_pipeline et github_backfill" J5 S3 "Backlog" lakehouse "3.5" \
  "Service Airflow dans docker-compose|Déclenchement du job par l'API"
tache "[S3] Tests de l'orchestration (3 h, idempotence, échec)" J5 S3 "Backlog" lakehouse "3.6" \
  "3 heures sans intervention|Relance sans doublon|Échec volontaire détecté"

# Semaine 4
tache "[S4] Intégration et test de reproductibilité Databricks" J6 S4 "Backlog" lakehouse "4.1" \
  "Backfill complet avant la démo|Relance depuis le README réussie"
tache "[S4] README lakehouse, section du rapport et vidéo" J6 S4 "Backlog" docs "4.2" \
  "Partie README écrite|Section rendue à Salah (S4-J3)|Séquence vidéo enregistrée"

# 6. Collaborateurs -----------------------------------------------------------
if [ -n "$COLLABORATEURS" ]; then
  info "Invitations"
  for u in $COLLABORATEURS; do
    gh api -X PUT "repos/$REPO/collaborators/$u" -f permission=push >/dev/null && ok "$u invité"
  done
fi

rm -f "$CHAMPS_JSON"
info "Terminé : https://github.com/users/$OWNER/projects/$NUM"
