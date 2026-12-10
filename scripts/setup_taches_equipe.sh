#!/usr/bin/env bash
# =============================================================================
# Ajoute au projet « Observatoire GitHub » les tâches de Selimane (rôle A) et de Salah (rôle C).
# Complète setup_github_projects.sh (qui a créé les tâches d'Abderrahmane, les jalons et les champs).
# Relançable sans risque : une issue qui existe déjà (même titre) n'est pas recréée.
# =============================================================================
set -euo pipefail

OWNER="abderrahmaneboudaoud-coder"
REPO="$OWNER/observatoire-github"
TITRE_PROJET="Observatoire GitHub"
SELIMANE="CoderSELIMANE"
SALAH="salah-abbassi"

info() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '    \033[32m✓\033[0m %s\n' "$*"; }
warn() { printf '    \033[33m!\033[0m %s\n' "$*"; }

# 0. Vérifications ------------------------------------------------------------
gh auth status 2>&1 | grep -q "project" || {
  echo "Lance d'abord : unset GITHUB_TOKEN && gh auth login -h github.com -s project,repo -w"; exit 1; }

NUM=$(gh project list --owner "$OWNER" --format json \
        --jq ".projects[] | select(.title == \"$TITRE_PROJET\") | .number" | head -1)
[ -n "$NUM" ] || { echo "Projet « $TITRE_PROJET » introuvable : lance d'abord setup_github_projects.sh"; exit 1; }
PID=$(gh project view "$NUM" --owner "$OWNER" --format json --jq '.id')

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

# Les invitations non encore acceptées empêchent l'assignation : on le signale
collabs=$(gh api "repos/$REPO/collaborators" --jq '.[].login' | tr 'A-Z' 'a-z')
for u in "$SELIMANE" "$SALAH"; do
  grep -qx "$(echo "$u" | tr 'A-Z' 'a-z')" <<<"$collabs" \
    || warn "$u n'a pas encore accepté l'invitation : ses issues seront créées sans assignation (relance le script après son acceptation)."
done

# tache <personne> <rôle> <guide> "<titre>" <jalon> <semaine> <étape> <étiquette> "<n°>" "<DoD séparée par |>"
tache() {
  local qui="$1" role="$2" guide="$3" titre="$4" jalon="$5" semaine="$6" etape="$7" label="$8" num="$9" dod="${10}"
  local url corps item
  url=$(gh issue list --repo "$REPO" --state all --limit 300 --json title,url \
          --jq ".[] | select(.title == \"$titre\") | .url" | head -1)
  if [ -z "$url" ]; then
    corps="## Objectif"$'\n'"Référence : \`docs/guides/Guide_$guide.md\`, tâche $num."$'\n\n'"## Definition of Done"$'\n'
    IFS='|' read -ra items <<<"$dod"
    for i in "${items[@]}"; do corps+="- [ ] $i"$'\n'; done
    url=$(gh issue create --repo "$REPO" --title "$titre" --body "$corps" \
            --assignee "$qui" --milestone "$jalon" --label "$label" 2>/dev/null) \
      || url=$(gh issue create --repo "$REPO" --title "$titre" --body "$corps" \
                 --milestone "$jalon" --label "$label")
  else
    gh issue edit "$url" --add-assignee "$qui" >/dev/null 2>&1 || true
  fi
  item=$(gh project item-add "$NUM" --owner "$OWNER" --url "$url" --format json --jq '.id')
  for paire in "Jalon=$jalon" "Semaine=$semaine" "Rôle=$role" "Étape=$etape"; do
    local nom="${paire%%=*}" val="${paire#*=}"
    gh project item-edit --id "$item" --project-id "$PID" \
       --field-id "$(id_champ "$nom")" --single-select-option-id "$(id_option "$nom" "$val")" >/dev/null
  done
  ok "[$role $semaine/$jalon] $titre"
}

# =============================================================================
info "Tâches de Selimane (rôle A : temps réel)"
A() { tache "$SELIMANE" A Selimane "$@"; }

A "[S1] Mesurer l'API GitHub Events (latence, débit, quotas)" J1 S1 "Sprint" temps-réel "1.2" \
  "Script scripts/mesure_api_events.py|Deux mesures de 30 min à des heures différentes|docs/faisabilite_api.md rempli|Chiffres transmis à Salah"
A "[S1] Code partagé : settings.py, normalize.py, schema.py et tests" J1 S1 "Sprint" bloquant "1.3" \
  "Contrat n°1 respecté|tests/test_normalize.py passe|Relu par Abderrahmane et Salah|Fusionné avant S1-J5"
A "[S1] Documents d'interface v0 : événement, Kafka, MongoDB" J1 S1 "Sprint" docs "1.4" \
  "docs/interfaces/evenement_et_kafka.md|docs/interfaces/mongodb.md|config/alertes.yaml provisoire"

A "[S2] docker-compose : Kafka (KRaft) et MongoDB, création du topic" J3 S2 "Backlog" temps-réel "2.1" \
  "docker compose up -d fonctionne|scripts/creer_topic.sh : github.events, 3 partitions"
A "[S2] producer.py : API Events vers Kafka" J3 S2 "Backlog" temps-réel "2.2" \
  "ETag et X-Poll-Interval respectés|Dédoublonnage par id|Reprise après erreur|Tourne 1 h sans planter"
A "[S2] replay_simulator.py : rejeu à débit réglable" J3 S2 "Backlog" temps-réel "2.3" \
  "Rejoue une journée à x100|source = replay|Fonctionne sans l'API"
A "[S2] verifier_topic.py : contrôle du contrat sur les deux sources" J3 S2 "Backlog" temps-réel "2.4" \
  "Passe sur le flux en direct|Passe sur le rejeu"

A "[S3] velocity_job.py : vitesse, accélération et alertes MongoDB" J4 S3 "Backlog" temps-réel "3.1" \
  "Requêtes horaire, glissante et créations|foreachBatch pour l'accélération|Index MongoDB créés"
A "[S3] Tests des alertes : délai, idempotence, seuils calibrés" J4 S3 "Backlog" temps-réel "3.2" \
  "Alerte en moins d'1 min en rejeu|Redémarrage sans doublon|Seuils de Salah appliqués"
A "[S3] healthcheck_stream.py et lancer_stream.sh pour Airflow" J5 S3 "Backlog" temps-réel "3.3" \
  "Code 0 si actif, 1 sinon|Transmis à Abderrahmane (S3-J3)"

A "[S4] score_stream.py : modèle appliqué au flux" J6 S4 "Backlog" ml "4.1" \
  "Utilise common/features.py|Scores ajoutés aux alertes|Variables identiques à celles de Salah (dépôt témoin)"
A "[S4] alertes_app.py : page Streamlit des alertes" J6 S4 "Backlog" dashboard "4.2" \
  "50 dernières alertes|Courbe vitesse/accélération d'un dépôt|Indicateurs en haut de page"
A "[S4] demo.sh et intégration de bout en bout" J6 S4 "Backlog" temps-réel "4.3" \
  "Démo réussie 3 fois de suite|Test de reproductibilité sur Codespace neuf"
A "[S4] README temps réel, section du rapport et vidéo" J6 S4 "Backlog" docs "4.4" \
  "Partie README écrite|Section rendue à Salah (S4-J3)|Séquence de démo enregistrée"

# =============================================================================
info "Tâches de Salah (rôle C : analytics et restitution)"
C() { tache "$SALAH" C Salah "$@"; }

C "[S1] Workspace Databricks : comptes, accès, 00_setup et _config" J1 S1 "Sprint" bloquant "1.1" \
  "Schémas raw, bronze, silver, gold, ml|Volumes créés|Accès des deux autres ou solution de repli écrite|Remis avant S1-J3"
C "[S1] Test de faisabilité Databricks (99_faisabilite)" J1 S1 "Sprint" ml "1.2" \
  "Accès à GitHub, GH Archive, PyPI testés|Envoi vers un Volume testé|docs/faisabilite_databricks.md rempli"
C "[S1] Cahier des charges complété et indicateurs" J1 S1 "Sprint" docs "1.3" \
  "Valeurs à mesurer remplacées|Nouvelle période (août 2025) intégrée|PDF dans docs/cahier_des_charges|docs/indicateurs.md"

C "[S2] common/features.py et ses tests" J3 S2 "Backlog" bloquant "2.1" \
  "Contrat n°9 respecté|tests/test_features.py passe|Relu par Selimane et Abderrahmane|Fusionné avant S2-J5"
C "[S2] config/ml.yaml : cible et paramètres" J2 S2 "Backlog" ml "2.2" \
  "Horizon 14 jours, fenêtre 48 h|Quantile de la cible"
C "[S2] Exploration de Silver et seuil de la cible" J3 S2 "Backlog" ml "2.3" \
  "Taille de la population|Seuil fixé dans config/ml.yaml|Graphiques pour le rapport"
C "[S2] Maquette et requêtes SQL du tableau de bord" J3 S2 "Backlog" dashboard "2.4" \
  "4 pages définies|Requêtes écrites sur les noms du contrat n°6"

C "[S3] 05_features : construction de ml.features" J4 S3 "Backlog" ml "3.1" \
  "Variables calculées avec compute_features|Cible y_top|Vérifications (taille, part de positifs, valeurs manquantes)"
C "[S3] Calibrer config/alertes.yaml" J4 S3 "Backlog" ml "3.2" \
  "5 à 20 alertes décollage par heure|Seuils suspect calibrés|Transmis à Selimane (S3-J2)"
C "[S3] 06_train_model : référence, LightGBM, MLflow, SHAP" J5 S3 "Backlog" ml "3.3" \
  "Découpage temporel|Comparaison avec la règle de référence|Expérience sans vitesse et accélération|Résultats dans MLflow"
C "[S3] Tableau de bord AI/BI v1 (4 pages)" J5 S3 "Backlog" dashboard "3.4" \
  "Marché, Décollages, Suspects, Qualité"

C "[S4] 07_export_model et dépôts d'exemple pour la démo" J6 S4 "Backlog" ml "4.1" \
  "models/decollage_v1 (model.txt, meta.json)|ml.predictions|Un dépôt décollage et un suspect transmis à Selimane"
C "[S4] Test de cohérence des variables avec Selimane" J6 S4 "Backlog" ml "4.2" \
  "15 variables identiques sur un dépôt témoin|Résultat noté pour le rapport"
C "[S4] Tableau de bord final publié" J6 S4 "Backlog" dashboard "4.3" \
  "Prédictions et AUC|Filtres et titres|Captures pour le rapport"
C "[S4] Rapport IEEE : assemblage et relecture" J6 S4 "Backlog" docs "4.4" \
  "Sections reçues (S4-J3)|Déclaration d'usage de l'IA|12 pages au plus|Tag final"
C "[S4] Vidéo de démonstration de 5 minutes" J6 S4 "Backlog" docs "4.5" \
  "Script de la vidéo|Séquences de chacun|Montage final"

rm -f "$CHAMPS_JSON"
info "Terminé : https://github.com/users/$OWNER/projects/$NUM"
