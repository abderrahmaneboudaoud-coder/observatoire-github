#!/usr/bin/env bash
# Lance velocity_job.py en arrière-plan (avec TZ=UTC).
# Propriétaire : Selimane (Guide_Selimane, tâche 3.3)
set -e

RACINE="$(cd "$(dirname "$0")/.." && pwd)"
cd "$RACINE"

mkdir -p logs
export TZ=UTC

nohup python -u -m streaming.velocity_job > logs/stream.log 2>&1 &
PID=$!
echo "$PID" > logs/stream.pid
echo "velocity_job lancé (PID=$PID, logs dans logs/stream.log)"
