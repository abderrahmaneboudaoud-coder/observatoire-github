#!/usr/bin/env bash
# Création du topic github.events (contrat n°2).
# Propriétaire : Selimane (Guide_Selimane, tâche 2.1)
set -e

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic github.events \
  --partitions 3 --replication-factor 1 --config retention.ms=86400000

docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic github.events
