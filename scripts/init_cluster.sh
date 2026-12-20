#!/usr/bin/env bash
# ==============================================================================
# Script d'initialisation de la Partie 1 :
#  1. Démarre le cluster Docker Compose (Kafka, Spark Master + 2 Workers, MinIO, Jupyter)
#  2. Crée le bucket 'lake' dans MinIO et copie orders_history.jsonl dans lake/bronze/history/
#  3. Crée le topic Kafka 'orders' avec 3 partitions
# ==============================================================================
set -e

echo "=== 1. Génération des données historiques (50 000 commandes) ==="
python producer.py --mode file --n 50000

echo "=== 2. Démarrage du cluster Docker Compose ==="
docker compose up -d

echo "=== 3. Attente de la disponibilité des services (15s) ==="
sleep 15

echo "=== 4. Création/Vérification du bucket 'lake' dans MinIO ==="
docker exec saas-minio mkdir -p /data/lake/bronze/history /data/lake/bronze/orders_raw /data/lake/silver /data/lake/gold /data/lake/checkpoints || true
docker cp data/orders_history.jsonl saas-minio:/data/lake/bronze/history/orders_history.jsonl || true
docker cp data/restaurants.json saas-minio:/data/lake/bronze/history/restaurants.json || true

echo "=== 5. Création/Vérification du topic Kafka 'orders' (3 partitions) ==="
docker exec saas-kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 1

docker exec saas-kafka /opt/bitnami/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --describe --topic orders

echo "=== Initialisation terminée avec succès ! ==="
echo " - Spark Master UI : http://localhost:8080"
echo " - MinIO Console   : http://localhost:9001 (minioadmin / minioadmin)"
echo " - Jupyter Lab     : http://localhost:8888"
