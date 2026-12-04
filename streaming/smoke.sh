#!/usr/bin/env bash
# End-to-end smoke: Kafka -> Spark job (docker) must reproduce the simulator's decisions.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src:.
D=data/interim/smoke
export TOPIC=flows_$(date +%s)
uv run python streaming/smoke.py prep
rm -rf results/runs/smoke
make up WORKERS=${WORKERS:-1}
sleep 15
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $TOPIC --partitions 4 --replication-factor 1
uv run python -m streaming.producer --parquet $D/stream.parquet --model models/smoke/clf --topic $TOPIC \
  --partitions 4 --schema-out $D/schema.json --log $D/producer.jsonl --procs 2 --prefill
docker compose exec -T spark-driver /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --total-executor-cores 2 --executor-memory 1500m --driver-memory 1g /app/streaming/job.py --config /app/$D/job.yaml
rc=0; uv run python streaming/smoke.py check || rc=$?
make down
exit $rc
