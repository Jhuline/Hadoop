#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
: "${NETMONITOR_SHEETS_URL:?Configura la URL de Apps Script}"
: "${NETMONITOR_TOKEN:?Configura el token de publicación}"

topic=netmonitor-$(date -u +%Y%m%d-%H%M%S)
python3 netmonitor/produce.py "$topic"

sudo docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-master \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=2 \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.jars.ivySettings=/exam/ivy.xml \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0,org.apache.kafka:kafka-clients:3.9.1 \
  /exam/indicators.py "$topic" "/exam/results/$topic"

printf '%s\n' "$topic" > netmonitor/last-topic
python3 netmonitor/publicar_sheets.py "netmonitor/results/$topic"
