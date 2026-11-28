set -eu
flink run -d -p 2 -m flink-jobmanager:8081 -c io.fleetsentinel.pipeline.AlertPipeline /jobs/flink-pipeline.jar \
  --bootstrap "$KAFKA_BOOTSTRAP" --topic telemetry.records --alert-topic "$ALERT_TOPIC" \
  --odd-bounds "$ODD_BOUNDS" --group fleetsentinel-alerts
flink run -d -p 2 -m flink-jobmanager:8081 -c io.fleetsentinel.pipeline.StoragePipeline /jobs/flink-pipeline.jar \
  --bootstrap "$KAFKA_BOOTSTRAP" --topic telemetry.records --group fleetsentinel-storage \
  --clickhouse "$CLICKHOUSE_URL" --clickhouse-user "$CH_USER" --clickhouse-password "$CH_PASSWORD"
