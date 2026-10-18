#!/usr/bin/env bash
# Start a Spark Connect server with the OpenLineage listener, so every query
# run through it (generate_daily_data.py and dbt) emits lineage events.
#
# All settings come from the environment; the defaults match the shared
# server on localhost:15002. Lineage goes to Marquez over HTTP unless
# OPENLINEAGE_FILE is set, in which case events are appended to that file.
#
#   SPARK_HOME                default /opt/spark
#   SPARK_CONNECT_PORT        default 15002
#   SPARK_WAREHOUSE_DIR       default $HOME/spark-warehouse
#   SPARK_METASTORE_DIR       default $HOME/spark-metastore_db
#   SPARK_TMP_DIR             default $HOME/spark-tmp
#   OPENLINEAGE_URL           default http://localhost:5000
#   OPENLINEAGE_FILE          unset; write events to this file instead
#   OPENLINEAGE_NAMESPACE     default test_pipeline
#   SPARK_LOG_DIR             default $HOME/spark-logs
#   SPARK_PID_DIR             default $HOME/spark-pid
#
# Stop it with stop-connect.sh (or $SPARK_HOME/sbin/stop-connect-server.sh
# with the same SPARK_PID_DIR).
set -euo pipefail

export SPARK_LOG_DIR="${SPARK_LOG_DIR:-$HOME/spark-logs}"
export SPARK_PID_DIR="${SPARK_PID_DIR:-$HOME/spark-pid}"
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
SPARK_CONNECT_PORT="${SPARK_CONNECT_PORT:-15002}"
SPARK_WAREHOUSE_DIR="${SPARK_WAREHOUSE_DIR:-$HOME/spark-warehouse}"
SPARK_METASTORE_DIR="${SPARK_METASTORE_DIR:-$HOME/spark-metastore_db}"
SPARK_TMP_DIR="${SPARK_TMP_DIR:-$HOME/spark-tmp}"
OPENLINEAGE_URL="${OPENLINEAGE_URL:-http://localhost:5000}"
OPENLINEAGE_NAMESPACE="${OPENLINEAGE_NAMESPACE:-test_pipeline}"

SPARK_VERSION=4.2.0
OPENLINEAGE_VERSION=1.54.0

if [[ -n "${OPENLINEAGE_FILE:-}" ]]; then
  transport=(--conf spark.openlineage.transport.type=file
             --conf "spark.openlineage.transport.location=$OPENLINEAGE_FILE")
else
  transport=(--conf spark.openlineage.transport.type=http
             --conf "spark.openlineage.transport.url=$OPENLINEAGE_URL")
fi

exec "$SPARK_HOME/sbin/start-connect-server.sh" \
  --packages "org.apache.spark:spark-connect_2.13:$SPARK_VERSION,io.openlineage:openlineage-spark_2.13:$OPENLINEAGE_VERSION" \
  --conf spark.driver.memory=6g \
  --conf "spark.local.dir=$SPARK_TMP_DIR" \
  --conf spark.sql.catalogImplementation=hive \
  --conf "spark.hadoop.javax.jdo.option.ConnectionURL=jdbc:derby:;databaseName=$SPARK_METASTORE_DIR;create=true" \
  --conf "spark.sql.warehouse.dir=$SPARK_WAREHOUSE_DIR" \
  --conf spark.driver.extraJavaOptions=-Djdk.lang.Process.launchMechanism=FORK \
  --conf "spark.connect.grpc.binding.port=$SPARK_CONNECT_PORT" \
  --conf spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener \
  --conf "spark.openlineage.namespace=$OPENLINEAGE_NAMESPACE" \
  "${transport[@]}"
