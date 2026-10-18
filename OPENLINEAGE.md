# Lineage with OpenLineage

This project captures data lineage with [OpenLineage](https://openlineage.io/)
and stores and displays it in [Marquez](https://marquezproject.ai/).

## How it works

Lineage is captured on the **Spark side**, not the dbt side. Everything in
the pipeline writes through one Spark Connect server:

```
generate_daily_data.py ──┐
                         ├──> Spark Connect server (localhost:15002) ──> warehouse
dbt build / run ─────────┘            │
                                      │  OpenLineageSparkListener
                                      v
                             Marquez API (localhost:5000) ──> UI (localhost:3000)
```

The [OpenLineage Spark listener](https://openlineage.io/docs/integrations/spark/)
(`io.openlineage:openlineage-spark_2.13`) runs inside the server's driver.
For every write it emits START/RUNNING/COMPLETE events. Each event lists the
input and output datasets, their schemas, and column-level lineage. That
covers both:

- the generator's inserts into `test_pipeline_raw.customer` and
  `test_pipeline_raw.order`
- dbt's CTAS / `INSERT OVERWRITE` statements into `test_pipeline_orders`
  (`customers`, `orders`)

So one listener gives end-to-end lineage, from the raw tables to the marts.

### Why not `dbt-ol`?

OpenLineage's dbt integration (`openlineage-dbt`, the `dbt-ol` wrapper)
doesn't work with dbt 2 yet:

- `openlineage-dbt` 1.54.0 depends on `dbt-core>=1.0.0`. The `dbt` 2.x
  package this project uses doesn't provide `dbt-core`, so installing it
  would pull a second dbt 1.x into the environment.
- dbt v2 support is still being worked on upstream:
  [OpenLineage#4589](https://github.com/OpenLineage/OpenLineage/issues/4589).

Once that issue is resolved, `dbt-ol` can be added on top of the Spark
listener. It would add dbt-level job names, model descriptions and tests.

## Setup

### 1. Start Marquez

[docker-compose.yml](docker-compose.yml) runs Marquez 0.50.0 with its own
Postgres:

```
docker compose up -d
```

| Service | URL |
|---|---|
| Marquez API (OpenLineage endpoint) | http://localhost:5000 |
| Marquez admin / health check | http://localhost:5001/healthcheck |
| Marquez UI | http://localhost:3000 |

Postgres is **not** exposed on the host, because port 5432 is already in use
there. Its data lives in the `marquez-db` volume. `docker compose down -v`
wipes it.

### 2. Start the Spark Connect server with the listener

Use [scripts/start_spark_connect_server.sh](scripts/start_spark_connect_server.sh)
in place of `start-connect.sh`:

```
stop-connect.sh
scripts/start_spark_connect_server.sh
```

The script starts the server with the same settings as `start-connect.sh`:
the same Hive metastore, warehouse, log and pid directories, and the
`-Djdk.lang.Process.launchMechanism=FORK` flag. Existing data stays where it
is, and `stop-connect.sh` still stops the server. On top of that it adds:

```
--packages ...,io.openlineage:openlineage-spark_2.13:1.54.0
--conf spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener
--conf spark.openlineage.namespace=test_pipeline
--conf spark.openlineage.transport.type=http
--conf spark.openlineage.transport.url=http://localhost:5000
```

> The shared server on `localhost:15002` is used by other work too.
> Restarting it interrupts anyone connected, so check with them first.

All settings come from environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `SPARK_HOME` | `/opt/spark` | Spark installation |
| `SPARK_CONNECT_PORT` | `15002` | gRPC port the server listens on |
| `SPARK_WAREHOUSE_DIR` | `$HOME/spark-warehouse` | `spark.sql.warehouse.dir` |
| `SPARK_METASTORE_DIR` | `$HOME/spark-metastore_db` | Derby metastore directory |
| `SPARK_TMP_DIR` | `$HOME/spark-tmp` | `spark.local.dir` |
| `SPARK_LOG_DIR` | `$HOME/spark-logs` | Server logs |
| `SPARK_PID_DIR` | `$HOME/spark-pid` | Server pid file |
| `OPENLINEAGE_URL` | `http://localhost:5000` | Marquez / OpenLineage HTTP endpoint |
| `OPENLINEAGE_FILE` | *(unset)* | If set, append events to this file instead of sending them over HTTP |
| `OPENLINEAGE_NAMESPACE` | `test_pipeline` | Namespace the jobs are recorded under |

### 3. Run the pipeline

Nothing changes on the client side: `profiles.yml` and the generator still
connect to `$SPARK_CONNECT_HOST`.

```
uv run python scripts/generate_daily_data.py
uv run dbt build
```

Then open http://localhost:3000 and select the `test_pipeline` namespace.

## Trying it without Marquez or the shared server

You can run a throwaway server on another port that writes events to a
file:

```
D=$(mktemp -d)
SPARK_CONNECT_PORT=15003 SPARK_WAREHOUSE_DIR=$D/warehouse \
SPARK_METASTORE_DIR=$D/metastore_db SPARK_TMP_DIR=$D/tmp \
SPARK_LOG_DIR=$D/logs SPARK_PID_DIR=$D \
OPENLINEAGE_FILE=$D/events.ndjson \
  scripts/start_spark_connect_server.sh

export SPARK_CONNECT_HOST=localhost:15003
uv run python scripts/generate_daily_data.py
uv run dbt build

SPARK_PID_DIR=$D /opt/spark/sbin/stop-connect-server.sh
```

`$D/events.ndjson` holds one OpenLineage event per line. A run like this
produced 29 events: two `CREATE TABLE` and two inserts from the generator,
and the CTAS and insert-overwrite jobs from dbt. Here is the column lineage
recorded for `orders`:

```
order_id    <- order.order_id
customer_id <- order.customer_id
amount      <- order.amount
status      <- order.status
order_date  <- order.order_date
```

## What you'll see (and what you won't)

- **Job names are Spark commands, not dbt models.** For example,
  `spark_connect_server.execute_insert_into_hadoop_fs_relation_command` or
  `spark_connect_server.execute_create_data_source_table_as_select_command`.
  To find a model's job, look at its output dataset.
- **Every table appears twice, in two dataset namespaces.** Marquez shows
  four namespaces in total:

  | Namespace | Contents |
  |---|---|
  | `default` | Marquez's built-in namespace. Nothing in this project uses it. |
  | `test_pipeline` | The **jobs** (`spark.openlineage.namespace`). |
  | `file` | The **physical datasets**, named by storage path, e.g. `/home/tpc/spark-warehouse/test_pipeline_orders.db/orders`. The lineage edges (job → dataset) are attached here. |
  | `file:<warehouse dir>` | The same tables under their **catalog names**, e.g. `test_pipeline_orders.orders`. These come from the `symlinks` facet on each physical dataset, so they're aliases, not separate data. |

  Look in `file` to follow lineage, and in `file:<warehouse dir>` to find a
  table by name.
- **Views don't show up.** Views write no data, so they produce no lineage
  events:
  - `stg_customer` and `stg_order` are resolved straight through. The graph
    shows `raw.order` → `orders` and `raw.customer` → `customers`.
  - `order_summary_daily` (a view) doesn't appear at all. Materializing it
    as a table would make it appear.
- **Tests and dbt metadata queries** are reads, so they produce no
  datasets.

## Troubleshooting

- **No datasets in the UI / only the `default` namespace.** Marquez is
  running but hasn't received any events. Usually the Spark Connect server
  your clients use (`$SPARK_CONNECT_HOST`) was started with
  `start-connect.sh`, not with `scripts/start_spark_connect_server.sh`.
  - Check the running server's flags:
    `ps -eo args | grep SparkConnectServer | grep -o 'extraListeners=[^ ]*'`.
    It should print `extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener`.
    If it prints nothing, restart the server with the script and re-run the
    pipeline. Lineage is only recorded for writes made after the restart.
  - Check that `http://localhost:5001/healthcheck` responds.
  - `grep -i openlineage ~/spark-logs/*.out` should show the jar being
    added.
  - In the UI, pick the namespace in the top bar. Jobs are under
    `test_pipeline`, and datasets are under `file` and
    `file:<warehouse dir>` (see above).
- **`OpenLineage callable failed to execute ... REQUIRES_SINGLE_PART_NAMESPACE`
  errors in the server log.** These come from the listener trying to
  analyse dbt's `system.information_schema` metadata queries. The listener
  swallows them, and they don't affect dbt or the lineage of the actual
  writes.
- **Version pins.** The listener version (`OPENLINEAGE_VERSION=1.54.0`) and
  the Spark Connect package (`SPARK_VERSION=4.2.0`) are set at the top of
  the start script. The `_2.13` suffix must match the server's Scala build.
