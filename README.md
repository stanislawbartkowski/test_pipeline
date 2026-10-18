Welcome to your new dbt project!

### Project overview

This project simulates and models a simple orders pipeline:

- `scripts/generate_daily_data.py` generates one day's worth of random
  `customer` and `order` rows into the `test_pipeline_raw` database on the
  Spark Connect server. `order` is replaced on every run, so it only holds
  the day just generated; `customer` accumulates. By default it generates
  the day after the one currently in `test_pipeline_raw.order` (or today,
  if it's empty). Run it through uv:

  ```
  uv run python scripts/generate_daily_data.py
  uv run python scripts/generate_daily_data.py --date 2026-09-30
  ```

  `--date` generates a specific day instead. Order IDs are derived from
  the date (days since 1970-01-01 × 1000 + n), so they're unique across
  days and re-generating a day reuses its IDs. Backfilled customers (a
  `--date` earlier than the latest `signup_date` in the `customers` mart)
  are skipped by the incremental `customers` model — run
  `dbt build --full-refresh -s customers` afterwards.

  It connects to `sc://$SPARK_CONNECT_HOST` (default `localhost:15002`),
  the same server the `dev-spark` target in `profiles.yml` uses.

- `models/staging/raw/` defines the `raw` source (database `test_pipeline_raw`; tables `customer` and
  `order`) and thin staging models (`stg_customer`, `stg_order`) on
  top of it.
- `models/marts/` contains incremental models. `customers` merges new
  rows by `customer_id` based on `signup_date`. `orders` is a parquet
  table partitioned by `order_date` using the `insert_overwrite`
  strategy: each run replaces the partitions for the dates present in
  `test_pipeline_raw.order` (i.e. the last generated day) and leaves
  every other day untouched.
  **Don't full-refresh `orders`**: raw only holds one day, so a full
  refresh would rebuild the mart from that day alone and lose the rest.
- `models/marts/analytics/order_summary_daily` aggregates `orders` and
  `customers` into a daily summary (order count, revenue, distinct and
  new customers).

A typical workflow is: generate a new day of raw data, then run dbt to
incrementally load and re-aggregate it:

```
uv run python scripts/generate_daily_data.py
uv run dbt run
uv run dbt test
```

### dbt version

The project runs on **dbt 2** and is managed with
[uv](https://docs.astral.sh/uv/). Dependencies are declared in
`pyproject.toml` and pinned in `uv.lock`; the Python version is in
`.python-version`. To create or update the `.venv`:

```
uv sync
```

(The `dbt` PyPI package downloads the prebuilt engine wheel from dbt
Labs' CDN at install time.) Use `uv run <cmd>` to run anything in the
project environment. To bump a dependency, edit its pin in
`pyproject.toml` and run `uv lock`.

Spark is still an *experimental* adapter
in dbt 2, so `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true` must be set (it's in
`.env.example`; copy that to `.env`, which both dbt and the generator script load automatically).

dbt 2's Spark adapter connects with `method: spark-connect`. It builds the
URL as `sc://<host>/`, and its own parser rejects that trailing `/` unless
a `;key=value` parameter follows — which is why `profiles.yml` puts the
port and `;user_id=dbt` inside `host`. Keep that suffix if you change the
host.

### Spark target

`dev-spark` in `profiles.yml` connects to a local **Spark Connect
server**. The server must already be running before `dbt run`/`build` or
`generate_daily_data.py` will work — otherwise you'll get connection
errors trying to reach `sc://localhost:15002`.

Start/stop it with the wrapper scripts in `~/.local/bin`:

```
start-connect.sh   # starts the shared Spark Connect server on port 15002
stop-connect.sh    # stops it
```

These wrap `$SPARK_HOME/sbin/{start,stop}-connect-server.sh` with the
project's log/pid dirs (`~/spark-logs`, `~/spark-pid`) and its persistent
Hive metastore/warehouse (`~/spark-metastore_db`, `~/spark-warehouse`),
so data written in one session (e.g. by the generator script) is still
there for dbt in the next. `start-connect.sh` also passes
`--conf spark.driver.extraJavaOptions="-Djdk.lang.Process.launchMechanism=FORK"` —
without it, this JDK/environment combination fails to spawn its internal
process-spawn helper, and any statement that needs to create a new
directory (e.g. `CREATE DATABASE`) errors with
`Cannot run program "chmod": Failed to exec spawn helper`. If you ever
recreate these scripts from scratch, keep that flag.

The server is shared: other databases (`analytics`, `orders`,
`partitioned_mart`, `partitioned_raw`, `tpc_raw`, ...) may already live on
it from other work. Restarting it is disruptive to anyone else using it —
check before stopping it.

Any other Spark/PySpark process you start manually on this host — the
generator script included — must connect to the same server
(`$SPARK_CONNECT_HOST`), or it will create/read data somewhere other
than where dbt does.

### Lineage (OpenLineage)

Lineage is captured by the OpenLineage Spark listener on the Spark Connect
server and viewed in Marquez (`docker compose up -d`, then
`scripts/start_spark_connect_server.sh`). See [OPENLINEAGE.md](OPENLINEAGE.md)
for setup, configuration and limitations.

### Using the starter project

Try running the following commands:
- dbt run
- dbt test


### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
