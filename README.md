Welcome to your new dbt project!

### Project overview

This project simulates and models a simple orders pipeline:

- `scripts/generate_daily_data.py` generates one day's worth of random
  `customer` and `order` rows and inserts them into the `raw` schema of
  either the postgres or duckdb target. Each run picks up where the last
  one left off: it looks at `MAX(order_date)` already in `raw."order"`
  and generates data for the following day (or for today, if no data
  exists yet). Run it with the project's venv:

  ```
  .venv/bin/python scripts/generate_daily_data.py --target postgres
  .venv/bin/python scripts/generate_daily_data.py --target duckdb
  .venv/bin/python scripts/generate_daily_data.py --target spark
  ```

  `--target` defaults to `postgres` (or `$DB_TARGET` if set). The duckdb
  target writes to the local file set by `$DUCKDB_PATH` (default
  `test_pipeline.duckdb`), matching the `dev-duckdb` output in
  `profiles.yml`. The spark target writes to the `raw` database on the
  shared Spark Connect server (see "Spark target" below) and must match
  the `spark.remote` URL used by `dev-spark` in `profiles.yml`
  (`$SPARK_REMOTE`, default `sc://localhost:15002`).

- `models/staging/raw/` defines the `raw` source (`customer` and
  `order`) and thin staging models (`stg_customer`, `stg_order`) on
  top of it.
- `models/marts/` contains incremental models (`customers`, `orders`)
  that load new rows on each run based on `signup_date`/`order_date`.
- `models/marts/analytics/order_summary_daily` aggregates `orders` and
  `customers` into a daily summary (order count, revenue, distinct and
  new customers).

A typical workflow is: generate a new day of raw data, then run dbt to
incrementally load and re-aggregate it:

```
.venv/bin/python scripts/generate_daily_data.py
.venv/bin/dbt run
.venv/bin/dbt test
```

### Spark target

`dev-spark` in `profiles.yml` connects via `method: session` to a local
**Spark Connect server**, not an ephemeral in-process session. The server
must already be running before `dbt run`/`build --target dev-spark` or
`generate_daily_data.py --target spark` will work — otherwise you'll get
connection errors trying to reach `sc://localhost:15002`.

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

Because dbt-spark's `session` method resolves the connection target from
PySpark's own defaults (not from `profiles.yml`'s `spark.remote` alone),
any other Spark/PySpark process you start manually on this host — the
generator script included — must connect to the same
`sc://localhost:15002` URL, or it will silently create/read data in a
different local session than dbt uses.

Model contracts under `models/marts/` use
`{{ 'string' if target.type == 'spark' else 'text' }}` for string
columns instead of a bare `text` literal, since Spark SQL doesn't
recognize `text` as a type name (it wants `string`) while Postgres and
DuckDB both accept `text`. Keep new contracted string columns consistent
with this pattern.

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
