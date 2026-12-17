Welcome to your new dbt project!

### Project overview

This project simulates and models a simple orders pipeline:

- `scripts/generate_daily_data.py` generates one day's worth of random
  `customer` and `order` rows into the `test_pipeline_raw` schema that the
  dbt `raw` source reads. `order` is replaced on every run, so it only holds
  the day just generated; `customer` accumulates. By default it generates
  the day after the one currently in `test_pipeline_raw.order` (or today,
  if it's empty). Run it through uv:

  ```
  uv run python scripts/generate_daily_data.py
  uv run python scripts/generate_daily_data.py --date 2026-09-30
  uv run python scripts/generate_daily_data.py --target dev-databricks
  ```

  `--date` generates a specific day instead. Order IDs are derived from
  the date (days since 1970-01-01 × 1000 + n), so they're unique across
  days and re-generating a day reuses its IDs. Backfilled customers (a
  `--date` earlier than the latest `signup_date` in the `customers` mart)
  are skipped by the incremental `customers` model — run
  `dbt build --full-refresh -s customers` afterwards.

  `--target` picks where to write, named after the dbt target that
  reads the data:

  - `dev-spark` (the script's default) connects to
    `sc://$SPARK_CONNECT_HOST` (default `localhost:15002`), the same server
    the `dev-spark` dbt target uses, and writes parquet tables to
    `test_pipeline_raw`.
  - `dev-databricks` writes Delta tables to
    `<DATABRICKS_CATALOG>.test_pipeline_raw` through the SQL warehouse in
    `DATABRICKS_HTTP_PATH`, using the same `.env` settings as the
    `dev-databricks` dbt target. It creates the schema if it's missing.

  The script defaults to `dev-spark`, but dbt's default target is
  `dev-databricks`. Pass matching targets to both.

- `models/staging/raw/` defines the `raw` source (database `test_pipeline_raw`; tables `customer` and
  `order`) and thin staging models (`stg_customer`, `stg_order`) on
  top of it.
- `models/marts/` contains incremental models. `customers` merges new
  rows by `customer_id` based on `signup_date`. Each `orders` run
  replaces the dates present in `test_pipeline_raw.order` (i.e. the last
  generated day) and leaves every other day untouched. On `dev-spark`
  that's `insert_overwrite` on a table partitioned by `order_date`; on
  `dev-databricks` it's an Iceberg table clustered by `customer_id` and
  replaced on `order_date` (see [Databricks target](#databricks-target)).
  **Don't full-refresh `orders`**: raw only holds one day, so a full
  refresh would rebuild the mart from that day alone and lose the rest.
- `models/marts/analytics/order_summary_daily` aggregates `orders` and
  `customers` into a daily summary (order count, revenue, distinct and
  new customers).

A typical workflow is: generate a new day of raw data, then run dbt to
incrementally load and re-aggregate it, using the same target for both:

```
# local Spark Connect server
uv run python scripts/generate_daily_data.py --target dev-spark
uv run dbt run --target dev-spark
uv run dbt test --target dev-spark

# Databricks (dbt's default target; see "Databricks target" below)
uv run python scripts/generate_daily_data.py --target dev-databricks
uv run dbt run
uv run dbt test
```

### Installing dbt and the environment

The project runs on **dbt 2** (the dbt Fusion engine), currently pinned
to `dbt==2.0.20`. It is managed with [uv](https://docs.astral.sh/uv/):

- `pyproject.toml` declares the dependencies (`dbt`, `pyspark-client`
  for the generator script, `python-dotenv`).
- `uv.lock` pins the exact resolved versions.
- `.python-version` sets the Python version (3.14).

You don't need to install dbt globally or create a virtualenv by hand.

**1. Install uv** (once per machine), if `uv --version` doesn't work:

```
brew install uv        # or: curl -LsSf https://astral.sh/uv/install.sh | sh
```

**2. Create the project environment.** From the project root, run:

```
uv sync
```

This creates `.venv/` and installs everything from `uv.lock` into it.
If Python 3.14 isn't installed, uv downloads it. The `dbt` PyPI package
downloads the prebuilt engine binary from dbt Labs' CDN during install,
so the first sync needs network access. Run `uv sync` again whenever
`pyproject.toml` or `uv.lock` changes (for example after a `git pull`).

**3. Set up `.env`:**

```
cp .env.example .env
```

`.env` holds (the `DATABRICKS_*` variables are only needed for the
[Databricks target](#databricks-target)):

- `SPARK_CONNECT_HOST`: the Spark Connect server, default `localhost:15002`.
- `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true`: required, because Spark is still
  an *experimental* adapter in dbt 2. Without it, dbt refuses to load the
  `spark` profile.

Both dbt and the generator script read `.env` automatically. It is
git-ignored, so put local overrides there.

**4. Check the install:**

```
uv run dbt --version   # should print the version pinned in pyproject.toml
uv run dbt parse       # loads the project and the default (dev-databricks) profile
```

`dbt run`, `build` and `test` also need the Spark Connect server to be
running (see [Spark target](#spark-target)).

**Running commands.** Run everything through `uv run`, for example
`uv run dbt build` or `uv run python scripts/generate_daily_data.py`, so it
uses the project's `.venv`. A bare `dbt` on your `PATH` may be a different
install, such as dbt Core from another project's virtualenv. If another
virtualenv is activated in your shell, uv warns that `VIRTUAL_ENV ... does
not match the project environment` and still uses `.venv`. The warning is
harmless; run `deactivate` to silence it.

**Upgrading dbt** (or any other dependency): edit the pin in
`pyproject.toml`, then run:

```
uv lock      # re-resolve and update uv.lock
uv sync      # install the new versions into .venv
uv run dbt --version
```

Commit `pyproject.toml` and `uv.lock` together. dbt prints a
`New version available` notice when a newer release exists. Check the
changelog before bumping, because Spark support in dbt 2 is still
experimental.

### Spark connection details

dbt 2's Spark adapter connects with `method: spark-connect` to
`sc://<host>`, where `host` is `host:port` (from `SPARK_CONNECT_HOST`).
Don't add anything after the port. dbt 2.0.8 needed a `/;user_id=dbt`
suffix to work around a URL-parsing bug; 2.0.20 fixed that bug and now
rejects the suffix (`Could not parse Spark Connect port`).

### Spark target

`dev-spark` in `profiles.yml` connects to a local **Spark Connect
server**. It isn't the default target, so pass `--target dev-spark`. The server must already be running before `dbt run`/`build` or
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

### Databricks target

`dev-databricks` in `profiles.yml` runs dbt against a Databricks SQL
warehouse instead of the local Spark Connect server. It is the **default
target**, so plain `dbt` commands use it:

```
uv run dbt debug
uv run dbt build
```

The target reads its connection settings from `.env` (see `.env.example`):

| Variable | Meaning |
|---|---|
| `DATABRICKS_HOST` | Workspace hostname, without `https://` |
| `DATABRICKS_HTTP_PATH` | SQL warehouse HTTP path (warehouse → *Connection details*). |
| `DATABRICKS_TOKEN` | Personal access token (*Settings → Developer → Access tokens*). Keep it only in `.env`, never in `profiles.yml`. |
| `DATABRICKS_CATALOG` | Unity Catalog catalog for models; defaults to `users` |
| `DATABRICKS_SCHEMA` | Schema for models, e.g. your personal `users.<first>_<last>` schema |

Because `dev-databricks` is the default, these must be set even for
commands like `dbt parse`. `dbt debug` checks the connection, and it starts
the warehouse if it's stopped.

Limitations:

- **Raw data must be generated on Databricks separately.** The `raw`
  source reads `test_pipeline_raw.customer` / `.order` in
  `DATABRICKS_CATALOG`. Fill them with
  `generate_daily_data.py --target dev-databricks`; data generated on the
  Spark Connect server isn't copied over.

Iceberg tables:

- On `dev-databricks`, the mart tables `customers` and `orders` are
  **managed Iceberg v3** tables (`USING ICEBERG`, `'format-version' = '3'`).
  This is set for the whole `marts` folder in `dbt_project.yml`
  (`+table_format` / `+tblproperties`), only when
  `target.type == 'databricks'`; on `dev-spark` they stay plain Spark
  tables, and views in the folder ignore it. When you switch between
  targets, pass `--no-partial-parse` once: dbt's partial-parse cache can
  keep the other target's values. Iceberg v3 on Databricks is in Beta and needs
  DBR 17.3+; external Iceberg readers need Iceberg 1.9.0+.
- dbt 2.0.20 creates `table_format='iceberg'` models as native Iceberg
  tables, not Delta tables with UniForm Iceberg metadata.
  `dbt_project.yml` also sets the `use_managed_iceberg` flag, which the
  override below depends on.
- `macros/apply_tblproperties.sql` overrides the built-in macro. dbt 2.0.20
  still adds the UniForm properties (`delta.enableIcebergCompatV2`, ...) on
  every incremental run, and managed Iceberg tables reject them with
  `MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED`. When `use_managed_iceberg` is
  on, the override removes them. Without the flag the first build works
  but every incremental run fails. Delete the override (and the flag) once
  dbt stops adding them.
- **Managed Iceberg shim** (`macros/managed_iceberg_shim.sql`). For managed
  Iceberg models on Databricks, it separates the replace columns from the
  table layout:
  - `partition_by` is always the `REPLACE ON` column list for
    `incremental_strategy='insert_overwrite'`
    (`INSERT INTO ... REPLACE ON (t.col <=> s.col ...)`).
  - If `liquid_clustered_by` (or `auto_liquid_cluster=true`) is set, the
    table is created `CLUSTER BY` those columns and `PARTITIONED BY` is
    left out. Otherwise it's `PARTITIONED BY` the `partition_by` columns,
    as before.

  Without the shim, dbt turns `partition_by` into `PARTITIONED BY` (which
  Databricks rejects together with `CLUSTER BY`) and replaces on
  `partition_by` + `liquid_clustered_by`. The shim overrides the built-in
  `partition_cols` and `get_insert_replace_on_sql` macros. Other targets,
  Delta tables and Iceberg models without clustering render as before.
  `orders` uses it: `partition_by=['order_date']` (replace column) and, on
  Databricks, `liquid_clustered_by=['customer_id']`. Adding or changing
  `liquid_clustered_by` on an existing table is applied with
  `ALTER TABLE ... CLUSTER BY`; no full refresh is needed.
- An existing Delta table isn't converted in place. Switching a model to
  Iceberg needs `--full-refresh`, and the README warning about
  full-refreshing `orders` (it loses all days but the latest) applies.

### Lineage (OpenLineage)

Lineage is captured by the OpenLineage Spark listener on the Spark Connect
server and viewed in Marquez (`docker compose up -d`, then
`scripts/start_spark_connect_server.sh`). See [OPENLINEAGE.md](OPENLINEAGE.md)
for setup, configuration and limitations.

### Using the starter project

Try running the following commands:
- uv run dbt run --target dev-spark
- uv run dbt test --target dev-spark


### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices
