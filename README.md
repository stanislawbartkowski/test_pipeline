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
  ```

  `--target` defaults to `postgres` (or `$DB_TARGET` if set). The duckdb
  target writes to the local file set by `$DUCKDB_PATH` (default
  `test_pipeline.duckdb`), matching the `dev-duckdb` output in
  `profiles.yml`.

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
