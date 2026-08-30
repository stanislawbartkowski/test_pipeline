"""
Generate one day's worth of random customer/order data into the
'raw' schema of the 'test_pipeline' postgres, duckdb, or spark target.

The generated day is always (last existing order date) + 1 day.
If no orders exist yet, the generated day is (today - 1) + 1 day = today.

Connection settings are read from the environment (see .env.example).
Run with the project's venv, e.g.:
    .venv/bin/python scripts/generate_daily_data.py --target postgres
    .venv/bin/python scripts/generate_daily_data.py --target duckdb
    .venv/bin/python scripts/generate_daily_data.py --target spark
"""

import argparse
import os
import random
from datetime import date, timedelta
from decimal import Decimal

from dotenv import load_dotenv

load_dotenv()

SCHEMA = "raw"

FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael",
    "Linda", "David", "Elizabeth", "William", "Barbara", "Richard", "Susan",
    "Joseph", "Jessica", "Thomas", "Sarah", "Charles", "Karen",
]
LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller",
    "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez",
    "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
]
ORDER_STATUSES = ["pending", "shipped", "delivered", "cancelled"]

NEW_CUSTOMERS_PER_DAY = (2, 6)
ORDERS_PER_DAY = (10, 25)


def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate one day of raw customer/order data."
    )
    parser.add_argument(
        "--target",
        choices=["postgres", "duckdb", "spark"],
        default=os.environ.get("DB_TARGET", "postgres"),
        help="Database backend to write to (default: postgres, or $DB_TARGET)",
    )
    return parser.parse_args()


def connect_postgres():
    import psycopg2

    return psycopg2.connect(
        host=os.environ.get("PGHOST", "thinkde"),
        port=int(os.environ.get("PGPORT", 5432)),
        dbname=os.environ.get("PGDATABASE", "orderdata"),
        user=os.environ.get("PGUSER", "dbt"),
        password=os.environ["PGPASSWORD"],
    )


def connect_duckdb():
    import duckdb

    path = os.environ.get("DUCKDB_PATH", "test_pipeline.duckdb")
    return duckdb.connect(path)


def connect_spark():
    from pyspark.sql import SparkSession

    # Must match the `spark.remote` used by the dev-spark target in profiles.yml,
    # otherwise this writes into a different local session than dbt reads from.
    remote = os.environ.get("SPARK_REMOTE", "sc://localhost:15002")
    return SparkSession.builder.remote(remote).enableHiveSupport().getOrCreate()


def ensure_schema_spark(spark):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {SCHEMA}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.customer (
            customer_id INT,
            first_name STRING,
            last_name STRING,
            email STRING,
            signup_date DATE
        ) USING PARQUET
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.`order` (
            order_id INT,
            customer_id INT,
            order_date DATE,
            amount DECIMAL(10, 2),
            status STRING
        ) USING PARQUET
    """)


def get_next_day_spark(spark):
    row = spark.sql(f"SELECT MAX(order_date) AS max_date FROM {SCHEMA}.`order`").collect()[0]
    last_day = row["max_date"]
    if last_day is None:
        last_day = date.today() - timedelta(days=1)
    return last_day + timedelta(days=1)


def next_id_spark(spark, table_ref, id_col):
    row = spark.sql(f"SELECT MAX({id_col}) AS max_id FROM {SCHEMA}.{table_ref}").collect()[0]
    return (row["max_id"] or 0) + 1


def create_customers_spark(spark, target_day):
    n = random.randint(*NEW_CUSTOMERS_PER_DAY)
    next_id = next_id_spark(spark, "customer", "customer_id")
    rows = []
    new_ids = []
    for i in range(n):
        first_name = random.choice(FIRST_NAMES)
        last_name = random.choice(LAST_NAMES)
        customer_id = next_id + i
        rows.append((
            customer_id,
            first_name,
            last_name,
            random_email(first_name, last_name, customer_id),
            target_day,
        ))
        new_ids.append(customer_id)

    df = spark.createDataFrame(
        rows,
        schema="customer_id INT, first_name STRING, last_name STRING, "
        "email STRING, signup_date DATE",
    )
    df.write.insertInto(f"{SCHEMA}.customer")
    return new_ids


def create_orders_spark(spark, target_day):
    customer_ids = [
        row["customer_id"]
        for row in spark.sql(f"SELECT customer_id FROM {SCHEMA}.customer").collect()
    ]

    n = random.randint(*ORDERS_PER_DAY)
    next_id = next_id_spark(spark, "`order`", "order_id")
    rows = []
    for i in range(n):
        customer_id = random.choice(customer_ids)
        amount = Decimal(str(round(random.uniform(5, 500), 2)))
        status = random.choice(ORDER_STATUSES)
        rows.append((next_id + i, customer_id, target_day, amount, status))

    df = spark.createDataFrame(
        rows,
        schema="order_id INT, customer_id INT, order_date DATE, "
        "amount DECIMAL(10,2), status STRING",
    )
    df.write.insertInto(f"{SCHEMA}.`order`")
    return n


def ensure_schema(cur, target):
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

    if target == "duckdb":
        cur.execute(f"CREATE SEQUENCE IF NOT EXISTS {SCHEMA}.customer_id_seq")
        customer_id_col = (
            f"customer_id INTEGER PRIMARY KEY "
            f"DEFAULT nextval('{SCHEMA}.customer_id_seq')"
        )
        cur.execute(f"CREATE SEQUENCE IF NOT EXISTS {SCHEMA}.order_id_seq")
        order_id_col = (
            f"order_id INTEGER PRIMARY KEY "
            f"DEFAULT nextval('{SCHEMA}.order_id_seq')"
        )
    else:
        customer_id_col = "customer_id SERIAL PRIMARY KEY"
        order_id_col = "order_id SERIAL PRIMARY KEY"

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.customer (
            {customer_id_col},
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            email TEXT NOT NULL,
            signup_date DATE NOT NULL
        )
    """)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}."order" (
            {order_id_col},
            customer_id INTEGER NOT NULL REFERENCES {SCHEMA}.customer(customer_id),
            order_date DATE NOT NULL,
            amount NUMERIC(10, 2) NOT NULL,
            status TEXT NOT NULL
        )
    """)


def get_next_day(cur):
    cur.execute(f'SELECT MAX(order_date) FROM {SCHEMA}."order"')
    last_day = cur.fetchone()[0]
    if last_day is None:
        last_day = date.today() - timedelta(days=1)
    return last_day + timedelta(days=1)


def random_email(first_name, last_name, customer_id):
    return f"{first_name.lower()}.{last_name.lower()}{customer_id}@example.com"


def create_customers(cur, target_day, param):
    n = random.randint(*NEW_CUSTOMERS_PER_DAY)
    new_ids = []
    for _ in range(n):
        first_name = random.choice(FIRST_NAMES)
        last_name = random.choice(LAST_NAMES)
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.customer (first_name, last_name, email, signup_date)
            VALUES ({param}, {param}, {param}, {param})
            RETURNING customer_id
            """,
            (first_name, last_name, "placeholder", target_day),
        )
        customer_id = cur.fetchone()[0]
        cur.execute(
            f"UPDATE {SCHEMA}.customer SET email = {param} WHERE customer_id = {param}",
            (random_email(first_name, last_name, customer_id), customer_id),
        )
        new_ids.append(customer_id)
    return new_ids


def create_orders(cur, target_day, param):
    cur.execute(f"SELECT customer_id FROM {SCHEMA}.customer")
    customer_ids = [row[0] for row in cur.fetchall()]

    n = random.randint(*ORDERS_PER_DAY)
    for _ in range(n):
        customer_id = random.choice(customer_ids)
        amount = round(random.uniform(5, 500), 2)
        status = random.choice(ORDER_STATUSES)
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}."order" (customer_id, order_date, amount, status)
            VALUES ({param}, {param}, {param}, {param})
            """,
            (customer_id, target_day, amount, status),
        )
    return n


def main():
    args = parse_args()

    if args.target == "spark":
        spark = connect_spark()
        ensure_schema_spark(spark)
        target_day = get_next_day_spark(spark)
        new_customer_ids = create_customers_spark(spark, target_day)
        order_count = create_orders_spark(spark, target_day)
        print(
            f"[spark] Generated data for {target_day}: "
            f"{len(new_customer_ids)} new customers, {order_count} orders"
        )
        return

    param = "%s" if args.target == "postgres" else "?"
    conn = connect_postgres() if args.target == "postgres" else connect_duckdb()
    try:
        cur = conn.cursor()
        ensure_schema(cur, args.target)
        target_day = get_next_day(cur)
        new_customer_ids = create_customers(cur, target_day, param)
        order_count = create_orders(cur, target_day, param)
        conn.commit()
        print(
            f"[{args.target}] Generated data for {target_day}: "
            f"{len(new_customer_ids)} new customers, {order_count} orders"
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()
