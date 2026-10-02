"""
Generate one day's worth of random customer/order data into the
'test_pipeline_raw' database of the 'test_pipeline' Spark target.

By default the generated day is (last existing order date) + 1 day, or
today if no orders exist yet. Pass --date to generate a specific day instead.

The order table is replaced on each run, so it only ever holds the generated
day. Customers accumulate. Order IDs are derived from the date
(days since 1970-01-01 * 1000 + n), so they stay unique across days without
looking at earlier data, and re-generating a day reuses that day's IDs.

Connection settings are read from the environment (see .env.example).
Run with the project's venv, e.g.:
    .venv/bin/python scripts/generate_daily_data.py
    .venv/bin/python scripts/generate_daily_data.py --date 2026-09-30
"""

import argparse
import os
import random
from datetime import date, timedelta
from decimal import Decimal

from dotenv import load_dotenv

load_dotenv()

SCHEMA = "test_pipeline_raw"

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
EPOCH = date(1970, 1, 1)


def parse_args():
    parser = argparse.ArgumentParser(description="Generate one day of raw customer/order data.")
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        help="Day to generate (YYYY-MM-DD). Default: the day after the latest order date.",
    )
    return parser.parse_args()


def connect():
    from pyspark.sql import SparkSession

    # Must match the host used by the dev-spark target in profiles.yml,
    # otherwise this writes into a different server than dbt reads from.
    host = os.environ.get("SPARK_CONNECT_HOST", "localhost:15002")
    return SparkSession.builder.remote(f"sc://{host}").getOrCreate()


def ensure_schema(spark):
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


def get_next_day(spark):
    row = spark.sql(f"SELECT MAX(order_date) AS max_date FROM {SCHEMA}.`order`").collect()[0]
    last_day = row["max_date"]
    if last_day is None:
        last_day = date.today() - timedelta(days=1)
    return last_day + timedelta(days=1)


def next_id(spark, table_ref, id_col):
    row = spark.sql(f"SELECT MAX({id_col}) AS max_id FROM {SCHEMA}.{table_ref}").collect()[0]
    return (row["max_id"] or 0) + 1


def random_email(first_name, last_name, customer_id):
    return f"{first_name.lower()}.{last_name.lower()}{customer_id}@example.com"


def create_customers(spark, target_day):
    n = random.randint(*NEW_CUSTOMERS_PER_DAY)
    first_id = next_id(spark, "customer", "customer_id")
    rows = []
    new_ids = []
    for i in range(n):
        first_name = random.choice(FIRST_NAMES)
        last_name = random.choice(LAST_NAMES)
        customer_id = first_id + i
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


def create_orders(spark, target_day):
    customer_ids = [
        row["customer_id"]
        for row in spark.sql(
            f"SELECT customer_id FROM {SCHEMA}.customer "
            f"WHERE signup_date <= DATE'{target_day.isoformat()}'"
        ).collect()
    ]

    n = random.randint(*ORDERS_PER_DAY)
    first_id = (target_day - EPOCH).days * 1000 + 1
    rows = []
    for i in range(n):
        customer_id = random.choice(customer_ids)
        amount = Decimal(str(round(random.uniform(5, 500), 2)))
        status = random.choice(ORDER_STATUSES)
        rows.append((first_id + i, customer_id, target_day, amount, status))

    df = spark.createDataFrame(
        rows,
        schema="order_id INT, customer_id INT, order_date DATE, "
        "amount DECIMAL(10,2), status STRING",
    )
    df.write.insertInto(f"{SCHEMA}.`order`", overwrite=True)
    return n


def main():
    args = parse_args()
    spark = connect()
    ensure_schema(spark)
    target_day = args.date or get_next_day(spark)
    new_customer_ids = create_customers(spark, target_day)
    order_count = create_orders(spark, target_day)
    print(
        f"Generated data for {target_day}: "
        f"{len(new_customer_ids)} new customers, {order_count} orders"
    )


if __name__ == "__main__":
    main()
