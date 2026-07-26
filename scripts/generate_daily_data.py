"""
Generate one day's worth of random customer/order data into the
'raw' schema of the 'test_pipeline' postgres target.

The generated day is always (last existing order date) + 1 day.
If no orders exist yet, the generated day is (today - 1) + 1 day = today.

Connection settings are read from the environment (see .env.example).
Run with the project's venv, e.g.:
    .venv/bin/python scripts/generate_daily_data.py
"""

import os
import random
from datetime import date, timedelta

import psycopg2
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.environ.get("PGHOST", "thinkde"),
    "port": int(os.environ.get("PGPORT", 5432)),
    "dbname": os.environ.get("PGDATABASE", "orderdata"),
    "user": os.environ.get("PGUSER", "dbt"),
    "password": os.environ["PGPASSWORD"],
}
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


def ensure_schema(cur):
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.customer (
            customer_id SERIAL PRIMARY KEY,
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            email TEXT NOT NULL,
            signup_date DATE NOT NULL
        )
    """)
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}."order" (
            order_id SERIAL PRIMARY KEY,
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


def create_customers(cur, target_day):
    n = random.randint(*NEW_CUSTOMERS_PER_DAY)
    new_ids = []
    for _ in range(n):
        first_name = random.choice(FIRST_NAMES)
        last_name = random.choice(LAST_NAMES)
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.customer (first_name, last_name, email, signup_date)
            VALUES (%s, %s, %s, %s)
            RETURNING customer_id
            """,
            (first_name, last_name, "placeholder", target_day),
        )
        customer_id = cur.fetchone()[0]
        cur.execute(
            f"UPDATE {SCHEMA}.customer SET email = %s WHERE customer_id = %s",
            (random_email(first_name, last_name, customer_id), customer_id),
        )
        new_ids.append(customer_id)
    return new_ids


def create_orders(cur, target_day):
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
            VALUES (%s, %s, %s, %s)
            """,
            (customer_id, target_day, amount, status),
        )
    return n


def main():
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        with conn:
            with conn.cursor() as cur:
                ensure_schema(cur)
                target_day = get_next_day(cur)
                new_customer_ids = create_customers(cur, target_day)
                order_count = create_orders(cur, target_day)
        print(
            f"Generated data for {target_day}: "
            f"{len(new_customer_ids)} new customers, {order_count} orders"
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
