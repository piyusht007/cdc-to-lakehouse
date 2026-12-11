"""Generate a stream of inserts / updates / deletes against the demo Postgres.

    pip install "psycopg[binary]>=3.1"
    python scripts/mutator.py --ops 200 --rate 5
    python scripts/mutator.py --add-column     # schema drift: ALTER TABLE customers ADD loyalty_tier
    python scripts/mutator.py --burst-updates 103 --count 20   # hot-key update storm

Connection settings come from PG* environment variables (defaults match docker-compose).
"""

from __future__ import annotations

import argparse
import os
import random
import time

import psycopg

STATUSES = ["NEW", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"]
FIRST = ["Asha", "Ben", "Chen", "Dana", "Eli", "Fatima", "Goran", "Hana", "Ivan", "Jia"]
LAST = ["Rao", "Ortiz", "Wei", "Smith", "Kowalski", "Haddad", "Novak", "Sato", "Petrov", "Lin"]
COUNTRIES = ["IN", "US", "SG", "DE", "BR", "JP", "GB"]


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "shop"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"),
        autocommit=True,
    )


def random_ids(cur, table: str) -> list[int]:
    cur.execute(f"SELECT id FROM {table}")  # noqa: S608 - fixed table names only
    return [r[0] for r in cur.fetchall()]


def insert_customer(cur, rng: random.Random) -> str:
    first, last = rng.choice(FIRST), rng.choice(LAST)
    email = f"{first}.{last}.{rng.randint(1, 9999)}@example.com".lower()
    cur.execute(
        "INSERT INTO customers (name, email, country) VALUES (%s, %s, %s) RETURNING id",
        (f"{first} {last}", email, rng.choice(COUNTRIES)),
    )
    return f"insert customer {cur.fetchone()[0]}"


def insert_order(cur, rng: random.Random) -> str:
    customers = random_ids(cur, "customers")
    if not customers:
        return insert_customer(cur, rng)
    cur.execute(
        "INSERT INTO orders (customer_id, status, amount) VALUES (%s, 'NEW', %s) RETURNING id",
        (rng.choice(customers), round(rng.uniform(5, 500), 2)),
    )
    return f"insert order {cur.fetchone()[0]}"


def update_order(cur, rng: random.Random) -> str:
    ids = random_ids(cur, "orders")
    if not ids:
        return insert_order(cur, rng)
    oid = rng.choice(ids)
    cur.execute(
        "UPDATE orders SET status = %s, updated_at = now() WHERE id = %s",
        (rng.choice(STATUSES), oid),
    )
    return f"update order {oid}"


def update_customer(cur, rng: random.Random) -> str:
    ids = random_ids(cur, "customers")
    cid = rng.choice(ids)
    cur.execute(
        "UPDATE customers SET country = %s, updated_at = now() WHERE id = %s",
        (rng.choice(COUNTRIES), cid),
    )
    return f"update customer {cid}"


def delete_order(cur, rng: random.Random) -> str:
    ids = random_ids(cur, "orders")
    if len(ids) < 3:
        return insert_order(cur, rng)
    oid = rng.choice(ids)
    cur.execute("DELETE FROM orders WHERE id = %s", (oid,))
    return f"delete order {oid}"


OPS = [(insert_order, 4), (update_order, 5), (insert_customer, 1), (update_customer, 2), (delete_order, 1)]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ops", type=int, default=100, help="number of random operations")
    p.add_argument("--rate", type=float, default=5.0, help="operations per second (0 = as fast as possible)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--add-column", action="store_true", help="add customers.loyalty_tier and populate it")
    p.add_argument("--burst-updates", type=int, metavar="ORDER_ID", help="rapid updates to one order")
    p.add_argument("--count", type=int, default=20)
    args = p.parse_args()

    rng = random.Random(args.seed)
    with connect() as conn, conn.cursor() as cur:
        if args.add_column:
            cur.execute("ALTER TABLE customers ADD COLUMN IF NOT EXISTS loyalty_tier TEXT")
            cur.execute(
                "UPDATE customers SET loyalty_tier = (ARRAY['bronze','silver','gold'])[1 + (id % 3)],"
                " updated_at = now()"
            )
            print(f"schema drift applied, {cur.rowcount} customers updated")
            return
        if args.burst_updates is not None:
            for i in range(args.count):
                cur.execute(
                    "UPDATE orders SET status = %s, updated_at = now() WHERE id = %s",
                    (STATUSES[i % len(STATUSES)], args.burst_updates),
                )
            print(f"{args.count} updates to order {args.burst_updates}")
            return

        funcs = [f for f, _ in OPS]
        weights = [w for _, w in OPS]
        for i in range(args.ops):
            print(f"[{i + 1}/{args.ops}] {rng.choices(funcs, weights)[0](cur, rng)}")
            if args.rate > 0:
                time.sleep(1.0 / args.rate)


if __name__ == "__main__":
    main()
