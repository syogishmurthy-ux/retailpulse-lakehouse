"""
Act like head office: every few seconds change some prices, add a product, delete one.
Each change lands in Postgres; Debezium picks it up from the write-ahead log.

    python local/scripts/simulate_product_changes.py --rounds 20
"""

import argparse
import random
import time

import psycopg

CONNECTION_STRING = "postgresql://retail:retail@localhost:5432/retailpulse"


def main(rounds: int, pause_seconds: float):
    with psycopg.connect(CONNECTION_STRING, autocommit=True) as connection:
        for round_number in range(1, rounds + 1):
            # Price changes on 5 random products
            connection.execute(
                """
                UPDATE products
                SET unit_price = round((unit_price * (0.85 + random() * 0.35))::numeric, 2), updated_at = now()
                WHERE product_id IN (SELECT product_id FROM products ORDER BY random() LIMIT 5)
                """
            )
            # A new product every round
            new_product_id = f"P{9000 + round_number:04d}"
            connection.execute(
                "INSERT INTO products (product_id, product_name, category, supplier_id, unit_price) VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT (product_id) DO NOTHING",
                (new_product_id, f"New product {round_number}", "snacks", "V001", round(random.uniform(10, 300), 2)),
            )
            # Every 5th round, discontinue a product
            if round_number % 5 == 0:
                connection.execute("DELETE FROM products WHERE product_id = (SELECT product_id FROM products ORDER BY random() LIMIT 1)")
            print(f"round {round_number}: 5 updates, 1 insert{', 1 delete' if round_number % 5 == 0 else ''}")
            time.sleep(pause_seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--pause-seconds", type=float, default=3)
    arguments = parser.parse_args()
    main(arguments.rounds, arguments.pause_seconds)
