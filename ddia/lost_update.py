"""E10 (source side): lost updates in PostgreSQL (DDIA ch. 8, pp. 396-398).

    py ddia\\lost_update.py --method naive
    py ddia\\lost_update.py --method atomic
    py ddia\\lost_update.py --method for_update
    py ddia\\lost_update.py --method repeatable_read

Two sessions each sell N units of the same product at the same time.
  naive            read the stock, then write stock - 1 (READ COMMITTED, Postgres's default): updates get lost
  atomic           UPDATE products SET stock = stock - 1: the database does the read-modify-write itself
  for_update       SELECT ... FOR UPDATE locks the row between the read and the write
  repeatable_read  naive, at REPEATABLE READ: Postgres aborts the second writer (serialization error) and we retry
The product row used is 'lost_update_probe' (its changes also flow through CDC into Bronze).
"""
from __future__ import annotations

import argparse
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))
from common import pg_dsn  # noqa: E402

PID = "lost_update_probe"


def worker(method: str, n: int, retries: list[int]) -> None:
    import psycopg

    with psycopg.connect(pg_dsn()) as conn:
        if method == "repeatable_read":
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        for _ in range(n):
            while True:
                try:
                    with conn.transaction():
                        if method == "atomic":
                            conn.execute("update products set stock = stock - 1 where product_id = %s", (PID,))
                        else:
                            lock = " for update" if method == "for_update" else ""
                            stock = conn.execute(f"select stock from products where product_id = %s{lock}", (PID,)).fetchone()[0]
                            time.sleep(0.002)  # widen the race window a little, as a busy server would
                            conn.execute("update products set stock = %s where product_id = %s", (stock - 1, PID))
                    break
                except psycopg.errors.SerializationFailure:
                    retries.append(1)


def main() -> None:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--method", choices=["naive", "atomic", "for_update", "repeatable_read"], default="naive")
    ap.add_argument("-n", type=int, default=200, help="units sold by each of the two sessions")
    args = ap.parse_args()
    start = 10_000
    with psycopg.connect(pg_dsn()) as conn:
        conn.execute("""insert into products (product_id, category, list_price_cents, stock)
                        values (%s, 'test', 100, %s)
                        on conflict (product_id) do update set stock = excluded.stock""", (PID, start))
    retries: list[int] = []
    threads = [threading.Thread(target=worker, args=(args.method, args.n, retries)) for _ in range(2)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    with psycopg.connect(pg_dsn()) as conn:
        final = conn.execute("select stock from products where product_id = %s", (PID,)).fetchone()[0]
    expected = start - 2 * args.n
    print(f"method={args.method}: expected stock {expected}, actual {final}, "
          f"lost updates {final - expected}, serialization retries {len(retries)}, {time.time() - t0:.1f} s")


if __name__ == "__main__":
    main()
