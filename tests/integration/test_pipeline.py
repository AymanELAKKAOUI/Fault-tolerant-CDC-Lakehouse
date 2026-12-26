"""Integration tests IT1-IT5 against the running platform.

    py -m pytest -m integration tests/integration -v

Prerequisites: all profiles up, both connectors registered, Silver/Gold built once.
IT2 and IT4 start Airflow's medallion_build (docker exec into the scheduler) and wait for it, so they take a
few minutes. Stop the generator before IT4.
"""
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from common import load_env, pg_dsn, trino_connection

pytestmark = pytest.mark.integration
COMMIT_S = int(load_env().get("ICEBERG_COMMIT_INTERVAL_MS", "60000")) / 1000
WAIT = 4 * COMMIT_S + 60   # under load a commit can slip to the next interval or later (seen 2 min apart on the laptop)


def wait_until(fn, timeout, every=5):
    deadline = time.time() + timeout
    while True:
        value = fn()
        if value or time.time() > deadline:
            return value
        time.sleep(every)


@pytest.fixture(scope="module")
def pg():
    psycopg = pytest.importorskip("psycopg")
    try:
        conn = psycopg.connect(pg_dsn(), autocommit=True)
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def trino():
    pytest.importorskip("trino")
    conn = trino_connection("bronze")
    yield conn.cursor()
    conn.close()


def scalar(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def rebuild_silver_and_gold():
    """Starts a medallion_build run in Airflow (it waits behind a running one: max_active_runs=1).
    With DBT_LOCAL=1 and dbt-trino installed on Windows, runs dbt directly instead."""
    import subprocess
    if os.environ.get("DBT_LOCAL") == "1":
        project = os.path.join(os.path.dirname(__file__), "..", "..", "dbt", "lakehouse")
        subprocess.run(["dbt", "build", "--select", "silver", "gold", "--profiles-dir", "."], cwd=project, check=True)
        return
    subprocess.run(["docker", "exec", "csc5355-airflow-scheduler-1", "airflow", "dags", "trigger", "medallion_build"],
                   check=False, capture_output=True)


def make_orders(pg, n, tag):
    cust, prod = pg.execute("select (select customer_id from customers limit 1), (select product_id from products limit 1)").fetchone()
    ids = []
    for _ in range(n):
        oid = uuid.uuid4().hex
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        pg.execute("""insert into orders (order_id, customer_id, status, purchased_at, total_cents, item_count, run_id)
                      values (%s, %s, 'created', %s, 1234, 1, %s)""", (oid, cust, now, tag))
        pg.execute("""insert into order_items (order_id, item_no, product_id, price_cents, freight_cents)
                      values (%s, 1, %s, 1000, 234)""", (oid, prod))
        ids.append(oid)
    return ids


def test_it1_inserts_reach_bronze(pg, trino):
    tag = f"it1-{uuid.uuid4().hex[:8]}"
    make_orders(pg, 20, tag)
    found = wait_until(lambda: scalar(trino, f"select count(*) from orders where run_id = '{tag}' and \"_cdc\".op = 'I'") == 20, WAIT)
    assert found, f"20 inserts did not reach Bronze within {WAIT:.0f} s"


def test_it2_updates_and_deletes_reach_silver(pg, trino):
    tag = f"it2-{uuid.uuid4().hex[:8]}"
    a, b = make_orders(pg, 2, tag)
    pg.execute("update orders set status = 'approved' where order_id = %s", (a,))
    pg.execute("delete from orders where order_id = %s", (b,))
    assert wait_until(lambda: scalar(trino, f"select count(*) from orders where order_id in ('{a}', '{b}')") >= 4, WAIT)
    rebuild_silver_and_gold()
    ok = wait_until(lambda: scalar(trino, f"""select count(*) from lakehouse.silver.silver_orders
                                              where (order_id = '{a}' and status = 'approved' and not is_deleted)
                                                 or (order_id = '{b}' and is_deleted)""") == 2, 30 * 60, every=30)
    assert ok, "Silver did not reflect the update and the delete (is medallion_build running?)"


def test_it3_schema_evolution(pg, trino):
    pg.execute("alter table orders add column if not exists coupon_code text")
    tag = f"it3-{uuid.uuid4().hex[:8]}"
    oid = make_orders(pg, 1, tag)[0]
    pg.execute("update orders set coupon_code = 'WELCOME10' where order_id = %s", (oid,))

    def bronze_has_coupon():
        trino.execute("describe orders")
        if "coupon_code" not in [r[0] for r in trino.fetchall()]:
            return False
        return scalar(trino, f"select count(*) from orders where order_id = '{oid}' and coupon_code = 'WELCOME10'") == 1

    ok = wait_until(bronze_has_coupon, WAIT)
    assert ok, "the new column did not appear in Bronze (iceberg.tables.evolve-schema-enabled)"


def test_it4_totals_match_between_postgres_and_gold(pg, trino):
    """Run it with the generator stopped: live status changes would move the totals during the build."""
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=30)).replace(tzinfo=None, microsecond=0)
    pg_total = pg.execute("""select coalesce(sum(i.price_cents), 0) from order_items i join orders o using (order_id)
                             where o.status not in ('canceled', 'unavailable') and o.purchased_at < %s""",
                          (cutoff,)).fetchone()[0]
    rebuild_silver_and_gold()

    def gold_total():
        return scalar(trino, f"""select coalesce(sum(price_cents), 0) from lakehouse.gold.fact_order_lines
                                 where status not in ('canceled', 'unavailable')
                                   and purchased_at < timestamp '{cutoff:%Y-%m-%d %H:%M:%S} UTC'""")

    matched = wait_until(lambda: gold_total() == pg_total, 20 * 60, every=30)
    assert matched, f"Gold total {gold_total()} != Postgres total {pg_total} after 20 min"


def test_it5_no_kafka_record_written_twice(trino):
    for t in ("customers", "products", "orders", "order_items", "page_views"):
        dup = scalar(trino, f"""select count(*) - (select count(*) from (select distinct _kafka_metadata_partition,
                                _kafka_metadata_offset from {t})) from {t}""")
        assert dup == 0, f"{t}: {dup} Kafka records written twice to Bronze"
