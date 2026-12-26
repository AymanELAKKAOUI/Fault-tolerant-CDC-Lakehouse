"""After an experiment: was anything lost or duplicated anywhere in the pipeline?

    py ddia\\reconcile.py
    py ddia\\reconcile.py --tables orders order_items

For each table it compares four numbers:
  postgres      rows in the source (the system of record)
  kafka         change events in the topic (sum of end offsets: snapshot + every insert/update/delete)
  bronze        events in Bronze, plus two duplicate counts:
                  dup_offsets  = rows sharing a Kafka (partition, offset): the sink wrote a record twice
                                 (should always be 0: the Kafka -> Iceberg path is exactly-once)
                  resent       = rows with the same key, change time and operation but a different offset:
                                 Debezium re-sent events after a crash or failover (at-least-once source)
  silver_live   live rows in Silver; equals postgres once medallion_build has run after the experiment
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))
from common import KAFKA_BOOTSTRAP, pg_dsn, trino_connection  # noqa: E402

KEYS = {"customers": ["customer_id"], "products": ["product_id"], "orders": ["order_id"],
        "order_items": ["order_id", "item_no"], "page_views": ["view_id"]}


def kafka_events(topic: str) -> int | str:
    try:
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "reconcile", "enable.auto.commit": False})
        md = c.list_topics(topic, timeout=5)
        total = 0
        for p in md.topics[topic].partitions:
            low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
            total += high   # events ever written: offsets start at 0 and survive retention deleting old segments
        c.close()
        return total
    except Exception as exc:  # noqa: BLE001
        return f"? ({exc.__class__.__name__})"


def main() -> None:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tables", nargs="*", default=list(KEYS))
    args = ap.parse_args()

    with psycopg.connect(pg_dsn()) as conn:
        pg = {t: conn.execute(f"select count(*) from {t}").fetchone()[0] for t in args.tables}
    tconn = trino_connection("bronze")
    cur = tconn.cursor()

    header = f"{'table':<12} {'postgres':>10} {'kafka':>10} {'bronze':>10} {'dup_offsets':>12} {'resent':>8} {'silver_live':>12}  match"
    print(header)
    print("-" * len(header))
    problems = 0
    for t in args.tables:
        keys = ", ".join(KEYS[t])
        try:
            cur.execute(f"""select count(*),
                                   count(*) - (select count(*) from (select distinct _kafka_metadata_partition,
                                                                     _kafka_metadata_offset from {t})),
                                   count(*) - (select count(*) from (select distinct {keys}, "_cdc"."ts", "_cdc"."op" from {t}))
                            from {t}""")
            bronze, dup_offsets, resent = cur.fetchone()
        except Exception as exc:  # noqa: BLE001
            bronze, dup_offsets, resent = f"? {exc.__class__.__name__}", "?", "?"
        try:
            cur.execute(f"select count(*) from lakehouse.silver.silver_{t} where not is_deleted")
            silver = cur.fetchone()[0]
        except Exception:  # noqa: BLE001
            silver = "?"
        match = "yes" if silver == pg[t] else "no (run medallion_build?)"
        if dup_offsets not in (0, "?"):
            problems += 1
            match += "  DUPLICATE OFFSETS"
        print(f"{t:<12} {pg[t]:>10} {str(kafka_events('shop.public.' + t)):>10} {str(bronze):>10} "
              f"{str(dup_offsets):>12} {str(resent):>8} {str(silver):>12}  {match}")
    tconn.close()
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
