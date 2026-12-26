"""T1: one line per layer, every second: who leads, who lags, who is down.

    py ddia\\platform_monitor.py
    py ddia\\platform_monitor.py --interval 2 --no-trino

Postgres  role of pg1..pg3, sync state and replay lag of each standby, lag of Debezium's slot
Kafka     brokers in the cluster, leader and in-sync replicas of shop.public.orders partition 0
Connect   which worker answers, state of the CDC and sink connectors and where their tasks run
MinIO     liveness of each node, and whether the cluster still has read and write quorum
Bronze    age of the newest sink commit and of the newest writer probe visible in Bronze (freshness)

Every sample is appended to ddia/logs/monitor.csv for plot_timeline.py.
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))
from common import (CONNECT_URLS, KAFKA_BOOTSTRAP, MINIO_LB, MINIO_NODES, PG_PORTS,  # noqa: E402
                    pg_node_dsn, trino_connection)

LOGS = Path(__file__).resolve().parent / "logs"
FIELDS = ["ts", "pg1", "pg2", "pg3", "pg_primary", "pg_standbys", "max_replay_lag_s", "cdc_slot_active",
          "cdc_slot_lag_mb", "kafka_brokers", "orders_p0_leader", "orders_p0_isr", "connect_workers",
          "cdc_state", "sink_state", "sink_tasks_on", "minio1", "minio2", "minio3", "minio_write_quorum",
          "minio_read_quorum", "bronze_commit_age_s", "probe_freshness_s"]


def check_postgres() -> dict:
    import psycopg

    out: dict = {"pg_standbys": "", "max_replay_lag_s": "", "cdc_slot_active": "", "cdc_slot_lag_mb": ""}
    primary = None
    for port, name in PG_PORTS.items():
        try:
            with psycopg.connect(pg_node_dsn(port), autocommit=True) as conn:
                in_recovery = conn.execute("select pg_is_in_recovery()").fetchone()[0]
                out[name] = "standby" if in_recovery else "primary"
                if not in_recovery:
                    primary = name
                    rows = conn.execute("""select application_name, sync_state,
                                                  coalesce(extract(epoch from replay_lag), 0)
                                           from pg_stat_replication order by 1""").fetchall()
                    out["pg_standbys"] = " ".join(f"{a}:{s}" for a, s, _ in rows)
                    out["max_replay_lag_s"] = f"{max([float(r[2]) for r in rows], default=0):.3f}"
                    slot = conn.execute("""select active, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)
                                           from pg_replication_slots where slot_name = 'debezium_shop'""").fetchone()
                    if slot:
                        out["cdc_slot_active"] = int(slot[0])
                        out["cdc_slot_lag_mb"] = f"{float(slot[1] or 0) / 1e6:.2f}"
        except Exception:  # noqa: BLE001
            out[name] = "DOWN"
    out["pg_primary"] = primary or "NONE"
    return out


def check_kafka() -> dict:
    try:
        from confluent_kafka.admin import AdminClient

        md = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP, "socket.timeout.ms": 1000}).list_topics(timeout=1.5)
        brokers = ",".join(str(b) for b in sorted(md.brokers))
        topic = md.topics.get("shop.public.orders")
        p0 = topic.partitions.get(0) if topic else None
        return {"kafka_brokers": brokers, "orders_p0_leader": p0.leader if p0 else "",
                "orders_p0_isr": ",".join(str(i) for i in sorted(p0.isrs)) if p0 else ""}
    except Exception:  # noqa: BLE001
        return {"kafka_brokers": "DOWN", "orders_p0_leader": "", "orders_p0_isr": ""}


def check_connect() -> dict:
    out = {"connect_workers": "", "cdc_state": "?", "sink_state": "?", "sink_tasks_on": ""}
    alive = []
    for i, url in enumerate(CONNECT_URLS, start=1):
        try:
            requests.get(url, timeout=1).raise_for_status()
            alive.append(f"connect{i}")
        except requests.RequestException:
            pass
    out["connect_workers"] = ",".join(alive) or "DOWN"
    for url in CONNECT_URLS:
        try:
            st = requests.get(f"{url}/connectors?expand=status", timeout=2).json()
        except requests.RequestException:
            continue
        cdc, sink = st.get("shop-cdc", {}).get("status"), st.get("lakehouse-sink", {}).get("status")
        if cdc:
            out["cdc_state"] = cdc["connector"]["state"] + "/" + ",".join(t["state"] for t in cdc["tasks"])
        if sink:
            out["sink_state"] = sink["connector"]["state"] + "/" + ",".join(t["state"] for t in sink["tasks"])
            out["sink_tasks_on"] = ",".join(sorted({t["worker_id"].split(":")[0] for t in sink["tasks"]}))
        break
    return out


def check_minio() -> dict:
    out = {}
    for name, url in MINIO_NODES.items():
        try:
            out[name] = "up" if requests.get(f"{url}/minio/health/live", timeout=1).status_code == 200 else "DOWN"
        except requests.RequestException:
            out[name] = "DOWN"
    for key, path in (("minio_write_quorum", "/minio/health/cluster"), ("minio_read_quorum", "/minio/health/cluster/read")):
        try:
            out[key] = int(requests.get(MINIO_LB + path, timeout=1).status_code == 200)
        except requests.RequestException:
            out[key] = 0
    return out


class BronzeWatch:
    """Bronze is checked every few seconds only: each check is a Trino query."""

    def __init__(self, every: float):
        self.every, self.next, self.last = every, 0.0, {"bronze_commit_age_s": "", "probe_freshness_s": ""}

    def __call__(self) -> dict:
        if time.time() < self.next:
            return self.last
        self.next = time.time() + self.every
        try:
            conn = trino_connection("bronze")
            cur = conn.cursor()
            cur.execute("""select date_diff('millisecond', max(committed_at), current_timestamp) / 1000.0
                           from "page_views$snapshots" """)
            commit_age = cur.fetchone()[0]
            cur.execute("""select date_diff('millisecond', max(viewed_at), current_timestamp) / 1000.0
                           from page_views where page = '__probe'
                           and _ingest_ts > current_timestamp - interval '30' minute""")
            probe_age = cur.fetchone()[0]
            conn.close()
            self.last = {"bronze_commit_age_s": f"{commit_age:.1f}" if commit_age is not None else "",
                         "probe_freshness_s": f"{probe_age:.1f}" if probe_age is not None else ""}
        except Exception:  # noqa: BLE001
            self.last = {"bronze_commit_age_s": "?", "probe_freshness_s": "?"}
        return self.last


def render(row: dict) -> str:
    return (f"{row['ts'][11:19]} | PG pg1={row['pg1']:<7} pg2={row['pg2']:<7} pg3={row['pg3']:<7} "
            f"[{row['pg_standbys']}] lag={row['max_replay_lag_s']}s slot={row['cdc_slot_lag_mb']}MB"
            f"\n         | KAFKA brokers={row['kafka_brokers']} orders-p0 leader={row['orders_p0_leader']} isr={row['orders_p0_isr']}"
            f"\n         | CONNECT {row['connect_workers']} cdc={row['cdc_state']} sink={row['sink_state']} on {row['sink_tasks_on']}"
            f"\n         | MINIO {row['minio1']}/{row['minio2']}/{row['minio3']} write={row['minio_write_quorum']} read={row['minio_read_quorum']}"
            f" | BRONZE commit age={row['bronze_commit_age_s']}s probe freshness={row['probe_freshness_s']}s\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--trino-every", type=float, default=5.0)
    ap.add_argument("--no-trino", action="store_true")
    ap.add_argument("--log", type=Path, default=LOGS / "monitor.csv")
    args = ap.parse_args()
    args.log.parent.mkdir(parents=True, exist_ok=True)
    bronze = BronzeWatch(args.trino_every)
    checks = [check_postgres, check_kafka, check_connect, check_minio]
    if not args.no_trino:
        checks.append(bronze)
    with args.log.open("a", newline="") as f, ThreadPoolExecutor(max_workers=len(checks)) as pool:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        if f.tell() == 0:
            w.writeheader()
        try:
            while True:
                t0 = time.time()
                row = {"ts": datetime.now(timezone.utc).isoformat()}
                for result in pool.map(lambda c: c(), checks):
                    row.update(result)
                for k in FIELDS:
                    row.setdefault(k, "")
                w.writerow(row)
                f.flush()
                print(render(row))
                time.sleep(max(0.0, args.interval - (time.time() - t0)))
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
