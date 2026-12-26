"""T2: steady, timed writes to the source database during an experiment.

    py ddia\\writer.py                     # retry mode: a failed write reconnects and retries until it succeeds
    py ddia\\writer.py --mode raw          # one attempt per write with a 5 s deadline: every error is visible (E4, E5)
    py ddia\\writer.py --interval 0.2      # 5 writes per second

Each write inserts one probe row into page_views (page = '__probe', viewed_at = now). The monitor (T1)
watches when the newest probe reaches Bronze, which gives the pipeline's end-to-end freshness.
The connection string lists all three Postgres nodes with target_session_attrs=read-write, so after a
failover the writer lands on the new primary by itself. Every write is logged to ddia/logs/writer.csv;
Ctrl+C prints a summary with the longest gap between two committed writes (the unavailability window).
"""
from __future__ import annotations

import argparse
import csv
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "generator"))
from common import node_of, pg_dsn  # noqa: E402

LOGS = Path(__file__).resolve().parent / "logs"


def now() -> datetime:
    return datetime.now(timezone.utc)


def main() -> None:
    import psycopg

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["retry", "raw"], default="retry")
    ap.add_argument("--interval", type=float, default=0.5, help="seconds between writes")
    ap.add_argument("--timeout", type=float, default=5.0, help="per-attempt deadline in raw mode (s)")
    ap.add_argument("--log", type=Path, default=LOGS / "writer.csv")
    args = ap.parse_args()
    args.log.parent.mkdir(parents=True, exist_ok=True)
    run_id = f"writer-{now():%Y%m%d-%H%M%S}"
    dsn = pg_dsn(connect_timeout=3) + f" options='-c statement_timeout={int(args.timeout * 1000)}'"

    conn = None
    seq, ok_count, fail_count = 0, 0, 0
    last_ok: datetime | None = None
    longest = (0.0, None, None)  # (gap seconds, from, to)
    latencies: list[float] = []
    print(f"writer {run_id}: mode={args.mode}, every {args.interval}s -> {args.log}")

    with args.log.open("a", newline="") as f:
        w = csv.writer(f)
        if f.tell() == 0:
            w.writerow(["ts", "seq", "ok", "latency_ms", "attempts", "node", "error"])
        try:
            while True:
                seq += 1
                started, attempts, error, node = time.perf_counter(), 0, "", "?"
                while True:
                    attempts += 1
                    try:
                        if conn is None or conn.closed:
                            conn = psycopg.connect(dsn, autocommit=True)
                        node = node_of(conn)
                        conn.execute(
                            "insert into page_views (session_id, page, viewed_at, run_id) values ('probe', '__probe', %s, %s)",
                            (now().replace(tzinfo=None), run_id))
                        ok, error = True, ""
                        break
                    except psycopg.Error as exc:
                        ok, error = False, str(exc).splitlines()[0][:120]
                        try:
                            if conn is not None:
                                conn.close()
                        except Exception:  # noqa: BLE001
                            pass
                        conn = None
                        if args.mode == "raw":
                            break
                        time.sleep(0.5)
                latency = (time.perf_counter() - started) * 1000
                ts = now()
                w.writerow([ts.isoformat(), seq, int(ok), f"{latency:.1f}", attempts, node, error])
                f.flush()
                if ok:
                    ok_count += 1
                    latencies.append(latency)
                    if last_ok is not None:
                        gap = (ts - last_ok).total_seconds()
                        if gap > longest[0]:
                            longest = (gap, last_ok, ts)
                    last_ok = ts
                    flag = f"retried x{attempts - 1}" if attempts > 1 else ""
                    print(f"{ts:%H:%M:%S.%f}"[:-3] + f"  #{seq:<6} ok    {latency:8.1f} ms  via {node} {flag}")
                else:
                    fail_count += 1
                    print(f"{ts:%H:%M:%S.%f}"[:-3] + f"  #{seq:<6} FAIL  {latency:8.1f} ms  {error}")
                time.sleep(max(0.0, args.interval - latency / 1000))
        except KeyboardInterrupt:
            pass

    print(f"\nsummary: {ok_count} committed, {fail_count} failed")
    if latencies:
        q = statistics.quantiles(latencies, n=100) if len(latencies) > 1 else latencies * 99
        print(f"commit latency: p50 {q[49]:.1f} ms, p95 {q[94]:.1f} ms, p99 {q[98]:.1f} ms, max {max(latencies):.1f} ms")
    if longest[1]:
        print(f"longest gap between committed writes: {longest[0]:.1f} s "
              f"({longest[1]:%H:%M:%S} -> {longest[2]:%H:%M:%S})")


if __name__ == "__main__":
    main()
