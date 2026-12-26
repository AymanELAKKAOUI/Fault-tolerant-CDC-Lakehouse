"""One figure per experiment, from the monitor (T1) and writer (T2) logs.

    py ddia\\plot_timeline.py --last 10 --title "E4: primary failover" --out ddia\\logs\\e4.png

Top:     latency of each write (log scale); failed writes are red crosses at the top
Middle:  one lane per node: green = primary/leader/up, blue = standby or follower, red = down
Bottom:  freshness: age of the newest writer probe visible in Bronze
"""
from __future__ import annotations

import argparse
import csv
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

LOGS = Path(__file__).resolve().parent / "logs"
GREEN, BLUE, RED, GREY = "#2e7d32", "#1565c0", "#c62828", "#9e9e9e"


def read(path: Path, since: datetime | None) -> list[dict]:
    if not path.exists():
        return []
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        r["_t"] = datetime.fromisoformat(r["ts"])
    return [r for r in rows if since is None or r["_t"] >= since]


def lanes(monitor: list[dict]) -> dict[str, list[tuple[datetime, str]]]:
    out: dict[str, list[tuple[datetime, str]]] = {}
    for r in monitor:
        t = r["_t"]
        for n in ("pg1", "pg2", "pg3"):
            role = r.get(n, "")
            out.setdefault(n, []).append((t, GREEN if role == "primary" else BLUE if role == "standby" else RED))
        brokers = set((r.get("kafka_brokers") or "").split(","))
        leader = r.get("orders_p0_leader", "")
        for b in ("1", "2", "3"):
            colour = RED if b not in brokers else GREEN if b == leader else BLUE
            out.setdefault(f"kafka{b}", []).append((t, colour))
        workers = (r.get("connect_workers") or "").split(",")
        sink_on = (r.get("sink_tasks_on") or "").split(",")
        for w in ("connect1", "connect2"):
            colour = RED if w not in workers else GREEN if w in sink_on else BLUE
            out.setdefault(w, []).append((t, colour))
        for m in ("minio1", "minio2", "minio3"):
            out.setdefault(m, []).append((t, GREEN if r.get(m) == "up" else RED))
    return out


def pct(values: list[float]) -> str:
    if not values:
        return "no data"
    if len(values) == 1:
        return f"{values[0]:.1f}"
    q = statistics.quantiles(values, n=100)
    return f"p50 {q[49]:.1f}, p95 {q[94]:.1f}, p99 {q[98]:.1f}, max {max(values):.1f}"


def print_stats(writer: list[dict], monitor: list[dict]) -> None:
    """The numbers for the results table (E1, E2, E12)."""
    ok = [float(r["latency_ms"]) for r in writer if r["ok"] == "1"]
    failed = [r for r in writer if r["ok"] != "1"]
    print(f"writes: {len(ok)} committed, {len(failed)} failed")
    print(f"commit latency (ms): {pct(ok)}")
    times = [r["_t"] for r in writer if r["ok"] == "1"]
    gaps = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
    if gaps:
        print(f"longest gap between committed writes: {max(gaps):.1f} s")
    fresh = [float(r["probe_freshness_s"]) for r in monitor
             if r.get("probe_freshness_s") not in ("", "?", None)]
    print(f"Bronze freshness (s): {pct(fresh)}")


def main() -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--monitor", type=Path, default=LOGS / "monitor.csv")
    ap.add_argument("--writer", type=Path, default=LOGS / "writer.csv")
    ap.add_argument("--last", type=float, default=None, help="only the last N minutes")
    ap.add_argument("--title", default="Experiment timeline")
    ap.add_argument("--out", type=Path, default=LOGS / "timeline.png")
    args = ap.parse_args()

    since = datetime.now(timezone.utc) - timedelta(minutes=args.last) if args.last else None
    monitor, writer = read(args.monitor, since), read(args.writer, since)
    if not monitor and not writer:
        raise SystemExit("no data in the logs for that period")

    fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(13, 9), sharex=True,
                                        gridspec_kw={"height_ratios": [2, 3, 1.4]})
    ok = [r for r in writer if r["ok"] == "1"]
    bad = [r for r in writer if r["ok"] != "1"]
    if ok:
        ax1.scatter([r["_t"] for r in ok], [max(float(r["latency_ms"]), 0.1) for r in ok], s=8, color=BLUE, label="committed")
    top = max([float(r["latency_ms"]) for r in writer] + [100]) * 2
    if bad:
        ax1.scatter([r["_t"] for r in bad], [top] * len(bad), marker="x", color=RED, s=30, label="failed")
    ax1.set_yscale("log")
    ax1.set_ylabel("write latency (ms)")
    ax1.legend(loc="upper left", fontsize=8)
    ax1.grid(alpha=0.3)

    lane_data = lanes(monitor)
    names = list(lane_data)
    for y, name in enumerate(reversed(names)):
        pts = lane_data[name]
        for (t, colour), (t_next, _) in zip(pts, pts[1:] + [(pts[-1][0] + timedelta(seconds=1), None)]):
            ax2.broken_barh([(mdates.date2num(t), mdates.date2num(t_next) - mdates.date2num(t))], (y - 0.35, 0.7),
                            facecolors=colour, edgecolor="none")
    ax2.set_yticks(range(len(names)))
    ax2.set_yticklabels(list(reversed(names)), fontsize=8)
    ax2.set_title("green = primary / partition leader / runs the sink tasks / MinIO node up; blue = standby or follower; red = down",
                  fontsize=8, loc="left")

    fresh = [(r["_t"], float(r["probe_freshness_s"])) for r in monitor
             if r.get("probe_freshness_s") not in ("", "?", None)]
    if fresh:
        ax3.plot([t for t, _ in fresh], [v for _, v in fresh], color=GREY)
    ax3.set_ylabel("Bronze freshness (s)")
    ax3.grid(alpha=0.3)
    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S"))

    print_stats(writer, monitor)
    fig.suptitle(args.title)
    fig.tight_layout()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.out, dpi=130)
    print(f"saved {args.out}")


if __name__ == "__main__":
    main()
