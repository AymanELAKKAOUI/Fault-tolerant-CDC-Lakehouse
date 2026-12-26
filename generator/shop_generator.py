"""Generated activity on top of the Online Retail II history.

    py generator\\shop_generator.py --mode backfill                  # page views for the Online Retail II history (run before Debezium)
    py generator\\shop_generator.py --mode stream --rate 20          # live orders, updates, deletes, page views
    py generator\\shop_generator.py --mode stream --rate 20 --hot-customer 0.3 --duration 300   # skewed key (E9)

Everything is driven by one random generator seeded with --seed, so a run is reproducible.
Stream mode connects through a DSN listing all three Postgres nodes (target_session_attrs=read-write):
after a failover it reconnects to the new primary on its own and counts the failed writes.
"""
from __future__ import annotations

import argparse
import random
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import node_of, pg_dsn  # noqa: E402

# Order statuses, in the order a live order moves through them (history is 'delivered' or 'canceled')
NEXT_STATUS = {"created": "approved", "approved": "invoiced", "invoiced": "shipped", "shipped": "delivered"}
CANCELLABLE = {"created", "approved"}
REFERRERS = ["google", "direct", "instagram", "facebook", "newsletter", "bing", None]
DEVICES = ["mobile", "mobile", "mobile", "desktop", "desktop", "tablet"]


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_id(rng: random.Random) -> str:
    """32 hex characters, reproducible from the seed (cannot clash with the numeric Online Retail ids)."""
    return f"{rng.getrandbits(128):032x}"


def next_status(current: str, rng: random.Random, cancel_rate: float = 0.05) -> str | None:
    """The status an order moves to next, or None when it is final."""
    if current in CANCELLABLE and rng.random() < cancel_rate:
        return "canceled"
    return NEXT_STATUS.get(current)


def weighted_pick(rng: random.Random, ids: list[str], weights: list[float], k: int) -> list[str]:
    """k distinct ids, drawn with the given weights (real sales frequency)."""
    chosen: list[str] = []
    while len(chosen) < min(k, len(ids)):
        pid = rng.choices(ids, weights=weights, k=1)[0]
        if pid not in chosen:
            chosen.append(pid)
    return chosen


def make_session(rng: random.Random, end: datetime, customer_id: str | None, products: list[str],
                 browse_products: list[str], ordered: bool) -> list[tuple]:
    """Page views of one visit that ends at `end`. Rows: (session_id, customer_id, product_id, page, referrer, device, viewed_at)."""
    sid = new_id(rng)[:16]
    referrer, device = rng.choice(REFERRERS), rng.choice(DEVICES)
    pages: list[tuple[str, str | None]] = [("home", None)]
    if rng.random() < 0.5:
        pages.append(("category", None))
    for pid in browse_products:
        pages.append(("product", pid))
    if ordered:
        for pid in products:
            pages.append(("product", pid))
        pages += [("cart", None), ("checkout", None), ("confirmation", None)]
    elif rng.random() < 0.3:
        pages.append(("cart", None))
    t = end - timedelta(seconds=30 * len(pages))
    rows = []
    for page, pid in pages:
        t += timedelta(seconds=rng.randint(5, 55))
        rows.append((sid, customer_id, pid, page, referrer, device, min(t, end)))
    return rows


@dataclass
class Stats:
    started: float = field(default_factory=time.time)
    ok: dict[str, int] = field(default_factory=dict)
    failed: int = 0
    last_node: str = "?"

    def add(self, kind: str) -> None:
        self.ok[kind] = self.ok.get(kind, 0) + 1

    def line(self) -> str:
        parts = " ".join(f"{k}={v}" for k, v in sorted(self.ok.items()))
        return f"[{utcnow():%H:%M:%S}] node={self.last_node} {parts} failed={self.failed}"


class Shop:
    def __init__(self, conn, rng: random.Random, run_id: str):
        self.conn, self.rng, self.run_id = conn, rng, run_id
        with conn.cursor() as cur:
            cur.execute("select customer_id from customers")
            self.customers = [r[0] for r in cur.fetchall()]
            cur.execute("""select p.product_id, p.list_price_cents, greatest(count(i.product_id), 1)
                           from products p left join order_items i using (product_id)
                           group by p.product_id, p.list_price_cents""")
            rows = cur.fetchall()
        if not self.customers or not rows:
            sys.exit("customers/products are empty: run generator\\load_retail.py first")
        self.product_ids = [r[0] for r in rows]
        self.prices = {r[0]: r[1] for r in rows}
        self.weights = [float(r[2]) for r in rows]
        self.open_orders: list[tuple[str, str, float]] = []   # (order_id, status, created time)

    # ----------------------------------------------------------- backfill
    def backfill(self, browse_ratio: float, batch: int = 20000) -> int:
        rng = self.rng
        with self.conn.cursor() as cur:
            cur.execute("""select o.order_id, o.customer_id, o.purchased_at, array_agg(i.product_id)
                           from orders o join order_items i using (order_id)
                           where o.run_id is null group by o.order_id, o.customer_id, o.purchased_at""")
            orders = cur.fetchall()
        if not orders:
            sys.exit("no Online Retail orders found: run generator\\load_retail.py first")
        start = min(o[2] for o in orders)
        span = (max(o[2] for o in orders) - start).total_seconds()
        total, buf = 0, []

        def flush() -> None:
            nonlocal buf, total
            with self.conn.cursor() as cur, cur.copy(
                    "copy page_views (session_id, customer_id, product_id, page, referrer, device, viewed_at) from stdin") as cp:
                for row in buf:
                    cp.write_row(row)
            self.conn.commit()
            total += len(buf)
            print(f"  {total} page views written")
            buf = []

        for order_id, customer_id, purchased_at, products in orders:
            browse = weighted_pick(rng, self.product_ids, self.weights, rng.randint(0, 2))
            buf += make_session(rng, purchased_at, customer_id, list(dict.fromkeys(products)), browse, True)
            if len(buf) >= batch:
                flush()
        for _ in range(int(len(orders) * browse_ratio)):
            end = start + timedelta(seconds=rng.uniform(0, span))
            customer = rng.choice(self.customers) if rng.random() < 0.3 else None
            browse = weighted_pick(rng, self.product_ids, self.weights, rng.randint(1, 3))
            buf += make_session(rng, end, customer, [], browse, False)
            if len(buf) >= batch:
                flush()
        if buf:
            flush()
        return total

    # ----------------------------------------------------------- stream actions
    def new_order(self, hot_customer: str | None, hot_fraction: float) -> None:
        rng, now = self.rng, utcnow()
        with self.conn.cursor() as cur:
            if hot_customer and rng.random() < hot_fraction:
                customer = hot_customer
            elif rng.random() < 0.05:   # a new customer signs up
                customer = new_id(rng)
                cur.execute("""insert into customers (customer_id, customer_unique_id, city, state, zip_prefix, created_at, run_id)
                               select %s, %s, city, state, zip_prefix, %s, %s from customers
                               order by customer_id offset %s limit 1""",
                            (customer, new_id(rng), now, self.run_id, rng.randrange(len(self.customers))))
                self.customers.append(customer)
            else:
                customer = rng.choice(self.customers)
            order_id = new_id(rng)
            products = weighted_pick(rng, self.product_ids, self.weights, rng.choice([1, 1, 1, 2, 2, 3]))
            # wholesale-style quantities, as in Online Retail II; postage on the first line of some orders
            postage = rng.choice([0, 0, 0, 1500])
            lines = []
            for n, pid in enumerate(products):
                qty = rng.choice([1, 2, 3, 4, 6, 12, 12, 24])
                lines.append((pid, qty, self.prices[pid] * qty, postage if n == 0 else 0))
            total = sum(p + f for _, _, p, f in lines)
            cur.execute("""insert into orders (order_id, customer_id, status, purchased_at, estimated_delivery_at,
                                               total_cents, item_count, updated_at, run_id)
                           values (%s, %s, 'created', %s, %s, %s, %s, %s, %s)""",
                        (order_id, customer, now, now + timedelta(days=rng.randint(7, 25)), total, len(lines), now, self.run_id))
            cur.executemany("""insert into order_items (order_id, item_no, product_id, seller_id, quantity, price_cents, freight_cents)
                               values (%s, %s, %s, %s, %s, %s, %s)""",
                            [(order_id, n + 1, pid, None, q, p, f) for n, (pid, q, p, f) in enumerate(lines)])
            cur.executemany("update products set stock = greatest(stock - %s, 0), updated_at = %s where product_id = %s",
                            [(q, now, pid) for pid, q, _, _ in lines])
            views = make_session(rng, now, customer, products, [], True)
            cur.executemany("""insert into page_views (session_id, customer_id, product_id, page, referrer, device, viewed_at, run_id)
                               values (%s, %s, %s, %s, %s, %s, %s, %s)""", [v + (self.run_id,) for v in views])
        self.conn.commit()
        self.open_orders.append((order_id, "created", time.time()))

    def advance_order(self) -> bool:
        """Moves one open order (at least 3 s old) to its next status."""
        rng = self.rng
        ready = [i for i, o in enumerate(self.open_orders) if time.time() - o[2] > 3]
        if not ready:
            return False
        idx = rng.choice(ready)
        order_id, status, created = self.open_orders[idx]
        new = next_status(status, rng)
        now = utcnow()
        extra = {"approved": ", approved_at = %(now)s", "delivered": ", delivered_at = %(now)s"}.get(new or "", "")
        with self.conn.cursor() as cur:
            cur.execute(f"update orders set status = %(s)s, updated_at = %(now)s{extra} where order_id = %(id)s",
                        {"s": new, "now": now, "id": order_id})
        self.conn.commit()
        if new in (None, "delivered", "canceled"):
            self.open_orders.pop(idx)
        else:
            self.open_orders[idx] = (order_id, new, created)
        return True

    def delete_abandoned(self) -> bool:
        """Deletes one order still 'created' after 20 s (its items go too: ON DELETE CASCADE)."""
        stale = [i for i, o in enumerate(self.open_orders) if o[1] == "created" and time.time() - o[2] > 20]
        if not stale:
            return False
        idx = self.rng.choice(stale)
        with self.conn.cursor() as cur:
            cur.execute("delete from orders where order_id = %s", (self.open_orders[idx][0],))
        self.conn.commit()
        self.open_orders.pop(idx)
        return True

    def reprice(self) -> None:
        pid = self.rng.choice(self.product_ids)
        factor = self.rng.uniform(0.95, 1.05)
        with self.conn.cursor() as cur:
            cur.execute("""update products set list_price_cents = greatest(round(list_price_cents * %s)::bigint, 100),
                           updated_at = %s where product_id = %s returning list_price_cents""", (factor, utcnow(), pid))
            self.prices[pid] = cur.fetchone()[0]
        self.conn.commit()

    def browse(self) -> None:
        rng = self.rng
        customer = rng.choice(self.customers) if rng.random() < 0.3 else None
        views = make_session(rng, utcnow(), customer, [], weighted_pick(rng, self.product_ids, self.weights, rng.randint(1, 3)), False)
        with self.conn.cursor() as cur:
            cur.executemany("""insert into page_views (session_id, customer_id, product_id, page, referrer, device, viewed_at, run_id)
                               values (%s, %s, %s, %s, %s, %s, %s, %s)""", [v + (self.run_id,) for v in views])
        self.conn.commit()


def connect(dsn: str):
    import psycopg

    while True:
        try:
            return psycopg.connect(dsn)
        except psycopg.OperationalError as exc:
            print(f"[{utcnow():%H:%M:%S}] no primary reachable ({str(exc).splitlines()[0][:80]}); retrying in 1 s")
            time.sleep(1)


def run_stream(args, rng: random.Random, run_id: str) -> None:
    import psycopg

    dsn = pg_dsn()
    conn = connect(dsn)
    shop = Shop(conn, rng, run_id)
    hot = rng.choice(shop.customers) if args.hot_customer > 0 else None
    if hot:
        print(f"hot customer: {hot} ({args.hot_customer:.0%} of new orders)")
    stats, interval = Stats(), 1.0 / args.rate
    deadline = time.time() + args.duration if args.duration else None
    next_report = time.time() + 10
    print(f"run_id={run_id}; {args.rate} orders/s; Ctrl+C to stop")
    try:
        while deadline is None or time.time() < deadline:
            tick = time.time()
            try:
                shop.new_order(hot, args.hot_customer)
                stats.add("orders")
                for _ in range(2):
                    if shop.advance_order():
                        stats.add("updates")
                if rng.random() < 0.05 and shop.delete_abandoned():
                    stats.add("deletes")
                if rng.random() < 0.05:
                    shop.reprice()
                    stats.add("reprices")
                if rng.random() < 0.6:
                    shop.browse()
                    stats.add("browse")
                stats.last_node = node_of(conn)
            except (psycopg.OperationalError, psycopg.errors.ReadOnlySqlTransaction, psycopg.InterfaceError) as exc:
                stats.failed += 1
                print(f"[{utcnow():%H:%M:%S}] write failed: {str(exc).splitlines()[0][:100]}; reconnecting")
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = connect(dsn)
                shop.conn = conn
            if time.time() >= next_report:
                print(stats.line())
                next_report += 10
            time.sleep(max(0.0, interval - (time.time() - tick)))
    except KeyboardInterrupt:
        pass
    print("final:", stats.line())


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["backfill", "stream"], required=True)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--rate", type=float, default=20.0, help="new orders per second (stream)")
    ap.add_argument("--duration", type=int, default=0, help="seconds to run, 0 = until Ctrl+C (stream)")
    ap.add_argument("--hot-customer", type=float, default=0.0, help="fraction of new orders from one customer (E9)")
    ap.add_argument("--browse-ratio", type=float, default=0.6, help="browsing-only visits per historical order (backfill)")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    run_id = args.run_id or f"gen-{utcnow():%Y%m%d-%H%M%S}"
    if args.mode == "backfill":
        import psycopg

        with psycopg.connect(pg_dsn()) as conn:
            total = Shop(conn, rng, run_id).backfill(args.browse_ratio)
        print(f"backfill done: {total} page views")
    else:
        run_stream(args, rng, run_id)


if __name__ == "__main__":
    main()
