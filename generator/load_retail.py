"""Load the Online Retail II history into the shop database, before Debezium starts.

    py generator\\load_retail.py                       # all ~44k invoices
    py generator\\load_retail.py --limit-orders 2000   # small slice for tests
    py generator\\load_retail.py --force               # empty the tables first

Source: "Online Retail II" (UCI Machine Learning Repository, id 502; Kaggle mirror mashlyn/online-retail-ii-uci).
One CSV, one row per invoice line, columns:
    Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country
(a UK online gift retailer, 1 Dec 2009 to 9 Dec 2011, ~1.07M lines). Put it in data/retail/online_retail_II.csv.

How the lines become the five shop tables:
  * customers   one per "Customer ID"; the country goes into `state` (the region column), created_at = first invoice
  * products    one per product StockCode (5 digits + optional letter); description = most frequent text;
                category = keyword rule on the description (the dataset has none); list price = median unit price
  * orders      one per invoice; an invoice starting with "C" is a cancellation -> status 'canceled', the
                others -> 'delivered'; total = sum of its lines plus postage
  * order_items one per product line: quantity, price_cents = line amount (unit price x quantity);
                postage lines (POST, DOT, C2) become freight_cents on the invoice's first line
  * page_views  generated afterwards by shop_generator.py --mode backfill (the dataset has no web traffic)

Cleaning (written to the console, quote it in the report):
  * lines without a Customer ID are dropped (orders need a customer: foreign key)
  * exact duplicate lines are dropped; "A" (bad-debt adjustment) invoices are dropped
  * non-product codes (bank charges, manual, samples, Amazon fees, tests) are dropped
  * lines with price <= 0 or quantity 0, and negative quantities outside cancellations, are dropped

Every date is shifted by a whole number of weeks, so the last invoice lands in
the week before today: period queries (last 24 h, week over week) then join history and live data.
Rows are written with COPY.
"""
from __future__ import annotations

import argparse
import csv
import random
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import ROOT, pg_dsn  # noqa: E402

CSV_NAME = "online_retail_II.csv"
PRODUCT_CODE = re.compile(r"^\d{5}[A-Z]{0,3}$")
POSTAGE_CODES = {"POST", "DOT", "C2"}
DATE_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%m/%d/%Y %H:%M", "%d/%m/%Y %H:%M", "%m/%d/%y %H:%M")

# First match wins; matched on whole words of the description (plural "S" allowed).
CATEGORIES: list[tuple[str, list[str]]] = [
    ("christmas", ["CHRISTMAS", "XMAS", "ADVENT", "SANTA", "REINDEER", "SNOWFLAKE", "NATIVITY"]),
    ("candles_lighting", ["CANDLE", "T-LIGHT", "TEALIGHT", "LANTERN", "LIGHT", "LAMP", "NIGHTLIGHT"]),
    ("bags", ["BAG", "TOTE", "SHOPPER", "PURSE"]),
    ("kitchen_dining", ["MUG", "CUP", "TEACUP", "TEAPOT", "PLATE", "BOWL", "JAR", "CAKE", "BAKING", "SPOON",
                        "NAPKIN", "LUNCH BOX", "BOTTLE", "TRAY", "COFFEE", "TEA", "APRON", "CUTLERY", "TIN"]),
    ("stationery_cards", ["CARD", "WRAP", "PAPER", "NOTEBOOK", "PENCIL", "PEN", "STICKER", "ENVELOPE",
                          "CALENDAR", "BOOK", "ERASER", "RIBBON", "TAPE"]),
    ("toys_games", ["TOY", "GAME", "DOLL", "PUZZLE", "SPACEBOY", "DOMINOES", "SKITTLES", "JIGSAW", "TEDDY"]),
    ("garden_outdoor", ["GARDEN", "PLANT", "PLANTER", "WATERING", "BIRD", "BIRDHOUSE", "PICNIC"]),
    ("jewellery_accessories", ["NECKLACE", "EARRINGS", "BRACELET", "RING", "JEWEL", "HAIR", "UMBRELLA"]),
    ("party", ["PARTY", "BALLOON", "BIRTHDAY", "BUNTING", "CONFETTI"]),
    ("home_decor", ["SIGN", "FRAME", "CLOCK", "CUSHION", "DOORMAT", "HOOK", "HANGING", "DECORATION",
                    "MIRROR", "VASE", "HEART", "BOX", "ORNAMENT", "WREATH", "DOORSTOP", "HOLDER"]),
]
_CATEGORY_RE = [(name, re.compile(r"\b(?:" + "|".join(re.escape(w) for w in words) + r")S?\b"))
                for name, words in CATEGORIES]


def categorize(description: str | None) -> str:
    text = (description or "").upper()
    for name, pattern in _CATEGORY_RE:
        if pattern.search(text):
            return name
    return "other"


def parse_ts(value: str | None) -> datetime | None:
    value = (value or "").strip()
    if not value:
        return None
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise ValueError(f"unknown InvoiceDate format: {value!r}")


def to_cents(value: str | float | None) -> int:
    if value is None or (isinstance(value, str) and not value.strip()):
        return 0
    return int(round(float(value) * 100))


def customer_key(value: str | None) -> str | None:
    """'13085.0' or '13085' -> '13085'; empty -> None."""
    value = (value or "").strip()
    if not value:
        return None
    try:
        return str(int(float(value)))
    except ValueError:
        return value


def week_shift(last: datetime, end_day: date) -> timedelta:
    """Whole weeks that move `last` into the 7 days ending on `end_day`."""
    days = (end_day - last.date()).days
    return timedelta(days=days - (days % 7))


def read_lines(path: Path) -> list[dict[str, str]]:
    # The Kaggle file is UTF-8; the CSV exported from the UCI .xlsx is sometimes Windows-1252
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            with path.open(newline="", encoding=encoding) as f:
                return list(csv.DictReader(f))
        except UnicodeDecodeError:
            continue
    raise SystemExit(f"cannot decode {path}")


def build_rows(path: Path, limit_orders: int | None, seed: int, end_day: date):
    rng = random.Random(seed)
    if not path.exists():
        sys.exit(f"Missing {path}\nDownload Online Retail II (Kaggle: mashlyn/online-retail-ii-uci, or UCI id 502) "
                 f"and save the CSV there as {CSV_NAME}.")

    raw = read_lines(path)
    stats = Counter(raw_lines=len(raw))
    seen: set[tuple] = set()
    lines = []   # (invoice, code, description, qty, ts, unit_cents, customer, country)
    for r in raw:
        invoice = (r.get("Invoice") or r.get("InvoiceNo") or "").strip()
        code = (r.get("StockCode") or "").strip().upper()
        customer = customer_key(r.get("Customer ID") or r.get("CustomerID"))
        key = tuple(r.values())
        if key in seen:
            stats["dropped_duplicate"] += 1
            continue
        seen.add(key)
        if not customer:
            stats["dropped_no_customer"] += 1
            continue
        if invoice.upper().startswith("A"):
            stats["dropped_adjustment"] += 1
            continue
        qty, unit = int(float(r["Quantity"])), to_cents(r["Price"])
        cancelled = invoice.upper().startswith("C")
        if code not in POSTAGE_CODES and not PRODUCT_CODE.match(code):
            stats["dropped_non_product"] += 1
            continue
        if unit <= 0 or qty == 0 or (qty < 0 and not cancelled):
            stats["dropped_bad_qty_or_price"] += 1
            continue
        lines.append((invoice, code, (r.get("Description") or "").strip(), abs(qty), parse_ts(r["InvoiceDate"]),
                      unit, customer, (r.get("Country") or "").strip() or "Unspecified"))

    by_invoice: dict[str, list[tuple]] = defaultdict(list)
    for line in lines:
        by_invoice[line[0]].append(line)
    # an invoice made only of postage is not an order
    invoices = sorted(i for i, ls in by_invoice.items() if any(l[1] not in POSTAGE_CODES for l in ls))
    if limit_orders:
        invoices = sorted(rng.sample(invoices, min(limit_orders, len(invoices))))

    last = max(min(l[4] for l in by_invoice[i]) for i in invoices)
    delta = week_shift(last, end_day)

    descriptions: dict[str, Counter] = defaultdict(Counter)
    unit_prices: dict[str, list[int]] = defaultdict(list)
    line_counts: Counter = Counter()
    first_seen: dict[str, datetime] = {}
    country: dict[str, str] = {}
    order_rows, item_rows = [], []
    for inv in invoices:
        ls = by_invoice[inv]
        cancelled = inv.upper().startswith("C")
        purchased = min(l[4] for l in ls) + delta
        customer = ls[0][6]
        country.setdefault(customer, ls[0][7])
        first_seen[customer] = min(purchased, first_seen.get(customer, purchased))
        postage = sum(l[3] * l[5] for l in ls if l[1] in POSTAGE_CODES)
        total, n = 0, 0
        for l in ls:
            if l[1] in POSTAGE_CODES:
                continue
            n += 1
            amount = l[3] * l[5]
            freight = postage if n == 1 else 0
            total += amount + freight
            item_rows.append((inv, n, l[1], None, l[3], amount, freight))
            if l[2]:
                descriptions[l[1]][l[2]] += 1
            if not cancelled:
                unit_prices[l[1]].append(l[5])
            line_counts[l[1]] += 1
        order_rows.append((inv, customer, "canceled" if cancelled else "delivered", purchased,
                           None if cancelled else purchased, None, None, total, n, purchased))
    stats["orders"], stats["cancelled_orders"] = len(order_rows), sum(o[2] == "canceled" for o in order_rows)

    product_rows = []
    for code in sorted(line_counts):
        desc = descriptions[code].most_common(1)[0][0] if descriptions[code] else None
        price = int(statistics.median(unit_prices[code])) if unit_prices[code] else 100
        product_rows.append((code, desc, categorize(desc), None, price, rng.randint(200, 5000)))

    customer_rows = [(c, c, None, country[c], None, first_seen[c]) for c in sorted(first_seen)]
    return customer_rows, product_rows, order_rows, item_rows, delta, stats


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", type=Path, default=ROOT / "data" / "retail" / CSV_NAME)
    ap.add_argument("--limit-orders", type=int, default=None)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--end-day", type=date.fromisoformat,
                    default=(datetime.now(timezone.utc) - timedelta(days=1)).date(),
                    help="the last invoice lands in the 7 days ending on this date (default: yesterday)")
    ap.add_argument("--force", action="store_true", help="empty the five tables first")
    ap.add_argument("--dry-run", action="store_true", help="clean and count only, write nothing")
    args = ap.parse_args()

    customers, products, orders, items, delta, stats = build_rows(args.data, args.limit_orders, args.seed, args.end_day)
    print("cleaning: " + ", ".join(f"{k}={v}" for k, v in stats.items()))
    print(f"Online Retail II rows: {len(customers)} customers, {len(products)} products, "
          f"{len(orders)} orders, {len(items)} order items; dates shifted by {delta.days} days")
    if args.dry_run:
        return

    import psycopg

    with psycopg.connect(pg_dsn()) as conn, conn.cursor() as cur:
        cur.execute("select count(*) from orders")
        existing = cur.fetchone()[0]
        if existing and not args.force:
            sys.exit(f"orders already holds {existing} rows; rerun with --force to empty the tables first")
        if args.force:
            cur.execute("truncate page_views, order_items, orders, products, customers restart identity cascade")
        with cur.copy("copy customers (customer_id, customer_unique_id, city, state, zip_prefix, created_at) from stdin") as cp:
            for row in customers:
                cp.write_row(row)
        with cur.copy("copy products (product_id, description, category, weight_g, list_price_cents, stock) from stdin") as cp:
            for row in products:
                cp.write_row(row)
        with cur.copy("copy orders (order_id, customer_id, status, purchased_at, approved_at, delivered_at, "
                      "estimated_delivery_at, total_cents, item_count, updated_at) from stdin") as cp:
            for row in orders:
                cp.write_row(row)
        with cur.copy("copy order_items (order_id, item_no, product_id, seller_id, quantity, price_cents, freight_cents) "
                      "from stdin") as cp:
            for row in items:
                cp.write_row(row)
        conn.commit()
        cur.execute("analyze")
        print(f"Loaded into {conn.info.host}:{conn.info.port}. "
              "Next: py generator\\shop_generator.py --mode backfill")


if __name__ == "__main__":
    main()
