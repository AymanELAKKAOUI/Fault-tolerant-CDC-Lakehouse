"""Unit tests for the data generator and the Online Retail II loader (no database needed)."""
import random
from datetime import date, datetime, timedelta

import load_retail
import shop_generator as g


def test_same_seed_gives_same_ids():
    a, b = random.Random(42), random.Random(42)
    assert [g.new_id(a) for _ in range(5)] == [g.new_id(b) for _ in range(5)]
    assert all(len(g.new_id(a)) == 32 for _ in range(5))


def test_status_follows_order_lifecycle():
    rng = random.Random(1)
    assert g.next_status("created", rng, cancel_rate=0) == "approved"
    assert g.next_status("approved", rng, cancel_rate=0) == "invoiced"
    assert g.next_status("invoiced", rng, cancel_rate=0) == "shipped"
    assert g.next_status("shipped", rng, cancel_rate=0) == "delivered"
    assert g.next_status("delivered", rng, cancel_rate=0) is None


def test_only_early_orders_get_cancelled():
    rng = random.Random(2)
    assert g.next_status("created", rng, cancel_rate=1.0) == "canceled"
    assert g.next_status("shipped", rng, cancel_rate=1.0) == "delivered"


def test_weighted_pick_returns_distinct_ids_and_favours_heavy_ones():
    rng = random.Random(3)
    ids, weights = ["a", "b", "c"], [100.0, 1.0, 1.0]
    picks = [g.weighted_pick(rng, ids, weights, 2) for _ in range(200)]
    assert all(len(set(p)) == len(p) == 2 for p in picks)
    assert sum(p[0] == "a" for p in picks) > 150


def test_session_ends_at_purchase_and_has_the_funnel():
    rng = random.Random(4)
    end = datetime(2026, 12, 1, 12, 0, 0)
    rows = g.make_session(rng, end, "cust", ["p1", "p2"], [], ordered=True)
    pages = [r[3] for r in rows]
    assert pages[0] == "home"
    assert pages[-3:] == ["cart", "checkout", "confirmation"]
    assert {"p1", "p2"} <= {r[2] for r in rows}
    times = [r[6] for r in rows]
    assert times == sorted(times) and times[-1] <= end
    assert len({r[0] for r in rows}) == 1          # one session id


def test_week_shift_keeps_weekday_and_lands_in_the_last_week():
    last = datetime(2011, 12, 9, 12, 50)
    end_day = date(2026, 12, 2)
    delta = load_retail.week_shift(last, end_day)
    shifted = last + delta
    assert delta.days % 7 == 0
    assert shifted.weekday() == last.weekday()
    assert end_day - timedelta(days=6) <= shifted.date() <= end_day


def test_cents():
    assert load_retail.to_cents("58.90") == 5890
    assert load_retail.to_cents("") == 0


def test_customer_key_strips_the_float_suffix():
    assert load_retail.customer_key("13085.0") == "13085"
    assert load_retail.customer_key("13085") == "13085"
    assert load_retail.customer_key("") is None


def test_categories_from_descriptions():
    assert load_retail.categorize("WHITE HANGING HEART T-LIGHT HOLDER") == "candles_lighting"
    assert load_retail.categorize("JUMBO BAG RED RETROSPOT") == "bags"
    assert load_retail.categorize("PAPER CHAIN KIT 50'S CHRISTMAS") == "christmas"
    assert load_retail.categorize("SPRING FLOWER CUSHION COVER") == "home_decor"   # "RING" inside SPRING does not match
    assert load_retail.categorize(None) == "other"


def test_invoice_dates_in_both_formats():
    assert load_retail.parse_ts("2009-12-01 07:45:00") == datetime(2009, 12, 1, 7, 45)
    assert load_retail.parse_ts("12/1/2009 7:45") == datetime(2009, 12, 1, 7, 45)


def test_build_rows_cleans_and_maps(tmp_path):
    rows = [
        "Invoice,StockCode,Description,Quantity,InvoiceDate,Price,Customer ID,Country",
        "489434,85048,15CM CHRISTMAS GLASS BALL 20 LIGHTS,12,2009-12-01 07:45:00,6.95,13085.0,United Kingdom",
        "489434,79323P,PINK CHERRY LIGHTS,12,2009-12-01 07:45:00,6.75,13085.0,United Kingdom",
        "489434,79323P,PINK CHERRY LIGHTS,12,2009-12-01 07:45:00,6.75,13085.0,United Kingdom",
        "489434,POST,POSTAGE,1,2009-12-01 07:45:00,18.00,13085.0,United Kingdom",
        "489435,22350,CAT BOWL,12,2009-12-01 07:46:00,2.55,,United Kingdom",
        "C489449,22087,PAPER BUNTING WHITE LACE,-12,2009-12-01 10:33:00,2.95,16321.0,Australia",
        "489450,BANK CHARGES,Bank Charges,1,2009-12-01 10:40:00,15.00,16321.0,Australia",
        "A506401,B,Adjust bad debt,1,2010-04-29 13:36:00,-53594.36,,United Kingdom",
    ]
    f = tmp_path / "retail.csv"
    f.write_text("\n".join(rows) + "\n", encoding="utf-8")
    customers, products, orders, items, delta, stats = load_retail.build_rows(f, None, 1, date(2026, 12, 7))
    assert stats["dropped_duplicate"] == 1 and stats["dropped_no_customer"] == 2 and stats["dropped_non_product"] == 1
    assert {c[0]: c[3] for c in customers} == {"13085": "United Kingdom", "16321": "Australia"}
    assert {o[0]: o[2] for o in orders} == {"489434": "delivered", "C489449": "canceled"}
    order = next(o for o in orders if o[0] == "489434")
    assert order[7] == 12 * 695 + 12 * 675 + 1800 and order[8] == 2        # total incl. postage, 2 lines
    first = next(i for i in items if i[0] == "489434" and i[1] == 1)
    assert first[4] == 12 and first[5] == 12 * 695 and first[6] == 1800     # quantity, line amount, freight
    assert next(i for i in items if i[0] == "C489449")[4] == 12             # cancelled quantity stored positive
    assert {p[0] for p in products} == {"85048", "79323P", "22087"}
    assert delta.days % 7 == 0
