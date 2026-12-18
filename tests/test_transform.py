"""The SQL against hand-built cases and against the plain-Python reference on arbitrary inputs."""
import datetime
import shutil

from hypothesis import given, settings, strategies as st

from eventpipe import SESSION_GAP_MS, compact, reference, transform
from tests.conftest import DAY, HOUR, MINUTE, T0, event, write_segment


def build(tmp_path, events):
    raw, wh = tmp_path / "raw", tmp_path / "wh"
    write_segment(raw, "seg-1", events)
    compact.compact(raw, wh)
    transform.build_sessions(wh)
    for name, _ in transform.TABLES:
        transform.build_table(wh, name)
    return wh


def test_a_gap_over_thirty_minutes_starts_a_new_session(tmp_path):
    wh = build(tmp_path, [event(1, ts=T0), event(2, ts=T0 + 29 * MINUTE), event(3, ts=T0 + 29 * MINUTE + 31 * MINUTE)])
    s = transform.read(wh, "sessions").sort_values("start_ts")
    assert s["events"].tolist() == [2, 1]


def test_a_gap_of_exactly_thirty_minutes_stays_in_the_session(tmp_path):
    wh = build(tmp_path, [event(1, ts=T0), event(2, ts=T0 + SESSION_GAP_MS), event(3, ts=T0 + 2 * SESSION_GAP_MS + 1)])
    assert sorted(transform.read(wh, "sessions")["events"].tolist()) == [1, 2]


def test_users_have_separate_sessions(tmp_path):
    wh = build(tmp_path, [event(1, user="a", ts=T0), event(2, user="b", ts=T0 + 1000), event(3, user="a", ts=T0 + 2000)])
    s = transform.read(wh, "sessions").set_index("user_id")
    assert s.loc["a", "events"] == 2 and s.loc["b", "events"] == 1


def test_session_flags_and_revenue(tmp_path):
    wh = build(tmp_path, [event(1, ts=T0), event(2, ts=T0 + 1000, type="product_view"), event(3, ts=T0 + 2000, type="add_to_cart"),
                          event(4, ts=T0 + 3000, type="purchase", amount=12.34), event(5, ts=T0 + 4000, type="purchase", amount=0.66),
                          event(6, ts=T0 + 5 * HOUR)])
    s = transform.read(wh, "sessions").sort_values("start_ts").to_dict("records")
    assert s[0]["viewed_product"] and s[0]["added_to_cart"] and s[0]["purchased"] and s[0]["revenue_cents"] == 1300
    assert not s[1]["viewed_product"] and not s[1]["purchased"] and s[1]["revenue_cents"] == 0


def test_a_session_over_midnight_counts_on_its_start_date(tmp_path):
    wh = build(tmp_path, [event(1, ts=T0 + DAY - 5 * MINUTE), event(2, ts=T0 + DAY + 5 * MINUTE)])
    d = transform.read(wh, "daily").to_dict("records")
    assert [(r["events"], r["active_users"], r["sessions"]) for r in d] == [(1, 1, 1), (1, 1, 0)]


def test_daily_counts_distinct_users_and_purchases(tmp_path):
    wh = build(tmp_path, [event(1, user="a", ts=T0), event(2, user="a", ts=T0 + 1000), event(3, user="b", ts=T0 + 2000, type="purchase", amount=5.0)])
    d = transform.read(wh, "daily").to_dict("records")[0]
    assert (d["events"], d["active_users"], d["purchases"], d["revenue_cents"]) == (3, 2, 1, 500)


def test_funnel_steps(tmp_path):
    wh = build(tmp_path, [event(1, user="a", ts=T0), event(2, user="b", ts=T0, type="product_view"),
                          event(3, user="c", ts=T0, type="product_view"), event(4, user="c", ts=T0 + 1000, type="add_to_cart"),
                          event(5, user="d", ts=T0, type="product_view"), event(6, user="d", ts=T0 + 1, type="add_to_cart"), event(7, user="d", ts=T0 + 2, type="purchase", amount=1.0)])
    assert transform.read(wh, "funnel")["sessions"].tolist() == [4, 3, 2, 1]


def test_retention_by_cohort(tmp_path):
    wh = build(tmp_path, [event(1, user="a", ts=T0), event(2, user="a", ts=T0 + DAY), event(3, user="a", ts=T0 + 3 * DAY),
                          event(4, user="b", ts=T0), event(5, user="c", ts=T0 + DAY)])
    r = {(str(x["cohort_date"])[:10], x["day_offset"]): (x["users"], x["cohort_size"]) for x in transform.read(wh, "retention").to_dict("records")}
    assert r == {("2026-01-01", 0): (2, 2), ("2026-01-01", 1): (1, 2), ("2026-01-01", 3): (1, 2), ("2026-01-02", 0): (1, 1)}


def test_products_table(tmp_path):
    wh = build(tmp_path, [event(1, ts=T0, type="product_view", product="x"), event(2, ts=T0 + 1, type="purchase", product="x", amount=3.0),
                          event(3, ts=T0 + 2, type="product_view", product="y"), event(4, ts=T0 + 3)])
    p = transform.read(wh, "products").to_dict("records")
    assert [(r["product_id"], r["views"], r["purchases"], r["revenue_cents"]) for r in p] == [("x", 1, 1, 300), ("y", 1, 0, 0)]


raw_events = st.lists(st.tuples(st.integers(0, 3), st.integers(0, 3 * DAY // 1000), st.sampled_from(["page_view", "product_view", "add_to_cart", "purchase"]),
                                st.integers(1, 50000), st.booleans()), min_size=1, max_size=60)


@settings(max_examples=40, deadline=None)
@given(raw_events)
def test_sql_equals_the_reference_on_arbitrary_events(tmp_path_factory, rows):
    """Any events at all, with duplicates and in any order: SQL and plain Python must agree."""
    events = []
    for i, (user, seconds, kind, cents, duplicate) in enumerate(rows):
        e = event(i, user=f"u{user}", ts=T0 + seconds * 1000, type=kind, amount=cents / 100 if kind == "purchase" else None)
        events.append(e)
        if duplicate:
            events.append(dict(e, received_at=e["received_at"] + 5000))
    tmp = tmp_path_factory.mktemp("prop")
    wh = build(tmp, events)
    clean = reference.dedup(events)

    expected = sorted((s["user_id"], s["start_ts"], s["end_ts"], s["events"], s["viewed_product"], s["added_to_cart"], s["purchased"], s["revenue_cents"]) for s in reference.sessions(clean))
    got = sorted((s["user_id"], s["start_ts"], s["end_ts"], s["events"], bool(s["viewed_product"]), bool(s["added_to_cart"]), bool(s["purchased"]), s["revenue_cents"])
                 for s in transform.read(wh, "sessions").to_dict("records"))
    assert got == expected

    daily = {datetime.date.fromisoformat(str(r["date"])[:10]): {k: int(r[k]) for k in ("events", "active_users", "sessions", "purchases", "revenue_cents")}
             for r in transform.read(wh, "daily").to_dict("records")}
    assert daily == reference.daily(clean)

    retention = {(datetime.date.fromisoformat(str(r["cohort_date"])[:10]), int(r["day_offset"])): int(r["users"]) for r in transform.read(wh, "retention").to_dict("records")}
    assert retention == reference.retention(clean)
    shutil.rmtree(tmp)
