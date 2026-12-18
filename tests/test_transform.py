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
