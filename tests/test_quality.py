import duckdb

from eventpipe import compact, quality
from tests.conftest import DAY, HOUR, T0, event, write_segment


def status(checks):
    return {c["check"]: c["status"] for c in checks}


def good(raw, wh, days=5, per_day=20):
    events = [event(d * 1000 + i, user=f"u{i}", ts=T0 + d * DAY + i * 60_000) for d in range(days) for i in range(per_day)]
    write_segment(raw, "seg-1", events)
    compact.compact(raw, wh)


def test_clean_data_passes_every_check(dirs):
    raw, wh = dirs
    good(raw, wh)
    checks = quality.run_checks(wh)
    assert set(status(checks).values()) == {"pass"} and not quality.failed(checks) and len(checks) == 9


def test_empty_table_fails(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1)])
    compact.compact(raw, wh)
    con = duckdb.connect()
    con.execute(f"COPY (SELECT * FROM read_parquet('{compact.events_glob(wh)}') WHERE false) TO '{compact.partition_path(wh, '2026-01-01')}' (FORMAT PARQUET)")
    assert status(quality.run_checks(wh)) == {"not_empty": "fail"}


def test_duplicates_are_caught_when_dedup_is_off(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1), event(1), event(2)])
    compact.compact(raw, wh, dedup=False)
    checks = quality.run_checks(wh)
    assert status(checks)["event_id_unique"] == "fail" and [c["value"] for c in checks if c["check"] == "event_id_unique"] == [1]


def test_contract_violations_are_caught(dirs):
    """Events the collector would have rejected, written straight into the raw directory."""
    raw, wh = dirs
    bad = [event(1, type="refund"), dict(event(2), amount=5.0), {"event_id": "e3", "user_id": "", "ts": T0, "type": "page_view", "received_at": T0},
           {"event_id": "e4", "user_id": "u", "ts": T0, "type": "purchase", "received_at": T0, "product_id": "p"},
           {"event_id": "e5", "user_id": "u", "ts": T0, "type": "add_to_cart", "received_at": T0}]
    write_segment(raw, "seg-1", bad)
    compact.compact(raw, wh)
    s = status(quality.run_checks(wh))
    assert s["known_event_types"] == "fail" and s["amount_only_on_purchases"] == "fail" and s["required_fields_present"] == "fail" and s["product_events_have_a_product"] == "fail"
