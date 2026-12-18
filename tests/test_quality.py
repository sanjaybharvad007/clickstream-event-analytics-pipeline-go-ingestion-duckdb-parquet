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
