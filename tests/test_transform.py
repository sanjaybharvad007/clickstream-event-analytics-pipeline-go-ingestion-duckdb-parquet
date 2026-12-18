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
