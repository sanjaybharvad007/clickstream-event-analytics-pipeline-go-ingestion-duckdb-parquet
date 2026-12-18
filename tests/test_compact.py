import json

import duckdb
import pytest

from eventpipe import compact
from tests.conftest import DAY, HOUR, T0, event, write_segment


def rows(warehouse):
    con = duckdb.connect()
    out = con.execute(f"SELECT event_id, user_id, ts, type, amount, received_at FROM read_parquet('{compact.events_glob(warehouse)}') ORDER BY event_id").fetchall()
    con.close()
    return out


def test_events_land_in_date_partitions(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1, ts=T0 + HOUR), event(2, ts=T0 + DAY + HOUR), event(3, ts=T0 + DAY + 2 * HOUR)])
    report = compact.compact(raw, wh)
    assert report["rows_read"] == 3 and report["rows_added"] == 3 and report["dates_rewritten"] == ["2026-01-01", "2026-01-02"]
    assert compact.partitions(wh) == ["2026-01-01", "2026-01-02"]
    assert [r[0] for r in rows(wh)] == ["e1", "e2", "e3"]


def test_duplicates_within_a_segment_are_dropped(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1), event(1), event(2), event(1)])
    report = compact.compact(raw, wh)
    assert report["rows_added"] == 2 and report["duplicates_dropped"] == 2 and len(rows(wh)) == 2
