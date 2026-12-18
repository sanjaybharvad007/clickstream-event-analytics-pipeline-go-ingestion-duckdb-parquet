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


def test_duplicates_across_runs_are_dropped(dirs):
    """A client retry can arrive hours later, in a segment absorbed by a later run."""
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1), event(2)])
    compact.compact(raw, wh)
    write_segment(raw, "seg-2", [event(2), event(3)])
    report = compact.compact(raw, wh)
    assert report["rows_read"] == 2 and report["rows_added"] == 1 and [r[0] for r in rows(wh)] == ["e1", "e2", "e3"]


def test_the_first_received_copy_wins(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1, received_at=T0 + 9000), event(1, received_at=T0 + 5000), event(1, received_at=T0 + 7000)])
    compact.compact(raw, wh)
    assert rows(wh)[0][5] == T0 + 5000


def test_rerunning_changes_nothing(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(i, ts=T0 + i * HOUR) for i in range(40)])
    first = compact.compact(raw, wh)
    before = rows(wh)
    again = compact.compact(raw, wh)
    assert again["segments"] == 0 and again["version"] == first["version"] == 1 and rows(wh) == before


def test_a_crash_before_the_manifest_update_is_harmless(dirs):
    """Simulated by deleting the manifest: the same segments are read again and deduplication absorbs them."""
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(i) for i in range(10)])
    compact.compact(raw, wh)
    before = rows(wh)
    (wh / "_manifest.json").unlink()
    report = compact.compact(raw, wh)
    assert report["rows_read"] == 10 and report["rows_added"] == 0 and rows(wh) == before


def test_late_events_are_merged_into_their_own_date(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1, ts=T0 + HOUR), event(2, ts=T0 + DAY + HOUR)])
    compact.compact(raw, wh)
    write_segment(raw, "seg-2", [event(3, ts=T0 + 2 * HOUR, received_at=T0 + 3 * DAY)])      # happened on day 1, arrived on day 4
    report = compact.compact(raw, wh)
    assert report["dates_rewritten"] == ["2026-01-01"]                                        # day 2 is not touched
    con = duckdb.connect()
    assert con.execute(f"SELECT count(*) FROM read_parquet('{compact.partition_path(wh, '2026-01-01')}')").fetchone()[0] == 2


def test_gzip_segments_and_recompressed_segments(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1)])
    write_segment(raw, "seg-2", [event(2)], compress=True)
    assert compact.compact(raw, wh)["rows_added"] == 2
    (raw / "seg-1.ndjson").unlink()                                                           # the collector compresses it later
    write_segment(raw, "seg-1", [event(1)], compress=True)
    assert compact.compact(raw, wh)["segments"] == 0                                          # same segment, not read twice


def test_segments_still_being_written_are_ignored(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1)])
    (raw / "seg-2.open").write_text(json.dumps(event(2)) + "\n" + '{"event_id": "half')
    (raw / "seg-3.ndjson.gz.tmp").write_bytes(b"partial")
    assert compact.compact(raw, wh)["rows_read"] == 1


def test_without_dedup_duplicates_survive(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1), event(1)])
    assert compact.compact(raw, wh, dedup=False)["rows_added"] == 2


def test_no_segments_is_not_an_error(dirs):
    raw, wh = dirs
    raw.mkdir()
    assert compact.compact(raw, wh) == {"segments": 0, "rows_read": 0, "rows_added": 0, "duplicates_dropped": 0, "dates_rewritten": [], "version": 0}


def test_values_survive_the_round_trip(dirs):
    raw, wh = dirs
    write_segment(raw, "seg-1", [event(1, user="ü-ser", type="purchase", amount=19.99, product="p9")])
    compact.compact(raw, wh)
    assert rows(wh)[0][:5] == ("e1", "ü-ser", T0, "purchase", pytest.approx(19.99))
