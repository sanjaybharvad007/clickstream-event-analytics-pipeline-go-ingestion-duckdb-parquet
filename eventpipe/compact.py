"""Raw segments -> the events table ("silver"): Parquet, one directory per UTC date, each event exactly once.

Delivery to the collector is at-least-once: clients retry, so the raw log
contains duplicates, and events arrive late and out of order. This step
makes that invisible to everything downstream.

    warehouse/
      events/date=2026-01-01/events.parquet
      events/date=2026-01-02/events.parquet
      _manifest.json          which raw segments have been absorbed, and a version number

Re-running is safe at any point. A date's file is rewritten as (old rows +
new rows, deduplicated) into a temporary file and renamed into place; the
manifest is updated last. A crash before the manifest update means the same
segments are read again, and deduplication makes that a no-op.
"""
import json
import os
import pathlib

import duckdb

COLUMNS = {"event_id": "VARCHAR", "user_id": "VARCHAR", "ts": "BIGINT", "type": "VARCHAR", "page": "VARCHAR",
           "product_id": "VARCHAR", "amount": "DOUBLE", "received_at": "BIGINT"}
FIELDS = ", ".join(COLUMNS)


def sealed_segments(raw_dir) -> list:
    """Segments the collector has finished writing. Files ending in .open or .tmp are still in progress."""
    raw = pathlib.Path(raw_dir)
    return sorted(str(p) for p in list(raw.glob("*.ndjson")) + list(raw.glob("*.ndjson.gz")))


def _segment_key(path: str) -> str:
    """A segment keeps its identity when the collector compresses it later."""
    name = pathlib.Path(path).name
    return name[:-3] if name.endswith(".gz") else name


def load_manifest(warehouse) -> dict:
    path = pathlib.Path(warehouse) / "_manifest.json"
    return json.loads(path.read_text()) if path.exists() else {"version": 0, "segments": []}


def _write_atomically(path: pathlib.Path, text: str):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


def partition_path(warehouse, date: str) -> pathlib.Path:
    return pathlib.Path(warehouse) / "events" / f"date={date}" / "events.parquet"


def compact(raw_dir, warehouse, dedup: bool = True) -> dict:
    """Absorb every sealed segment not yet in the manifest. Returns what was done."""
    warehouse = pathlib.Path(warehouse)
    (warehouse / "events").mkdir(parents=True, exist_ok=True)
    manifest = load_manifest(warehouse)
    done = set(manifest["segments"])
    new = [s for s in sealed_segments(raw_dir) if _segment_key(s) not in done]
    report = {"segments": len(new), "rows_read": 0, "rows_added": 0, "duplicates_dropped": 0, "dates_rewritten": [], "version": manifest["version"]}
    if not new:
        return report
    con = duckdb.connect()
    con.execute(f"CREATE TABLE incoming AS SELECT {FIELDS} FROM read_json(?, format='newline_delimited', columns={COLUMNS!r})", [new])
    report["rows_read"] = con.execute("SELECT count(*) FROM incoming").fetchone()[0]
    dates = [r[0] for r in con.execute("SELECT DISTINCT strftime(to_timestamp(ts / 1000) AT TIME ZONE 'UTC', '%Y-%m-%d') FROM incoming ORDER BY 1").fetchall()]
    day = "strftime(to_timestamp(ts / 1000) AT TIME ZONE 'UTC', '%Y-%m-%d')"
    for date in dates:
        target = partition_path(warehouse, date)
        target.parent.mkdir(parents=True, exist_ok=True)
        before = con.execute("SELECT count(*) FROM read_parquet(?)", [str(target)]).fetchone()[0] if target.exists() else 0
        old = f"SELECT {FIELDS} FROM read_parquet('{target}') UNION ALL " if target.exists() else ""
        rows = f"{old}SELECT {FIELDS} FROM incoming WHERE {day} = '{date}'"
        if dedup:   # keep the copy that arrived first; ties broken by content so the result does not depend on file order
            rows = f"SELECT {FIELDS} FROM ({rows}) QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY received_at, ts, user_id) = 1"
        tmp = target.with_suffix(".parquet.tmp")
        con.execute(f"COPY (SELECT * FROM ({rows}) ORDER BY user_id, ts, event_id) TO '{tmp}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        after = con.execute("SELECT count(*) FROM read_parquet(?)", [str(tmp)]).fetchone()[0]
        os.replace(tmp, target)
        report["rows_added"] += after - before
        report["dates_rewritten"].append(date)
    con.close()
    report["duplicates_dropped"] = report["rows_read"] - report["rows_added"]
    manifest = {"version": manifest["version"] + 1, "segments": sorted(done | {_segment_key(s) for s in new})}
    _write_atomically(warehouse / "_manifest.json", json.dumps(manifest, indent=1))
    report["version"] = manifest["version"]
    return report


def events_glob(warehouse) -> str:
    return str(pathlib.Path(warehouse) / "events" / "*" / "events.parquet")


def partitions(warehouse) -> list:
    return sorted(p.parent.name.split("=", 1)[1] for p in (pathlib.Path(warehouse) / "events").glob("date=*/events.parquet"))
