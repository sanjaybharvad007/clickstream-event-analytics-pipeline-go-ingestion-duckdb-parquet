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
