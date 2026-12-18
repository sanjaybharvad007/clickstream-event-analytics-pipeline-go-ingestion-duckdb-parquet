"""Checks on the events table that must hold before anything is computed from it.

A failed check stops the pipeline: a wrong dashboard is worse than a late one.
A warning is reported and does not stop it.
"""
import duckdb

from . import EVENT_TYPES
from .compact import events_glob


def _check(name, status, value, detail):
    return {"check": name, "status": status, "value": value, "detail": detail}


def run_checks(warehouse, min_volume_ratio: float = 0.3, max_late_share: float = 0.05) -> list:
    con = duckdb.connect()
    con.execute(f"CREATE VIEW events AS SELECT *, CAST(regexp_extract(filename, 'date=([0-9-]+)', 1) AS DATE) AS partition_date FROM read_parquet('{events_glob(warehouse)}', filename = true)")
    one = lambda sql: con.execute(sql).fetchone()[0]
    out = []
    total = one("SELECT count(*) FROM events")
    out.append(_check("not_empty", "pass" if total > 0 else "fail", total, "rows in the events table"))
    if total == 0:
        return out
    duplicates = total - one("SELECT count(DISTINCT event_id) FROM events")
    out.append(_check("event_id_unique", "pass" if duplicates == 0 else "fail", duplicates, "rows sharing an event_id with another row"))
    nulls = one("SELECT count(*) FROM events WHERE event_id IS NULL OR user_id IS NULL OR ts IS NULL OR type IS NULL OR event_id = '' OR user_id = ''")
    out.append(_check("required_fields_present", "pass" if nulls == 0 else "fail", nulls, "rows with a missing id, user, time or type"))
    types = ", ".join(f"'{t}'" for t in EVENT_TYPES)
    unknown = one(f"SELECT count(*) FROM events WHERE type NOT IN ({types})")
    out.append(_check("known_event_types", "pass" if unknown == 0 else "fail", unknown, "rows with a type outside the contract"))
    bad_amount = one("SELECT count(*) FROM events WHERE (type = 'purchase' AND (amount IS NULL OR amount <= 0)) OR (type <> 'purchase' AND coalesce(amount, 0) <> 0)")
    out.append(_check("amount_only_on_purchases", "pass" if bad_amount == 0 else "fail", bad_amount, "purchases without a positive amount, or other events with one"))
    misplaced = one("SELECT count(*) FROM events WHERE CAST(to_timestamp(ts / 1000) AT TIME ZONE 'UTC' AS DATE) <> partition_date")
    out.append(_check("rows_in_the_right_partition", "pass" if misplaced == 0 else "fail", misplaced, "rows whose timestamp is not in their date directory"))
    orphans = one("SELECT count(*) FROM events WHERE type IN ('product_view', 'add_to_cart', 'purchase') AND coalesce(product_id, '') = ''")
    out.append(_check("product_events_have_a_product", "pass" if orphans == 0 else "fail", orphans, "product events without a product_id"))
    late = one("SELECT avg(CASE WHEN received_at - ts > 86400000 THEN 1.0 ELSE 0.0 END) FROM events")
    out.append(_check("late_arrivals", "pass" if late <= max_late_share else "warn", round(late, 4), "share of events received more than a day after they happened"))
    volumes = con.execute("SELECT partition_date, count(*) FROM events GROUP BY 1 ORDER BY 1").fetchall()
    if len(volumes) >= 4:           # the last date is usually still filling, so it is not judged
        counts = sorted(c for _, c in volumes[:-1])
        median = counts[len(counts) // 2]
        low = [str(d) for d, c in volumes[:-1] if c < min_volume_ratio * median]
        out.append(_check("daily_volume", "pass" if not low else "warn", len(low), "dates with under 30% of the median volume: " + (", ".join(low) or "none")))
    con.close()
    return out


def failed(checks: list) -> list:
    return [c for c in checks if c["status"] == "fail"]
