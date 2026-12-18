"""The same analytics written the slow, obvious way in plain Python.

Nothing in the pipeline uses this. It exists so that tests can compare the
SQL with an independent implementation on arbitrary inputs.
"""
import datetime
from collections import defaultdict

from . import SESSION_GAP_MS


def date_of(ts_ms: int) -> datetime.date:
    return datetime.datetime.fromtimestamp(ts_ms / 1000, datetime.timezone.utc).date()


def dedup(events: list) -> list:
    """Keep the first-received copy of each event id."""
    best = {}
    for e in events:
        key = (e.get("received_at", 0), e["ts"], e["user_id"])
        if e["event_id"] not in best or key < best[e["event_id"]][0]:
            best[e["event_id"]] = (key, e)
    return [e for _, e in best.values()]


def sessions(events: list) -> list:
    by_user = defaultdict(list)
    for e in events:
        by_user[e["user_id"]].append(e)
    out = []
    for user, rows in by_user.items():
        rows.sort(key=lambda e: (e["ts"], e["event_id"]))
        current = None
        for e in rows:
            if current is None or e["ts"] - current["end_ts"] > SESSION_GAP_MS:
                current = {"user_id": user, "start_ts": e["ts"], "end_ts": e["ts"], "events": 0, "viewed_product": False, "added_to_cart": False,
                           "purchased": False, "revenue_cents": 0.0}
                out.append(current)
            current["end_ts"] = e["ts"]
            current["events"] += 1
            current["viewed_product"] |= e["type"] == "product_view"
            current["added_to_cart"] |= e["type"] == "add_to_cart"
            current["purchased"] |= e["type"] == "purchase"
            current["revenue_cents"] += (e.get("amount") or 0) * 100
    for s in out:
        s["revenue_cents"] = round(s["revenue_cents"])
        s["start_date"] = date_of(s["start_ts"])
    return out


def daily(events: list) -> dict:
    out = defaultdict(lambda: {"events": 0, "users": set(), "sessions": 0, "purchases": 0, "revenue": 0.0})
    for e in events:
        d = out[date_of(e["ts"])]
        d["events"] += 1
        d["users"].add(e["user_id"])
        d["purchases"] += e["type"] == "purchase"
        d["revenue"] += (e.get("amount") or 0) * 100
    for s in sessions(events):
        out[s["start_date"]]["sessions"] += 1
    return {date: {"events": d["events"], "active_users": len(d["users"]), "sessions": d["sessions"], "purchases": d["purchases"], "revenue_cents": round(d["revenue"])}
            for date, d in out.items()}


def retention(events: list) -> dict:
    """{(cohort_date, day_offset): users}"""
    days = defaultdict(set)
    for e in events:
        days[e["user_id"]].add(date_of(e["ts"]))
    out = defaultdict(int)
    for active in days.values():
        first = min(active)
        for d in active:
            out[(first, (d - first).days)] += 1
    return dict(out)
