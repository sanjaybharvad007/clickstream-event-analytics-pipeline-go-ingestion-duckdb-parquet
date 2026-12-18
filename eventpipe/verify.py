"""Compare the pipeline's output with the simulator's ground truth, number by number."""
import json

from . import transform


def compare(warehouse, truth) -> list:
    """Every difference between the gold tables and the truth, as (what, expected, got). Empty means exact."""
    if not isinstance(truth, dict):
        truth = json.loads(open(truth).read())
    out = []

    def check(what, expected, got):
        if expected != got:
            out.append((what, expected, got))

    daily = transform.read(warehouse, "daily")
    check("events", truth["events"], int(daily["events"].sum()))
    check("revenue_cents", truth["revenue_cents"], int(daily["revenue_cents"].sum()))
    check("purchases", truth["by_type"].get("purchase", 0), int(daily["purchases"].sum()))
    check("days", sorted(truth["daily"]), sorted(str(d)[:10] for d in daily["date"]))
    for row in daily.to_dict("records"):
        expected = truth["daily"].get(str(row["date"])[:10])
        if expected is None:
            continue
        for key in ("events", "active_users", "sessions", "purchases", "revenue_cents"):
            check(f"{str(row['date'])[:10]}.{key}", expected[key], int(row[key]))
    funnel = dict(zip(transform.read(warehouse, "funnel")["name"], transform.read(warehouse, "funnel")["sessions"]))
    check("sessions", truth["sessions"], int(funnel["session"]))
    check("sessions_with_product_view", truth["sessions_with_product_view"], int(funnel["product_view"]))
    check("sessions_with_cart", truth["sessions_with_cart"], int(funnel["add_to_cart"]))
    check("sessions_with_purchase", truth["sessions_with_purchase"], int(funnel["purchase"]))
    retention = transform.read(warehouse, "retention")
    check("users", truth["users"], int(retention[retention["day_offset"] == 0]["users"].sum()))
    return out
