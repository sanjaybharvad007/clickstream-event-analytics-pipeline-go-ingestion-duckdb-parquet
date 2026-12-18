import gzip
import json
import pathlib
import shutil
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

T0 = 1767225600000          # 2026-01-01 00:00 UTC in milliseconds
MINUTE, HOUR, DAY = 60_000, 3_600_000, 86_400_000


def event(i, user="u1", ts=T0, type="page_view", amount=None, product=None, received_at=None):
    e = {"event_id": f"e{i}", "user_id": user, "ts": ts, "type": type, "received_at": received_at if received_at is not None else ts + 1000}
    if type == "page_view":
        e["page"] = "/"
    else:
        e["product_id"] = product or "p1"
    if amount is not None:
        e["amount"] = amount
    return e
