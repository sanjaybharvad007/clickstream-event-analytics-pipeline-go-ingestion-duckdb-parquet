"""The whole batch pipeline, and the whole system with the real Go collector."""
import json
import shutil
import signal
import socket
import subprocess
import time
import urllib.request

import pytest

from eventpipe import compact, dashboard, pipeline, transform, verify
from eventpipe.__main__ import main
from tests.conftest import DAY, HOUR, ROOT, T0, event, write_segment


def statuses(report):
    return {name: t["status"] for name, t in report["tasks"].items()}


def sample(n_days=4):
    events = []
    for d in range(n_days):
        for u in range(6):
            base = T0 + d * DAY + u * HOUR
            events += [event(f"{d}-{u}-a", user=f"u{u}", ts=base), event(f"{d}-{u}-b", user=f"u{u}", ts=base + 1000, type="product_view")]
            if u % 2 == 0:
                events += [event(f"{d}-{u}-c", user=f"u{u}", ts=base + 2000, type="add_to_cart"), event(f"{d}-{u}-d", user=f"u{u}", ts=base + 3000, type="purchase", amount=9.5)]
    return events
