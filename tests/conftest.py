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


def write_segment(raw_dir, name, events, compress=False):
    """Write events the way the collector does: one JSON object per line in a sealed segment."""
    raw = pathlib.Path(raw_dir)
    raw.mkdir(parents=True, exist_ok=True)
    text = "".join(json.dumps(e) + "\n" for e in events)
    if compress:
        with gzip.open(raw / f"{name}.ndjson.gz", "wt") as f:
            f.write(text)
    else:
        (raw / f"{name}.ndjson").write_text(text)


@pytest.fixture()
def dirs(tmp_path):
    return tmp_path / "raw", tmp_path / "warehouse"


@pytest.fixture(scope="session")
def binaries(tmp_path_factory):
    """The Go collector and load generator, built once. Tests that need them are skipped without Go."""
    if shutil.which("go") is None:
        pytest.skip("Go is not installed")
    out = tmp_path_factory.mktemp("bin")
    for name in ("ingestd", "loadgen"):
        subprocess.run(["go", "build", "-o", str(out / name), f"./cmd/{name}"], cwd=ROOT, check=True)
    return out
