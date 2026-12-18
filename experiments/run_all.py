"""Run every measurement reported in the README and write results/*.json.

    python experiments/run_all.py              # everything (about 2 minutes on two cores)
    python experiments/run_all.py durability   # one experiment

Needs Go (to build the collector and load generator) and the Python requirements.
"""
import gzip
import json
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

import duckdb

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from eventpipe import compact, pipeline, transform, verify      # noqa: E402

RESULTS = ROOT / "results"
BIN = ROOT / "bin"


def save(name, obj):
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(obj, indent=1))
    print(f"wrote results/{name}.json", flush=True)


def build():
    BIN.mkdir(exist_ok=True)
    for name in ("ingestd", "loadgen"):
        subprocess.run(["go", "build", "-o", str(BIN / name), f"./cmd/{name}"], cwd=ROOT, check=True)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def metrics(url) -> dict:
    out = {}
    for line in urllib.request.urlopen(url + "/metrics", timeout=5).read().decode().splitlines():
        if line and not line.startswith("#") and "{" not in line:
            key, value = line.split()
            out[key] = int(value)
    return out


class Collector:
    def __init__(self, raw, *flags):
        self.raw, self.flags = raw, flags
