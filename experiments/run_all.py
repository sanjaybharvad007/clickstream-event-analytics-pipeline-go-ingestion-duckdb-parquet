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

    def __enter__(self):
        port = free_port()
        self.proc = subprocess.Popen([str(BIN / "ingestd"), "-addr", f"127.0.0.1:{port}", "-dir", str(self.raw), *self.flags], stderr=subprocess.DEVNULL)
        self.url = f"http://127.0.0.1:{port}"
        for _ in range(200):
            try:
                urllib.request.urlopen(self.url + "/health", timeout=1)
                return self
            except OSError:
                time.sleep(0.02)
        raise RuntimeError("collector did not start")

    def __exit__(self, *exc):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            self.proc.wait(30)


def loadgen(*args) -> dict:
    out = subprocess.run([str(BIN / "loadgen"), *map(str, args)], capture_output=True, text=True, check=True).stdout
    return json.loads(out) if out.lstrip().startswith("{") else {}


def ingestion():
    """Throughput and latency of the collector: durable or fast acknowledgement, by events per request."""
    out = {"runs": [], "note": "collector and load generator share two cores; 8 connections"}
    for sync in (True, False):
        for batch, limit in ((1, 20000), (10, 100000), (100, 400000), (1000, 0)):
            tmp = pathlib.Path(tempfile.mkdtemp())
            with Collector(tmp / "raw", f"-sync={'true' if sync else 'false'}", "-compress=false") as c:
                r = loadgen("-url", c.url, "-users", 20000, "-days", 14, "-batch", batch, "-concurrency", 8, "-limit", limit)
                m = metrics(c.url)
            r.update(sync=sync, write_batches=m["ingest_write_batches_total"], events_per_write=m["ingest_events_written_total"] / max(m["ingest_write_batches_total"], 1),
                     requests_per_write=m["ingest_requests_total"] / max(m["ingest_write_batches_total"], 1))
            out["runs"].append(r)
            print({k: (round(v, 1) if isinstance(v, float) else v) for k, v in r.items() if k in ("sync", "batch", "events_per_second", "p50_ms", "p99_ms", "requests_per_write")}, flush=True)
            shutil.rmtree(tmp)
    save("ingestion", out)


def durability():
    """Kill the collector with SIGKILL in the middle of a load. Which acknowledged events are gone after restart?"""
    out = {"trials": [], "note": "SIGKILL only. Data already handed to the operating system survives a process kill with or without fsync; a power failure was not tested."}
    for sync in (True, False):
        for trial in range(5):
            tmp = pathlib.Path(tempfile.mkdtemp())
            raw, acked = tmp / "raw", tmp / "acked.txt"
            with Collector(raw, f"-sync={'true' if sync else 'false'}", "-segment-mb", "4") as c:
                load = subprocess.Popen([str(BIN / "loadgen"), "-url", c.url, "-users", "20000", "-days", "14", "-seed", str(trial + 1), "-batch", "50", "-concurrency", "8",
                                         "-retries", "0", "-acked", str(acked)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                while metrics(c.url)["ingest_events_accepted_total"] < 100_000 + 40_000 * trial:
                    time.sleep(0.002)
                c.proc.kill()
                c.proc.wait()
                load.wait(120)
            torn = sum(p.stat().st_size for p in raw.glob("*.open"))
            with Collector(raw):                                  # restart: recovery seals what the crash left open
                pass
            compact.compact(raw, tmp / "wh")
            stored = {r[0] for r in duckdb.connect().execute(f"SELECT event_id FROM read_parquet('{compact.events_glob(tmp / 'wh')}')").fetchall()}
            acknowledged = set(acked.read_text().split())
            row = {"sync": sync, "trial": trial, "acknowledged": len(acknowledged), "stored": len(stored), "acknowledged_but_lost": len(acknowledged - stored),
                   "stored_but_never_acknowledged": len(stored - acknowledged), "open_segment_bytes_at_crash": torn}
            out["trials"].append(row)
            print(row, flush=True)
            shutil.rmtree(tmp)
    save("durability", out)


def correctness():
    """Does the pipeline reproduce the simulator's answer exactly, at each duplicate rate, with and without deduplication?"""
    out = {"runs": []}
    for dup in (0.0, 0.01, 0.05, 0.2):
        tmp = pathlib.Path(tempfile.mkdtemp())
        raw, truth_path = tmp / "raw", tmp / "truth.json"
        with Collector(raw, "-segment-mb", "8") as c:
            load = loadgen("-url", c.url, "-users", 5000, "-days", 14, "-dup", dup, "-shuffle", 5000, "-truth", truth_path)
        truth = json.loads(truth_path.read_text())
        row = {"duplicate_rate": dup, "events_sent": load["events_sent"], "unique_events": load["unique_events"], "segments": len(compact.sealed_segments(raw))}
        for dedup in (True, False):
            wh = tmp / f"wh_{dedup}"
            compact.compact(raw, wh, dedup=dedup)
            transform.build_sessions(wh)
            for name, _ in transform.TABLES:
                transform.build_table(wh, name)
            differences = verify.compare(wh, truth)
            daily = transform.read(wh, "daily")
            funnel = dict(zip(transform.read(wh, "funnel")["name"], transform.read(wh, "funnel")["sessions"]))
            row["with_dedup" if dedup else "without_dedup"] = {
                "numbers_that_differ": len(differences), "numbers_checked": 9 + 5 * len(truth["daily"]),
                "events_error": int(daily["events"].sum()) / truth["events"] - 1, "revenue_error": int(daily["revenue_cents"].sum()) / truth["revenue_cents"] - 1,
                "sessions_error": int(funnel["session"]) / truth["sessions"] - 1,
                "active_users_error": int(daily["active_users"].sum()) / sum(d["active_users"] for d in truth["daily"].values()) - 1}
        out["runs"].append(row)
        print(row, flush=True)
        shutil.rmtree(tmp)
    save("correctness", out)


def backpressure():
    """A collector with a queue of 4 requests under 64 connections: how many requests are refused, and is anything lost?"""
    tmp = pathlib.Path(tempfile.mkdtemp())
    raw, truth_path = tmp / "raw", tmp / "truth.json"
    with Collector(raw, "-queue", "4", "-sync=true") as c:
        load = loadgen("-url", c.url, "-users", 3000, "-days", 14, "-batch", 20, "-concurrency", 64, "-dup", 0, "-retries", 50, "-truth", truth_path)
    wh = tmp / "wh"
    report = pipeline.run(raw, wh)
    out = {"queue_requests": 4, "connections": 64, "requests": load["requests"], "refused_with_429": load["throttled_429"], "retries": load["retries"],
           "failed_requests": load["failed_requests"], "pipeline_ok": report["ok"], "numbers_that_differ_from_truth": len(verify.compare(wh, str(truth_path)))}
    print(out, flush=True)
    shutil.rmtree(tmp)
    save("backpressure", out)


def batch():
    """The batch side at about a million events: speed, storage, query time, incremental reruns."""
    tmp = pathlib.Path(tempfile.mkdtemp())
    raw, truth_path = tmp / "raw", tmp / "truth.json"
    raw.mkdir()
    # two deliveries: the first 13 days, then the last day (plus stragglers), as two sets of segments
    subprocess.run([str(BIN / "loadgen"), "-out", str(tmp / "all.ndjson"), "-users", "20000", "-days", "14", "-dup", "0.02", "-truth", str(truth_path)], check=True, capture_output=True)
    lines = (tmp / "all.ndjson").read_text().splitlines(keepends=True)
    cut = int(len(lines) * 13 / 14)
    (raw / "seg-1.ndjson").write_text("".join(lines[:cut]))
    out = {"events_in_raw_log": len(lines), "first_delivery": cut}
    wh = tmp / "wh"

    first = pipeline.run(raw, wh)
    out["first_run"] = {name: {"status": t["status"], "seconds": t["seconds"]} for name, t in first["tasks"].items()}
    out["first_run_seconds"] = first["seconds"]
    out["compact_events_per_second"] = cut / first["tasks"]["compact"]["seconds"]
    again = pipeline.run(raw, wh)
    out["rerun_nothing_new"] = {"seconds": again["seconds"], "statuses": sorted({t["status"] for t in again["tasks"].values()})}
    (raw / "seg-2.ndjson").write_text("".join(lines[cut:]))
    second = pipeline.run(raw, wh)
    out["second_run"] = {name: {"status": t["status"], "seconds": t["seconds"]} for name, t in second["tasks"].items()}
    out["second_run_seconds"] = second["seconds"]
    out["second_run_dates_rewritten"] = len(second["tasks"]["compact"]["result"]["dates_rewritten"])
    out["dates_total"] = len(compact.partitions(wh))
    out["numbers_that_differ_from_truth"] = len(verify.compare(wh, str(truth_path)))

    # storage: the same events as NDJSON, gzip NDJSON and Parquet
    unique = duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{compact.events_glob(wh)}')").fetchone()[0]
    raw_bytes = sum(p.stat().st_size for p in raw.glob("*.ndjson"))
    with gzip.open(tmp / "all.ndjson.gz", "wb", compresslevel=1) as f:
        f.write("".join(lines).encode())
    parquet_bytes = sum(p.stat().st_size for p in (wh / "events").glob("*/events.parquet"))
    out["storage"] = {"unique_events": unique, "ndjson_bytes_per_event": raw_bytes / len(lines), "gzip_bytes_per_event": (tmp / "all.ndjson.gz").stat().st_size / len(lines),
                      "parquet_bytes_per_event": parquet_bytes / unique}

    # the same question asked of each format: revenue and distinct users per day
    question = "SELECT CAST(to_timestamp(ts / 1000) AT TIME ZONE 'UTC' AS DATE) AS d, count(DISTINCT user_id), sum(amount) FROM {src} GROUP BY 1"
    sources = {"parquet": f"read_parquet('{compact.events_glob(wh)}')",
               "ndjson": f"read_json('{raw}/*.ndjson', format='newline_delimited', columns={compact.COLUMNS!r})",
               "gzip_ndjson": f"read_json('{tmp}/all.ndjson.gz', format='newline_delimited', columns={compact.COLUMNS!r})"}
    out["query_seconds"] = {}
    for name, src in sources.items():
        best = min(_timed(lambda: duckdb.connect().execute(question.format(src=src)).fetchall()) for _ in range(3))
        out["query_seconds"][name] = best
    one_day = f"SELECT count(*), sum(amount) FROM read_parquet('{compact.events_glob(wh)}', hive_partitioning = true) WHERE date = '2026-01-07'"
    out["query_seconds"]["parquet_one_date_via_partition"] = min(_timed(lambda: duckdb.connect().execute(one_day).fetchall()) for _ in range(3))
    print(json.dumps(out, indent=1), flush=True)
    shutil.rmtree(tmp)
    save("batch", out)


def _timed(fn) -> float:
    t0 = time.perf_counter()
    fn()
    return time.perf_counter() - t0


EXPERIMENTS = {"ingestion": ingestion, "durability": durability, "correctness": correctness, "backpressure": backpressure, "batch": batch}

if __name__ == "__main__":
    build()
    for name in sys.argv[1:] or list(EXPERIMENTS):
        t0 = time.time()
        print(f"== {name}", flush=True)
        EXPERIMENTS[name]()
        print(f"   {time.time() - t0:.0f} s", flush=True)
