# Clickstream Event Analytics Pipeline: Go Ingestion Service with Write-Ahead Log, DuckDB and Parquet Batch Layer, Exactly-Once Results

An event pipeline of the kind every product company runs: a collector that takes events over HTTP and must
not lose them, a batch layer that turns the raw log into clean tables, and analytics on top (sessions,
daily active users, funnel, retention, revenue).

The part that makes it more than plumbing: the load generator simulates users **and writes down the exact
right answer** (how many sessions, how many active users each day, how much revenue). Events are then sent
the way a real network delivers them, out of order and some of them twice, through the real collector, and
the pipeline's output is compared with the truth **for equality**, not for plausibility. The collector is
also killed with `kill -9` in the middle of a load to measure what is lost.

Every number below was measured by running the code in this repository. The parts that could **not** be
run where this was built (Docker, Docker Compose, GitHub Actions) are listed under
[What was not run](#what-was-not-run).

## Results in one table

| Question | Measured answer |
|---|---|
| Is the output exactly right when events arrive twice and out of order? | Yes. All 79 checked numbers equal the simulator's truth at 0%, 1%, 5% and 20% duplicate delivery. |
| What if the deduplication step is switched off? | 41 to 45 of the 79 numbers are wrong. Revenue is overstated by 0.9%, 5.1% and 20.5%. Session and active-user counts stay right, which is why this bug hides. |
| Are acknowledged events lost when the collector is killed? | Acknowledging after fsync: 0 lost in 5 crashes (100,000 to 260,000 acknowledged events each). Acknowledging on enqueue: 0, 0, 0, 50 and 742 lost. |
| What does the durable mode cost? | Between nothing and 2.3 times, depending on request size: 10,984 against 25,322 events per second at one event per request; 533,864 against 502,393 at 1,000 per request. |
| How fast is ingestion? | Up to 534,000 events per second with durable acknowledgement (1,000 events per request, 8 connections, two shared cores). |
| What happens when the disk cannot keep up? | With the queue cut to 4 requests under 64 connections, 1,106 of 7,874 requests were refused with 429 and retried; none was lost and the output was still exact. |
| How fast is the batch layer? | 499,000 events per second for compaction; the whole pipeline over 1.0 million events in 2.9 seconds. |
| What does Parquet buy? | 7.2 bytes per event against 130 for the raw JSON lines and 19.2 for gzip; the same aggregate query in 114 ms against 244 ms and 346 ms. |
| Does a rerun with nothing new do any work? | No: all eight tasks are skipped in 0.3 ms. |

## Contents

1. [How it works](#how-it-works)
2. [Technologies](#technologies)
3. [Quick start](#quick-start)
4. [Design](#design)
5. [Findings](#findings)
6. [Results](#results)
7. [What did not work](#what-did-not-work)
8. [Limitations](#limitations)
9. [What was not run](#what-was-not-run)
10. [Reproducing](#reproducing)
11. [Repository layout](#repository-layout)
12. [Testing](#testing)
13. [References](#references)

## How it works

```
 clients ──HTTP──► ingestd (Go) ──► segment files ──► compact ──► events table ──► SQL ──► gold tables ──► dashboard
 (loadgen)         validate          seg-*.ndjson.gz   dedup,      Parquet by       sessions, daily,        one HTML
                   group commit      append-only       partition   date             funnel, retention,      file
                   fsync, then ack   sealed when full                               products
                        │                                  │
                        ▼                                  ▼
                   /metrics                          quality checks (a failure stops the run)

 loadgen also writes truth.json ─────────────────────────────────────────────► verify: output == truth
```

Delivery is **at-least-once**: a client that gets no answer sends again, so the raw log can contain an event
twice. Results are **exactly-once** because the batch layer deduplicates on the event id. These are two
separate guarantees made by two separate components, and each is tested by breaking the other.

## Technologies

Run and tested here:

| Technology | What it does in this project |
|---|---|
| Go (standard library only) | the collector, the simulator and the load generator |
| `net/http` | the ingestion API |
| Goroutines and channels | the single-writer queue and group commit |
| NDJSON | the raw log format, one event per line |
| gzip | compression of sealed segments in the background |
| Python 3 | the batch layer |
| DuckDB (SQL) | reading the raw log, deduplication, every analytics table, the quality checks |
| Parquet with zstd | the events table and the gold tables |
| pandas | handing tables to Python code and tests |
| HTML, CSS, JavaScript, SVG | the dashboard, a single self-contained file |
| Node.js | runs the dashboard's script in a test |
| Prometheus text format | the collector's `/metrics` |
| pytest | 46 Python tests, including ones that drive the real Go binaries |
| Hypothesis | property test: SQL equals a plain-Python reference on arbitrary events |
| Go `testing` with the race detector | 27 Go tests |
| Bash, Make | demo script and task shortcuts |
| Matplotlib | figures |

Written but not run (see [What was not run](#what-was-not-run)): Docker, Docker Compose, GitHub Actions.

## Quick start

```bash
pip install -r requirements.txt
make test          # go vet, 27 Go tests, 46 Python tests
make demo          # collector + simulated traffic + pipeline + comparison with the truth
```

By hand:

```bash
make build
./bin/ingestd -addr 127.0.0.1:8080 -dir data/raw &
./bin/loadgen -url http://127.0.0.1:8080 -users 5000 -days 14 -dup 0.02 -truth data/truth.json
kill -TERM %1                                    # graceful: flushes and seals the last segment

python -m eventpipe run    --raw data/raw --warehouse warehouse
python -m eventpipe verify --warehouse warehouse --truth data/truth.json      # prints "exact match"
open warehouse/dashboard.html
```

Sending an event yourself:

```bash
curl -s 127.0.0.1:8080/v1/events -d '[{"event_id":"e1","user_id":"u1","ts":1767225600000,"type":"page_view","page":"/"}]'
# {"accepted":1,"rejected":0}
```

## Design
