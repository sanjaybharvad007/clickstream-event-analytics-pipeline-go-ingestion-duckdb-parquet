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

### The collector (`ingest/`, `cmd/ingestd`)

`POST /v1/events` takes a JSON array or newline-delimited JSON. Each event is validated against the
contract (`ingest/event.go`): an id, a user, a timestamp that is neither before 2020 nor more than a day in
the future, one of four types, a product on product events, a positive amount on purchases and no amount
anywhere else. Invalid events are rejected individually with a reason; the valid ones in the same request
are still accepted, and the response says which index failed and why.

Accepted events go to a single writer goroutine through a bounded channel. The writer takes one waiting
request, then every other request already waiting, writes them all, calls fsync once, and only then wakes
the HTTP handlers (**group commit**). One fsync therefore covers many requests when the load is high, and
latency is one fsync when it is low.

If the channel is full, the collector answers `429` with `Retry-After` instead of buffering without limit.
A collector that accepts faster than it can write eventually runs out of memory and loses everything in it.

`-sync=false` acknowledges as soon as the event is queued, before it is written. It is faster for small
requests and loses acknowledged events in a crash; both are measured below.

### The log (`ingest/wal.go`)

Events are appended to `seg-<time>-<n>.open`. At 64 MB (configurable) the segment is fsynced, closed and
renamed to `.ndjson`, and a background goroutine compresses it to `.ndjson.gz` under a temporary name that
is renamed when complete. Readers only look at sealed names, so the batch layer never sees a half-written
file, and nothing needs a lock.

After a crash, startup finds `.open` files, cuts off a torn final line if there is one, and seals them. A
torn line was never acknowledged in durable mode, because acknowledgement comes after fsync.

### The simulator (`simulate/`, `cmd/loadgen`)

Users arrive over the period, come back at their own rate, and half of them stop coming at some point. A
session is a walk through page view, product view, add to cart and purchase with fixed probabilities. Gaps
inside a session are capped at 29 minutes and gaps between sessions are at least 31, so the number of
sessions is unambiguous. While generating, the simulator counts everything the pipeline will later be asked
for and writes it to `truth.json`. A Go test recounts the truth from the events alone, so the truth is not
taken on trust either.

`Disorder` then shuffles events within windows and re-sends a chosen fraction at a random later point.

### Compaction (`eventpipe/compact.py`)

Reads the sealed segments not yet listed in a manifest, and for each UTC date they touch writes
`(existing rows + new rows)`, deduplicated on `event_id`, to a temporary Parquet file that is renamed into
place. The manifest is written last. If the process dies in between, the next run reads the same segments
again and deduplication makes that a no-op; a test deletes the manifest to prove it.

### Analytics (`eventpipe/transform.py`)

Five SQL statements. Sessions use the standard pattern: `lag` to get the gap to the user's previous event, a
running sum of "gap over 30 minutes" as the session number. Daily metrics count a session on the date it
started. Retention groups users by first active date and counts who is active N days later.

`eventpipe/reference.py` implements sessions, daily metrics and retention again in plain Python loops. It
is used only by tests, to check the SQL on inputs nobody thought of.

### Quality checks and the task runner

`quality.py` runs nine checks on the events table (unique ids, required fields, known types, amounts only
on purchases, rows in the right date directory, late arrivals, daily volume). A failed check stops the run
before any table is built; a warning does not.

`dag.py` is a small task runner: topological order, retries with exponential backoff, "upstream failed"
propagation that leaves unrelated branches running, and a fingerprint per task so that work whose inputs
have not changed is skipped.

## Findings

1. **Exactly-once results from at-least-once delivery hold up under test.** With up to 20% of events
   delivered twice and all of them shuffled, every one of 79 numbers (5 metrics for each of 14 days, plus
   totals and funnel steps) equals the truth.
2. **Without deduplication, the wrong numbers are the money numbers, and the others look fine.** Event
   counts and revenue grow by the duplicate rate. Sessions, active users and funnel steps do not move,
   because a duplicate has the same user and time as its original. A dashboard would look healthy while
   revenue was overstated by exactly the retry rate.
3. **Acknowledging after fsync lost nothing in five crashes; acknowledging on enqueue lost events in two of
   five.** The durable mode also left 0 to 250 events stored that the client never saw acknowledged. The
   client retries those, which is where duplicates come from, and why finding 1 matters.
4. **Durability is expensive for single events and free for batches.** At one event per request the durable
   mode handles 43% of the fast mode's throughput (10,984 against 25,322 events per second). At 100 per
   request it handles 74%, and at 1,000 there is no measurable difference.
5. **Batching on the client matters far more than the durability setting.** Going from 1 to 100 events per
   request raises durable throughput 32 times; switching durability off raises it 2.3 times at best.
6. **Group commit merged fewer requests than expected.** Each fsync covered about 2.6 requests with 8
   connections. fsync on this machine is fast enough that the queue rarely builds up. On a disk with slower
   fsync the same code would merge more; that was not measured.
7. **Backpressure works without losing anything.** 14% of requests were refused when the queue was cut to 4;
   the client retried them and the final output was exact.
8. **Parquet is 18 times smaller than the raw log and 2.7 times smaller than gzip**, and still the fastest
   to query. Reading one date through its partition directory takes 15 ms against 114 ms for all dates.
9. **Compaction did not get cheaper for a small late delivery.** Absorbing the last 7% of the log took
   1.13 s against 2.02 s for the first 93%, because late duplicates were spread over all 14 dates and every
   partition was rewritten.

## Results

### Ingestion

Eight connections; the collector and the load generator share two cores. No request failed or was throttled.

| Acknowledge | Events per request | Events per second | Median | 99th percentile |
|---|---|---|---|---|
| after fsync | 1 | 10,984 | 0.6 ms | 2.2 ms |
| after fsync | 10 | 79,136 | 0.8 ms | 3.3 ms |
| after fsync | 100 | 348,441 | 2.1 ms | 4.7 ms |
| after fsync | 1,000 | 533,864 | 13.3 ms | 37.8 ms |
| on enqueue | 1 | 25,322 | 0.2 ms | 1.8 ms |
| on enqueue | 10 | 158,268 | 0.3 ms | 3.3 ms |
| on enqueue | 100 | 470,191 | 1.3 ms | 6.0 ms |
| on enqueue | 1,000 | 502,393 | 12.7 ms | 49.0 ms |

![Ingestion](results/figures/ingestion.png)

### Durability under `kill -9`

The collector is killed once a set number of events has been accepted; it is then restarted, the log is
compacted, and the ids the client saw acknowledged are compared with the ids in the table.

| Acknowledge | Crash | Acknowledged | Acknowledged but lost | Stored but never acknowledged |
|---|---|---|---|---|
| after fsync | 1 | 101,036 | 0 | 50 |
| after fsync | 2 | 140,398 | 0 | 0 |
| after fsync | 3 | 180,021 | 0 | 99 |
| after fsync | 4 | 219,630 | 0 | 250 |
| after fsync | 5 | 260,401 | 0 | 50 |
| on enqueue | 1 | 100,038 | 0 | 0 |
| on enqueue | 2 | 140,896 | 0 | 0 |
| on enqueue | 3 | 180,020 | 0 | 0 |
| on enqueue | 4 | 221,672 | 50 | 0 |
| on enqueue | 5 | 259,805 | 742 | 0 |

![Durability](results/figures/durability.png)

### Correctness against the simulator's truth

5,000 users over 14 days: 259,255 distinct events, sent through the collector, shuffled in windows of 5,000.

| Delivered twice | Events sent | Wrong numbers of 79, with dedup | Without dedup | Revenue error without dedup | Session error without dedup |
|---|---|---|---|---|---|
| 0% | 259,255 | 0 | 0 | 0.0% | 0.0% |
| 1% | 261,890 | 0 | 41 | +0.9% | 0.0% |
| 5% | 272,283 | 0 | 45 | +5.1% | 0.0% |
| 20% | 310,964 | 0 | 45 | +20.5% | 0.0% |

![Correctness](results/figures/correctness.png)

### Batch layer

20,000 users over 14 days: 1,086,350 lines in the raw log, 1,065,523 distinct events.

| Task | First run (1,008,753 lines) | Second run (77,597 more lines) |
|---|---|---|
| compact | 2.02 s | 1.13 s |
| quality | 0.20 s | 0.23 s |
| sessions | 0.37 s | 0.45 s |
| daily | 0.11 s | 0.13 s |
| funnel | 0.02 s | 0.02 s |
| retention | 0.10 s | 0.09 s |
| products | 0.03 s | 0.03 s |
| dashboard | 0.05 s | 0.05 s |
| **total** | **2.93 s** | **2.15 s** |

A third run with nothing new: all tasks skipped, 0.3 ms. The final output matched the truth exactly.

### Storage and query speed

| Format | Bytes per event | Daily users and revenue over all events |
|---|---|---|
| NDJSON (raw log) | 130 | 244 ms |
| gzip NDJSON | 19.2 | 346 ms |
| Parquet, zstd, sorted by user and time | 7.2 | 114 ms |

![Storage and query](results/figures/storage_and_query.png)

## What did not work

* **The crash test was flaky at first.** It killed the collector after a fixed 150 ms. On some runs the
  load generator had not sent anything yet, so there was nothing to lose and nothing to find, and the test
  failed on an empty table. It now polls the collector's metrics and kills it once 20,000 events are in.
* **The same test once ran for two minutes.** After the kill, the load generator retried every remaining
  request five times with backoff. A `-retries` flag was added and the test uses 0.
* **A third flaky test, found only by running the suite 30 times.** The end-to-end test asserted that the
  collector produced at least two segments, with 1.1 MB of events and a 1 MB segment size. Whether a second
  segment appeared depended on how requests happened to be grouped into writes, and it failed in 5 of 30
  runs. The test now sends about 3 MB. The system was right each time; the expectation was wrong.
* **Graceful shutdown had an ordering bug.** `ListenAndServe` returns as soon as shutdown starts, not when
  the in-flight requests are done, so the write queue could be closed while a handler was still about to use
  it. No test caught it, because the tests stop the collector when it is idle. The binary now waits for
  the drain to finish; stopping it under load twice by hand lost no acknowledged event.
* **Incremental compaction saved little** (finding 9). Rewriting whole date partitions is simple and safe
  but a few stragglers per date cost as much as a full day. Appending small files per date and merging them
  occasionally would fix this; it is not built.
* **Group commit shows only a small effect here** (finding 6), so this repository does not demonstrate the
  case it was designed for. The mechanism is tested for correctness (many concurrent clients, every event
  stored once), not shown to be a large win.
* **The "late arrivals" quality check warns on every simulated run.** The simulator's events are dated
  January 2026 and received when the test runs, so all of them are "late". It is a warning, so the pipeline
  continues; on live traffic the check would mean something.
* **Only the gold tables downstream of a change are meant to rerun, but all of them do.** Every table depends
  on the one version number of the events table. Rebuilding everything takes under a second at this size, so
  finer tracking was not worth writing.

## Limitations

* `kill -9` is not a power failure. Data handed to the operating system survives a process kill whether or
  not fsync was called; what the fast mode lost was still in the collector's own queue. Loss of unsynced
  data in a power cut is the reason fsync exists and was not tested, because it cannot be on a shared machine.
* One collector, one disk. There is no replication, so a lost disk loses every event on it. A production
  system would put a replicated log (Kafka or similar) where the segment directory is.
* Deduplication keys on `event_id` alone and trusts clients to generate unique ids. Two different events
  with the same id become one.
* Deduplication only looks within a date partition. A duplicate carries the same timestamp as its original,
  so it lands in the same partition; a client that re-sent an event with a changed timestamp would not be caught.
* Sessions are recomputed over all history on every run. That is 0.4 seconds for a million events and would
  not be acceptable for a billion; sessions that cross a partition boundary make an incremental version harder.
* The batch layer is one process on one machine. DuckDB is fast, but this is not a distributed engine.
* The collector's token check is a single shared secret, compared in plain text, with no TLS.
* The simulator's behaviour is simple (fixed transition probabilities, no seasonality, no bots). The
  pipeline is tested for exactness on it, not for insight.
* Timestamps come from the client and are trusted within wide bounds. There is no correction for skewed clocks.
* Throughput was measured with client and server competing for two cores, and on a disk whose fsync is fast.
  The absolute numbers will differ elsewhere, probably in both directions.

## What was not run

There was no Docker daemon and no GitHub in the environment where this was built. These files were written
carefully but never executed:

* `Dockerfile` (collector) and `deploy/Dockerfile.batch`
* `docker-compose.yml`
* `.github/workflows/ci.yml`

The dashboard was not opened in a browser. Its script is executed under Node against a stub document in a
test, which catches errors in the code but not in the layout. Everything else, including `scripts/demo.sh`,
was run.

## Reproducing

```bash
python experiments/run_all.py     # builds the Go binaries, about 2 minutes, writes results/*.json
python scripts/report.py          # figures and results/summary.md
```

Single experiments: `python experiments/run_all.py ingestion|durability|correctness|backpressure|batch`.
Correctness results are deterministic. Throughput depends on the machine. The durability counts depend on
the instant of the kill and will differ from run to run; the durable mode's zero should not.

## Repository layout

```
ingest/            Go: event contract, segmented write-ahead log, HTTP server with group commit
simulate/          Go: user simulator with ground truth, network disorder
cmd/ingestd/       Go: the collector binary (graceful shutdown)
cmd/loadgen/       Go: the load generator binary
eventpipe/
  compact.py       raw segments -> deduplicated Parquet by date, idempotent
  transform.py     sessions, daily, funnel, retention, products (SQL)
  reference.py     the same analytics in plain Python, for tests
  quality.py       nine data-quality checks
  dag.py           task runner: order, retries, skip unchanged, failure propagation
  pipeline.py      the task graph
  dashboard.py     one self-contained HTML page
  verify.py        output against truth
  __main__.py      command line: run, verify, quality
experiments/run_all.py   every number in this README
scripts/report.py        figures and summary table
scripts/demo.sh          the whole system once
tests/                   46 Python tests
docs/                    design notes, event contract, runbook
results/                 JSON results, figures, summary
```

## Testing

`make test` runs `go vet`, 27 Go tests and 46 Python tests in about 20 seconds.

| Where | What it covers |
|---|---|
| `ingest/event_test.go` | every validation rule |
| `ingest/wal_test.go` | sealing, rotation order, compression, recovery of a torn line, writing after recovery |
| `ingest/server_test.go` | both body formats, partial accept, malformed bodies, size limit, token, concurrent clients losing nothing in either mode, 429 on a full queue, rotation, metrics, clean shutdown |
| `simulate/simulate_test.go` | determinism, validity, the truth against an independent recount, disorder keeps every event |
| `tests/test_compact.py` | partitions, duplicates within and across runs, first copy wins, idempotent reruns, a lost manifest, late events, compressed and re-compressed segments, files still being written |
| `tests/test_transform.py` | session boundaries (29, 30 and 31 minutes), midnight, funnel, retention, and SQL against the Python reference on arbitrary events (Hypothesis) |
| `tests/test_quality.py` | each check passing and failing |
| `tests/test_dag.py` | order, cycles, retries with backoff, failure propagation, skipping, state across processes |
| `tests/test_pipeline.py` | the pipeline end to end; the real collector and load generator with duplicates and disorder, exact against truth; `kill -9` and recovery; the dashboard script under Node |

The Go tests also pass under `go test -race`. Tests that need Go or Node are skipped when they are not installed.

## References

* M. Kleppmann, *Designing Data-Intensive Applications*, O'Reilly 2017. Chapters 3 (log-structured storage),
  10 and 11 (batch and stream processing, at-least-once and exactly-once).
* T. Akidau et al., "The Dataflow Model", VLDB 2015. Event time against processing time, and late data.
* J. Kreps, "The Log: What every software engineer should know about real-time data's unifying
  abstraction", 2013.
* D. DeWitt et al., "Implementation Techniques for Main Memory Database Systems", SIGMOD 1984. Group commit.
* M. Raasveldt and H. Mühleisen, "DuckDB: an Embeddable Analytical Database", SIGMOD 2019.

## License

MIT
