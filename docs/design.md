# Design notes

## Two guarantees, two owners

The collector promises: *an event I acknowledged is on disk*. It does not promise to store an event only
once, and cannot: if the acknowledgement is lost on the way back, the client has to send again, and the
collector has no way of knowing the second copy from a new event without keeping every id it has ever seen.

The batch layer promises: *each event id appears once in the events table*. It can, cheaply, because it sees
whole partitions at a time.

Putting deduplication in the batch layer rather than the collector keeps the collector stateless apart from
its log, which is what lets it be fast and restart instantly.

## Why acknowledgement waits for fsync

`write()` returns when the data is in the operating system's cache. If the machine loses power before the
cache is flushed, the data is gone although the program was told the write succeeded. `fsync` returns when
the device has it. A collector that acknowledges before fsync is telling clients something it does not know.

The cost of fsync is paid once per group of requests, not once per request. Under load, requests queue
while the previous fsync is in flight and are then written together.

## What recovery can assume

A segment is only ever appended to, and a line is acknowledged only after the fsync that covers it. So after
a crash the open segment is a sequence of complete lines, possibly followed by one partial line from a write
that was in flight. Everything before the last newline is kept. The partial line is discarded; nobody was
told it was stored.

## Why sealed names instead of locks

The batch layer and the collector share a directory and nothing else. The collector publishes a segment by
renaming it, which is atomic on a POSIX file system; the batch layer lists `*.ndjson` and `*.ndjson.gz`. A
segment that is compressed later keeps the same base name, and the manifest records base names, so it is
not read twice. During the short time both the plain and the compressed file exist, both may be read; they
contain the same events and deduplication removes the copies.

## Event time, not arrival time

Events are partitioned and analysed by `ts`, the time they happened, and `received_at` is only used to pick
which duplicate to keep and to measure lateness. An event that arrives three days late changes the numbers
for the day it happened. This is the correct answer and the inconvenient one: a past day's numbers are not
final until the stragglers stop. The pipeline handles it by rewriting the affected date.

## Session definition

A session is a maximal run of one user's events in which no gap exceeds 30 minutes. A gap of exactly 30
minutes stays in the session (`gap > 1800000` starts a new one); the Go simulator, the SQL and the Python
reference all use the same constant and a test pins the boundary. Ties in time are broken by event id so
that the result does not depend on row order.

A session belongs to the date on which it started. A session over midnight therefore adds to the first
day's session count and to both days' active users.

## Why a reference implementation

A SQL query with three window functions is easy to get subtly wrong, and a wrong query run on data from a
simulator written by the same person can still agree with a truth that shares the misunderstanding. The
reference is written in a different style (loops over sorted lists) and Hypothesis feeds both the kind of
input nobody writes by hand: one event, ten events in the same millisecond, a user whose every event is
duplicated.
