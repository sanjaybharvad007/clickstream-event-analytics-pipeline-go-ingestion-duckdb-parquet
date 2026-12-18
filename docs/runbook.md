# Runbook

## The collector answers 429

The write queue is full: the disk is slower than the incoming traffic. Clients are expected to retry, and
nothing is lost while they do. Look at `ingest_queue_depth` and `ingest_requests_throttled_total`. If it
persists, the options are larger client batches (throughput rises 32 times from 1 to 100 events per
request), a faster disk, or more collectors behind a load balancer writing to separate directories.

## The collector was killed or the machine restarted

Start it again. Recovery runs before it listens: open segments are sealed and a torn final line is dropped.
In the default mode no acknowledged event is lost. Clients that were waiting for an answer will retry, which
creates duplicates that the batch layer removes.

## The pipeline run failed at "quality"

`warehouse/quality.json` lists every check with its value. No table was rebuilt, so the dashboard still
shows the previous good run. Typical causes: a client release that sends a new event type
(`known_event_types`), or files copied into the raw directory by hand (`rows_in_the_right_partition`).
Fix the cause, then `python -m eventpipe run --raw ... --warehouse ... --force`.
