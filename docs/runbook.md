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

## Revenue jumped but sessions did not

That is the signature of duplicates reaching the tables (README, finding 2). Check `event_id_unique` in
`quality.json`; if it passes, the jump is real.

## Numbers for a past day changed

Expected when late events arrive: they are counted on the day they happened. `late_arrivals` in
`quality.json` gives the share of events that arrived more than a day late.

## Rebuilding everything from the raw log

Delete the warehouse directory and run the pipeline. The raw segments are the source of truth and are never
modified by the batch layer; the result is the same as before, which `test_rerunning_changes_nothing` and
`test_a_crash_before_the_manifest_update_is_harmless` check.

## Disk is filling up

Sealed segments are compressed to about 19 bytes per event and are not deleted by anything in this
repository. Once a segment is listed in `warehouse/_manifest.json` its events are in Parquet at about 7
bytes per event, and the segment can be archived or removed.
