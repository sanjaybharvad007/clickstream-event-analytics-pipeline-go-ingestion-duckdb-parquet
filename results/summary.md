| Measurement | Value |
|---|---|
| Ingest, sync, 1 events/request | 10,984 events/s, p50 0.6 ms, p99 2.2 ms |
| Ingest, sync, 10 events/request | 79,136 events/s, p50 0.8 ms, p99 3.3 ms |
| Ingest, sync, 100 events/request | 348,441 events/s, p50 2.1 ms, p99 4.7 ms |
| Ingest, sync, 1000 events/request | 533,864 events/s, p50 13.3 ms, p99 37.8 ms |
| Ingest, async, 1 events/request | 25,322 events/s, p50 0.2 ms, p99 1.8 ms |
| Ingest, async, 10 events/request | 158,268 events/s, p50 0.3 ms, p99 3.3 ms |
| Ingest, async, 100 events/request | 470,191 events/s, p50 1.3 ms, p99 6.0 ms |
| Ingest, async, 1000 events/request | 502,393 events/s, p50 12.7 ms, p99 49.0 ms |
| Acknowledged events lost in 5 crashes, sync | [0, 0, 0, 0, 0] |
| Acknowledged events lost in 5 crashes, async | [0, 0, 0, 50, 742] |
| Duplicates 0%: numbers wrong with / without dedup (of 79) | 0 / 0 |
| Duplicates 1%: numbers wrong with / without dedup (of 79) | 0 / 41 |
| Duplicates 5%: numbers wrong with / without dedup (of 79) | 0 / 45 |
| Duplicates 20%: numbers wrong with / without dedup (of 79) | 0 / 45 |
| Backpressure: requests refused with 429, then lost | 1106 of 7874, 0 |
| Compaction speed | 499,144 events/s |
| Bytes per event: NDJSON / gzip / Parquet | 130 / 19.2 / 7.2 |
