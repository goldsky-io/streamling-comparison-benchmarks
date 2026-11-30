# Results

CPU / mem are the pod's requested limits for the run; usage is what the pod
actually consumed (Container Insights). See the [root README](README.md) for
the full scenario definitions and measurement protocol.

## Kafka + SQL Projection

Kafka (Avro via Schema Registry) → select every payload column plus
`lower(country)` and one arithmetic column → blackhole sink. Selectivity 1.0,
so this measures source decode + per-row compute only. rec/s and MB/s show
consumer (input) throughput.

| Engine     | Run                             | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|---------------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.4.0), parallelism 4 | 3   | 13 GB  | 120k  | 230  | 1.390    | 236 MB   |
| Streamling | baseline (0.4.0), parallelism 4 | 2   | 1 GB   | 120k  | 230  | 1.310    | 233 MB   |
| Streamling | baseline (0.4.0), parallelism 4 | 1   | 1 GB   | 86k   | 164  | 0.964    | 745 MB   |
| Streamling | baseline (0.4.0), parallelism 1 | 1   | 1 GB   | 72k   | 137  | 0.734    | 217 MB   |
| Streamling | baseline (0.4.0), parallelism 1 | 0.5 | 256 MB | 37k   | 70   | 0.410    | 191 MB   |
| Bento      | baseline                        | 3   | 13 GB  | 42k   | 82   | 3.09     | 99 MB    |
| Bento      | baseline                        | 2   | 1 GB   | 35k   | 68   | 1.98     | 100 MB   |
| Bento      | baseline                        | 1   | 1 GB   | 16k   | 33   | 0.998    | 84 MB    |
| Bento      | baseline                        | 0.5 | 256 MB | 8k    | 16   | 0.499    | 96 MB    |
| Flink      | baseline, parallelism 4         | 3   | 13 GB  | 99k   | 192  | 1.320    | 5.84 GB  |
| Flink      | baseline, parallelism 4         | 1   | 4 GB   | 72k   | 138  | 0.977    | 1.47 GB  |
| Flink      | baseline, parallelism 1         | 1   | 4 GB   | 75k   | 151  | 0.820    | 1.20 GB  |
| Flink      | baseline, parallelism 1         | 1   | 1 GB   | 76k   | 147  | 0.878    | 0.42 GB  |

## Kafka + SQL Filter

Same source and sink as projection, but a thin projection behind
`id % 10 = 0` (~10% of uniform random ids pass) — predicate evaluation at a
10:1 source:sink work ratio. rec/s and MB/s show the average consumer (input) throughput.

| Engine     | Run                             | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|---------------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.4.0), parallelism 4 | 3   | 13 GB  | 122k  | 232  | 1.420    | 246 MB   |
| Streamling | baseline (0.4.0), parallelism 4 | 2   | 1 GB   | 122k  | 231  | 1.253    | 222 MB   |
| Streamling | baseline (0.4.0), parallelism 4 | 1   | 1 GB   | 87k   | 166  | 0.978    | 568 MB   |
| Streamling | baseline (0.4.0), parallelism 1 | 1   | 1 GB   | 65k   | 123  | 0.616    | 169 MB   |
| Streamling | baseline (0.4.0), parallelism 1 | 0.5 | 256 MB | 39k   | 74   | 0.415    | 182 MB   |
| Bento      | baseline                        | 3   | 13 GB  | 41k   | 88   | 2.77     | 79 MB    |
| Bento      | baseline                        | 2   | 1 GB   | 38k   | 73   | 1.97     | 90 MB    |
| Bento      | baseline                        | 1   | 1 GB   | 18k   | 35   | 0.997    | 104 MB   |
| Bento      | baseline                        | 0.5 | 256 MB | 9k    | 17   | 0.497    | 72 MB    |
| Flink      | baseline, parallelism 4         | 3   | 13 GB  | 99k   | 190  | 1.13     | 5.77 GB  |
| Flink      | baseline, parallelism 4         | 1   | 4 GB   | 77k   | 147  | 0.997    | 1.28 GB  |
| Flink      | baseline, parallelism 1         | 1   | 4 GB   | 67k   | 130  | 0.650    | 1.15 GB  |
| Flink      | baseline, parallelism 1         | 1   | 1 GB   | 66k   | 128  | 0.773    | 461 MB   |

## ClickHouse

FTW field-boundary GeoParquet (fiboa) from a public S3 bucket
(~218 GiB / 3.2B rows across 1000 files) → rename the fiboa fields, flatten
the nested `bbox` group, hex-encode the WKB geometry, derive the
`row_id = id + '_' + md5(geometry)` dedup key → ClickHouse Cloud
`ReplacingMergeTree`. rec/s and MB/s show the average writer (output) throughput.

| Engine     | Run                             | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|---------------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.4.0), parallelism 4 | 3   | 13 GB  | 295k  | 36   | 2.33     | 5.17 GB  |
| Streamling | baseline (0.4.0), parallelism 4 | 2   | 13 GB  | 217k  | 27   | 1.62     | 3.94 GB  |
| Streamling | baseline (0.4.0), parallelism 4 | 1   | 13 GB  | 70k   | 11   | 0.578    | 3.15 GB  |
| Streamling | baseline (0.4.0), parallelism 1 | 1   | 13 GB  | 70k   | 10   | 0.556    | 2.09 GB  |
| Bento ⚠️   | baseline                        | 3   | 110 GB | 122k  | 150  | 1.80     | 70 GB    |
| Flink      | baseline, parallelism 4         | 3   | 13 GB  | 265k  | 220  | 2.66     | 12.7 GB  |
| Flink      | baseline, parallelism 4         | 2   | 13 GB  | 200k  | 160  | 1.96     | 12.7 GB  |
| Flink      | baseline, parallelism 4         | 1   | 13 GB  | 130k  | 98   | 0.956    | 12.2 GB  |
| Flink      | baseline, parallelism 1         | 1   | 13 GB  | 85k   | 63   | 0.371    | 11.8 GB  |

> ⚠️ **Bento memory**: bento is the outlier by design of its parquet path —
> `parquet_decode` materializes each whole S3 object as ONE in-memory batch
> at ~4.0–4.6 KB live per row, and per-file row counts reach 7.7M, so the
> densest file alone needs 30+ GB live. That is why its run needs a 110 GB
> limit on a dedicated large node (70 GB observed peak) while the other
> engines stream the same data in 13 GB; anything smaller is OOMkilled
> mid-insert. Details and mitigations in [bento/README.md](bento/README.md#memory).

## Kafka + Dynamic Table

`test.user` → Postgres-backed membership lookup on `CAST(id % K AS VARCHAR)`
against `streamling.bench_watchlist` (RDS PostgreSQL 17, `db.r7g.2xlarge`,
~0.26–0.6 ms query RTT from EKS) → the `filter` projection (~10% pass) →
blackhole. Streamling uses a cached dynamic table (eager full-table load),
Flink SQL a JDBC lookup join with `PARTIAL` cache, Bento `branch` + `cached` +
`sql_select` (both lazy per-key caches). Not equivalent semantics: Streamling's
cache is boolean-membership-only and append-only, while Flink and Bento are
general SQL enrichment with TTL caches.

Each tier is defined by two independent sizes:

- **`K` — stream keyspace.** Every record's lookup key is `id % K`, and `id` is
  uniform random, so the stream produces `K` distinct keys, each equally often.
  `K` is what the lazy caches (Flink, Bento) must eventually hold: one entry
  per key seen, hit or miss, each warmed by one Postgres query.
- **`M` — Postgres table size.** The number of rows in `bench_watchlist`. The
  first `0.1 × K` rows are the keys `0 … 0.1K − 1`, so exactly 10% of records
  match. Rows beyond that are "cold" keys (`K` and up) that the stream never
  produces. `M` is what Streamling must hold: it loads the whole table up
  front, cold rows included.

Tiers `s`–`xl` couple the two (`M = 0.1 × K`: the table holds only the matching
keys, so it is 10× smaller than the keyspace, which favors the eager full
load). The `cold-*` tiers decouple them: `K` stays at 100k while `M` grows to
1M and 10M (990k and 9.99M cold rows), which favors the lazy per-key caches.

How to read the columns:

- **Warmup Time**: Streamling — the loader's own `elapsed_ms` from its
  "Populated PostgreSQL dynamic table cache" log line; Flink/Bento — first
  lookup until the start of the first 10 s streak below 1% of peak lookup QPS.
- **Warmup PG Scans**: Streamling — sequential scans (cursor pages of 1,000
  rows); Flink/Bento — cumulative index lookups at warmup end.
- **Steady rec/s / CPU / Mem**: averaged over the 5-minute window after warmup
  (Streamling: source rows from PromQL; Flink: source operator `numRecordsOut`
  via REST; Bento: `/metrics`); CPU and working-set memory from kubelet stats of
  the engine pod. Runs stopped early (`warmup_cap`, `oom`) report the last 60 s.
- **Steady MB/s**: MSK `BytesOutPerSec` for `test.user`, as in the other
  tables. It reads ~1.6–2× higher than rec/s × the topic's on-disk record size
  (1,115 B).

| Engine | Tier (`K` / `M`) | CPU / Mem Limit | Warmup Time | Warmup PG Scans | Peak PG QPS / Conns | Steady rec/s | Steady MB/s | CPU Used | Mem Used | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Streamling | `s` (10,000 / 1,000) | 3 / 13Gi | 4 ms | 1 seq (1 pages) | 2 / 3 | 123k | 268 | 0.76 | 232 MiB | parallelism 4; selectivity 0.100; steady PG 1.0 qps; load 4 ms |
| Flink | `s` (10,000 / 1,000) | 3 / 13Gi | 13.0 s | 10017 idx | 7274 / 4 | 123k | 223 | 1.15 | 8072 MiB | parallelism 4; selectivity 0.100; steady PG 0.0 qps |
| Bento | `s` (10,000 / 1,000) | 3 / 13Gi | 11.0 s | 10021 idx | 5185 / 16 | 45k | 80 | 2.85 | 95 MiB | 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; steady PG 0.0 qps |
| Streamling | `m` (100,000 / 10,000) | 3 / 13Gi | 12 ms | 1 seq (10 pages) | 2 / 2 | 123k | 217 | 0.82 | 255 MiB | parallelism 4; selectivity 0.100; steady PG 0.9 qps; load 12 ms |
| Streamling | `m` (100,000 / 10,000) | 1 / 1Gi | 611 ms | 1 seq (10 pages) | 2 / 2 | 88k | 141 | 0.46 | 220 MiB | parallelism 1; selectivity 0.100; steady PG 0.8 qps; load 611 ms |
| Flink | `m` (100,000 / 10,000) | 3 / 13Gi | 12.0 s | 100003 idx | 24124 / 4 | 124k | 212 | 1.29 | 8111 MiB | parallelism 4; selectivity 0.100; steady PG 0.0 qps |
| Flink | `m` (100,000 / 10,000) | 1 / 1Gi | 35.0 s | 99955 idx | 6835 / 1 | 91k | 155 | 0.83 | 618 MiB | parallelism 1; selectivity 0.100; steady PG 0.0 qps |
| Bento | `m` (100,000 / 10,000) | 3 / 13Gi | 21.0 s | 99959 idx | 15930 / 16 | 43k | 74 | 2.91 | 140 MiB | 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; steady PG 0.0 qps |
| Bento | `m` (100,000 / 10,000) | 1 / 1Gi | 25.0 s | 99214 idx | 15214 / 16 | 22k | 39 | 1.02 | 160 MiB | 16 threads / 16 PG conns, GOMAXPROCS 1; selectivity 0.100; steady PG 0.4 qps |
| Streamling | `l` (1,000,000 / 100,000) | 3 / 13Gi | 79 ms | 1 seq (100 pages) | 2 / 4 | 123k | 219 | 0.82 | 233 MiB | parallelism 4; selectivity 0.100; steady PG 0.9 qps; load 79 ms |
| Streamling | `l` (1,000,000 / 100,000) | 1 / 1Gi | 3.2 s | 1 seq (100 pages) | 3 / 2 | 85k | 139 | 0.43 | 217 MiB | parallelism 1; selectivity 0.100; steady PG 0.8 qps; load 3162 ms |
| Flink | `l` (1,000,000 / 100,000) | 3 / 13Gi | 108.0 s | 998450 idx | 24552 / 4 | 124k | 225 | 1.50 | 8516 MiB | parallelism 4; selectivity 0.100; steady PG 0.9 qps |
| Flink | `l` (1,000,000 / 100,000) | 1 / 1Gi | — | — | 6923 / 1 | 4k | — | 0.52 | 634 MiB | **oom** (JVM heap OOM at 07:45:10Z, job failed over in place and re-warmed (1.46M lookups); runner saw warmup_cap); rates over last 60s; parallelism 1; selectivity 0.100; last-60s PG 1497.1 qps |
| Flink | `l` (1,000,000 / 100,000) | 1 / 4Gi | 343.0 s | 999220 idx | 6851 / 1 | 92k | 169 | 0.84 | 1896 MiB | parallelism 1; selectivity 0.100; steady PG 0.8 qps |
| Bento | `l` (1,000,000 / 100,000) | 3 / 13Gi | 161.0 s | 994956 idx | 26273 / 16 | 39k | 73 | 2.96 | 707 MiB | 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; steady PG 9.5 qps |
| Bento | `l` (1,000,000 / 100,000) | 1 / 1Gi | 305.0 s | 993885 idx | 15347 / 16 | 19k | 35 | 1.03 | 794 MiB | 16 threads / 16 PG conns, GOMAXPROCS 1; selectivity 0.100; steady PG 16.7 qps |
| Streamling | `xl` (10,000,000 / 1,000,000) | 3 / 13Gi | 5.4 s | 1 seq (1000 pages) | 4 / 3 | 123k | 205 | 0.78 | 336 MiB | parallelism 4; selectivity 0.100; steady PG 1.0 qps; load 5387 ms |
| Flink | `xl` (10,000,000 / 1,000,000) | 3 / 13Gi | — | — | 25477 / 4 | 124k | — | 1.90 | 11895 MiB | **warmup_cap** (warmup not complete after 900s); rates over last 60s; parallelism 4; selectivity 0.100; last-60s PG 2518.6 qps |
| Bento | `xl` (10,000,000 / 1,000,000) | 3 / 13Gi | — | — | 33103 / 16 | 28k | — | 2.87 | 5423 MiB | **warmup_cap** (warmup not complete after 900s); rates over last 60s; 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; last-60s PG 3549.1 qps |
| Streamling | `cold-1m` (100,000 / 1,000,000) | 3 / 13Gi | 11.2 s | 1 seq (1000 pages) | 3 / 4 | 124k | 205 | 0.86 | 310 MiB | parallelism 4; selectivity 0.100; steady PG 0.9 qps; load 11184 ms |
| Streamling | `cold-1m` (100,000 / 1,000,000) | 1 / 1Gi | 32.6 s | 1 seq (1000 pages) | 2 / 2 | 85k | 140 | 0.45 | 255 MiB | parallelism 1; selectivity 0.100; steady PG 0.9 qps; load 32640 ms |
| Flink | `cold-1m` (100,000 / 1,000,000) | 3 / 13Gi | 13.0 s | 99983 idx | 12672 / 4 | 123k | 223 | 1.31 | 8114 MiB | parallelism 4; selectivity 0.100; steady PG 0.0 qps |
| Flink | `cold-1m` (100,000 / 1,000,000) | 1 / 1Gi | 37.0 s | 99982 idx | 3471 / 1 | 91k | 154 | 0.85 | 620 MiB | parallelism 1; selectivity 0.100; steady PG 0.0 qps |
| Bento | `cold-1m` (100,000 / 1,000,000) | 3 / 13Gi | 21.0 s | 99840 idx | 16145 / 16 | 43k | 77 | 2.88 | 141 MiB | 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; steady PG 0.0 qps |
| Bento | `cold-1m` (100,000 / 1,000,000) | 1 / 1Gi | 32.0 s | 99743 idx | 10932 / 16 | 22k | 39 | 1.03 | 162 MiB | 16 threads / 16 PG conns, GOMAXPROCS 1; selectivity 0.100; steady PG 0.0 qps |
| Streamling | `cold-10m` (100,000 / 10,000,000) | 3 / 13Gi | 254.8 s | 1 seq (10000 pages) | 2 / 2 | 124k | 212 | 0.85 | 611 MiB | parallelism 4; selectivity 0.100; steady PG 0.9 qps; load 254794 ms |
| Streamling | `cold-10m` (100,000 / 10,000,000) | 1 / 1Gi | 291.6 s | 1 seq (10000 pages) | 2 / 2 | 89k | 145 | 0.46 | 543 MiB | parallelism 1; selectivity 0.100; steady PG 0.8 qps; load 291624 ms |
| Flink | `cold-10m` (100,000 / 10,000,000) | 3 / 13Gi | 13.0 s | 99996 idx | 12294 / 4 | 124k | 214 | 1.28 | 8112 MiB | parallelism 4; selectivity 0.100; steady PG 0.0 qps |
| Flink | `cold-10m` (100,000 / 10,000,000) | 1 / 1Gi | 37.0 s | 99977 idx | 6209 / 1 | 92k | 160 | 0.86 | 618 MiB | parallelism 1; selectivity 0.100; steady PG 0.0 qps |
| Bento | `cold-10m` (100,000 / 10,000,000) | 3 / 13Gi | 21.0 s | 99831 idx | 15717 / 16 | 43k | 74 | 2.90 | 138 MiB | 16 threads / 16 PG conns, GOMAXPROCS 3; selectivity 0.100; steady PG 0.0 qps |
| Bento | `cold-10m` (100,000 / 10,000,000) | 1 / 1Gi | 27.0 s | 99417 idx | 10978 / 16 | 22k | 39 | 0.96 | 162 MiB | 16 threads / 16 PG conns, GOMAXPROCS 1; selectivity 0.100; steady PG 0.1 qps |

Findings worth carrying alongside the numbers:

- **Lazy caches hit the 15-minute cap at `xl` (`K = 10M`)**: Bento had ~8.7M
  and Flink ~9.7M keys cached at the cap. Flink was at 11.9 GiB of its 13 GiB
  limit.
- **Flink at 1 CPU / 1 GiB cannot hold 1M entries** (`l`): JVM heap OOM, job
  restarted in place and re-warmed from scratch; 4 GiB worked (1.9 GiB used).
  Streamling held 10M rows in 1 GiB (543 MiB used).
