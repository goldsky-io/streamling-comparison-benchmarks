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
