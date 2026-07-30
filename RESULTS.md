# Results

CPU / mem are the pod's requested limits for the run; usage is what the pod
actually consumed (Container Insights). See the [root README](README.md) for
the full scenario definitions and measurement protocol.

## Kafka + SQL Projection

Kafka (Avro via Schema Registry) → select every payload column plus
`lower(country)` and one arithmetic column → blackhole sink. Selectivity 1.0,
so this measures source decode + per-row compute only. rec/s and MB/s show
consumer (input) throughput.

| Engine     | Run                     | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|-------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.3.0)        | 3   | 13 GB  | 84k   | 160  | 0.706    | 163 MB   |
| Streamling | baseline (0.3.0)        | 2   | 1 GB   | 83k   | 160  | 0.807    | 146 MB   |
| Streamling | baseline (0.3.0)        | 1   | 1 GB   | 67k   | 130  | 0.670    | 144 MB   |
| Streamling | baseline (0.3.0)        | 0.5 | 256 MB | 41k   | 78   | 0.440    | 177 MB   |
| Bento      | baseline                | 3   | 13 GB  | 42k   | 82   | 3.09     | 99 MB    |
| Bento      | baseline                | 2   | 1 GB   | 33k   | 67   | 1.98     | 100 MB   |
| Bento      | baseline                | 1   | 1 GB   | 16k   | 33   | 0.998    | 84 MB    |
| Bento      | baseline                | 0.5 | 256 MB | 8k    | 16   | 0.499    | 96 MB    |
| Flink      | baseline, parallelism 4 | 3   | 13 GB  | 80k   | 153  | 0.957    | 5.89 GB  |
| Flink      | baseline, parallelism 4 | 1   | 4 GB   | 76k   | 145  | 0.980    | 1.87 GB  |
| Flink      | baseline, parallelism 1 | 1   | 4 GB   | 66k   | 128  | 0.677    | 1.46 GB  |
| Flink      | baseline, parallelism 1 | 1   | 1 GB   | 66k   | 126  | 0.778    | 0.43 GB  |

## Kafka + SQL Filter

Same source and sink as projection, but a thin projection behind
`id % 10 = 0` (~10% of uniform random ids pass) — predicate evaluation at a
10:1 source:sink work ratio. rec/s and MB/s show the average consumer (input) throughput.

| Engine     | Run                     | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|-------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.3.0)        | 3   | 13 GB  | 82k   | 155  | 0.797    | 145 MB   |
| Streamling | baseline (0.3.0)        | 2   | 1 GB   | 82k   | 153  | 0.753    | 134 MB   |
| Streamling | baseline (0.3.0)        | 1   | 1 GB   | 65k   | 120  | 0.571    | 146 MB   |
| Streamling | baseline (0.3.0)        | 0.5 | 256 MB | 41k   | 78   | 0.433    | 160 MB   |
| Bento      | baseline                | 3   | 13 GB  | 41k   | 88   | 2.77     | 79 MB    |
| Bento      | baseline                | 2   | 1 GB   | 38k   | 73   | 1.97     | 90 MB    |
| Bento      | baseline                | 1   | 1 GB   | 18k   | 35   | 0.997    | 104 MB   |
| Bento      | baseline                | 0.5 | 256 MB | 9k    | 17   | 0.497    | 72 MB    |
| Flink      | baseline, parallelism 4 | 3   | 13 GB  | 99k   | 190  | 1.13     | 5.77 GB  |
| Flink      | baseline, parallelism 4 | 1   | 4 GB   | 77k   | 147  | 0.997    | 1.28 GB  |
| Flink      | baseline, parallelism 1 | 1   | 4 GB   | 67k   | 130  | 0.650    | 1.15 GB  |
| Flink      | baseline, parallelism 1 | 1   | 1 GB   | 66k   | 128  | 0.773    | 461 MB   |

## ClickHouse

FTW field-boundary GeoParquet (fiboa) from a public S3 bucket
(~218 GiB / 3.2B rows across 1000 files) → rename the fiboa fields, flatten
the nested `bbox` group, hex-encode the WKB geometry, derive the
`row_id = id + '_' + md5(geometry)` dedup key → ClickHouse Cloud
`ReplacingMergeTree`. rec/s and MB/s show the average writer (output) throughput.

| Engine     | Run                     | CPU | Mem    | rec/s | MB/s | CPU used | Mem used |
|------------|-------------------------|-----|--------|-------|------|----------|----------|
| Streamling | baseline (0.4.0rc)      | 3   | 13 GB  | 100k  | 13   | 0.96     | 5.40 GB  |
| Streamling | parallel execution      | 3   | 13 GB  | 220k  | 22   | 1.56     | 3.27 GB  |
| Streamling | parallel execution      | 2   | 13 GB  | 120k  | 15   | 0.951    | 2.15 GB  |
| Streamling | parallel execution      | 1   | 13 GB  | 32k   | 4.6  | 0.364    | 1.69 GB  |
| Streamling | parallel execution      | 3   | 4 GB   | 111k  | 13   | 1.01     | 1.42 GB  |
| Streamling | parallel execution      | 2   | 4 GB   | 81k   | 11   | 0.646    | 0.857 GB |
| Streamling | parallel execution      | 1   | 4 GB   | 36k   | 5    | 0.305    | 0.603 GB |
| Bento ⚠️   | baseline                | 3   | 110 GB | 122k  | 150  | 1.80     | 70 GB    |
| Flink      | baseline, parallelism 4 | 3   | 13 GB  | 265k  | 220  | 2.66     | 12.7 GB  |
| Flink      | baseline, parallelism 4 | 2   | 13 GB  | 200k  | 160  | 1.96     | 12.7 GB  |
| Flink      | baseline, parallelism 4 | 1   | 13 GB  | 130k  | 98   | 0.956    | 12.2 GB  |
| Flink      | baseline, parallelism 1 | 1   | 13 GB  | 85k   | 63   | 0.371    | 11.8 GB  |
| Flink      | baseline, parallelism 3 | 3   | 4 GB   | 199k  | 155  | 2.04     | 3.68 GB  |
| Flink      | baseline, parallelism 2 | 2   | 4 GB   | 153k  | 128  | 1.45     | 3.66 GB  |
| Flink      | baseline, parallelism 1 | 1   | 4 GB   | 73k   | 53   | 0.423    | 3.56 GB  |

> ⚠️ **Bento memory**: bento is the outlier by design of its parquet path —
> `parquet_decode` materializes each whole S3 object as ONE in-memory batch
> at ~4.0–4.6 KB live per row, and per-file row counts reach 7.7M, so the
> densest file alone needs 30+ GB live. That is why its run needs a 110 GB
> limit on a dedicated large node (70 GB observed peak) while the other
> engines stream the same data in 13 GB; anything smaller is OOMkilled
> mid-insert. Details and mitigations in [bento/README.md](bento/README.md#memory).
