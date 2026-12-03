# Gold performance comparison — 28 November 2026

The first optimisation pass reduces repeated event scans and percentile aggregation work.
The three-pair single-day comparison passed exact numeric and schema checks on all nine tables.

## Method

- VM: `group4-spark-vm`, approximately 7.8 GiB RAM, no swap; existing Silver inputs only.
- Baseline: frozen archive of server revision `262a4e5`. The live checkout and its document edits were left untouched.
- Candidate: the same archive with only `src/pipeline/Gold/event_metrics.py` replaced. The source hashes are in the raw results.
- Both: Python 3.11.15, Spark 4.2.0, Java 17, `local[1]`, 2 GB driver heap, four shuffle partitions, 16 MiB file scan partitions, shuffle coalescing disabled, broadcast joins disabled, percentile accuracy 10000.
- Wall time includes JVM startup, all nine Gold tables, quality gates and Parquet publication. Comparison runs afterward and is not timed.
- Single-day cohort: `2026-11-19`, yielding 17,680 journey-performance rows and 19,012 daily stop-punctuality rows.
- Sequential run order: baseline 1, candidate 1, candidate 2, baseline 2, baseline 3, candidate 3. No simultaneous benchmark Spark processes.
- OS caches were not cleared. Results describe this VM and these inputs, with normal run-to-run variation; three repetitions are not a large statistical study.

## Single-day results

Medians across three successful runs per version:

| Metric | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| Wall time (seconds) | 179.63 | 124.27 | -30.8% |
| Sampled peak process-group RSS (MiB) | 3,091.12 | 3,210.12 | +3.8% |
| Spark jobs | 222.00 | 222.00 | +0.0% |
| Spark tasks | 602.00 | 529.00 | -12.1% |
| Spark input bytes (MiB) | 20.57 | 16.61 | -19.3% |
| Shuffle write (MiB) | 423.66 | 391.17 | -7.7% |
| Executor run time (seconds) | 148.50 | 93.52 | -37.0% |
| Task JVM GC time (seconds) | 2.23 | 1.63 | -26.9% |

Individual wall times:

| Repetition | Baseline seconds | Candidate seconds |
| --- | ---: | ---: |
| 01 | 179.629 | 125.261 |
| 02 | 179.732 | 124.265 |
| 03 | 173.594 | 121.238 |

The observed benefit is CPU/I/O and elapsed time. Peak sampled RSS is slightly higher; this is not a demonstrated memory reduction. RSS is summed across a process group and may count shared pages more than once. One-second sampling may miss short peaks.

## Changes

1. Build four event structs and expand them with `explode(array(...))`, replacing four branch scans combined with unions. Eligibility masks, blank normalization, lineage fields and timestamp identity calculations are retained.
2. Replace five scalar `percentile_approx` aggregations with arrays `[0.5, 0.9, 0.95]` and `[0.5, 0.95]`. Accuracy stays at 10000, and extraction preserves the output column order and types.

## Correctness checks

Every pair compares all nine Parquet tables as canonical SHA-256 row multisets. Only `gold_run_id` is excluded. Reason arrays, metric-population arrays and sampling maps have their ordering normalized; duplicate multiplicity is preserved. All other values, including every approximate percentile, must match exactly. Schemas, input-authority hashes, percentile policy and passed Gold gates must also agree. All three pairs passed.

This preserves baseline behavior; it does not establish that existing metric semantics are correct. Five known Gold defects remain explicit expected-failure tests: journey-key alignment, date-qualified journey counts, authority filtering before projection, recorded-time classification, and reconciled endpoint IDs.

## Five-date check

Dates: `2026-01-01`, `2026-03-01`, `2026-06-01`, `2026-09-01`, `2026-11-19`. One sequential baseline/candidate pair, with the same settings as above. All nine tables, their schemas, input authorities and exact numeric values matched. This is a scale check with one pair, not a repeated estimate.

| Metric | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| Wall time (seconds) | 515.15 | 371.42 | -27.9% |
| Sampled peak process-group RSS (MiB) | 3,415.17 | 3,421.84 | +0.2% |
| Spark tasks | 1,433.00 | 1,119.00 | -21.9% |
| Spark input bytes (MiB) | 134.86 | 115.43 | -14.4% |
| Disk spill (MiB) | 85.30 | 89.83 | +5.3% |

The larger cohort also runs faster. Sampled memory is effectively unchanged and disk spill increases slightly. The change is not a general reduction in every resource metric.

## Production heap check

A separate candidate run on `2026-11-19` used a **1 GB** driver heap, matching the workflow budget. It passed Gold gates and the same nine-table output comparison. Elapsed time was 125.242 seconds; sampled peak process-group RSS was 2055.81 MiB. This is a configuration check, not part of the 2 GB before/after speed calculation.

## Physical plan evidence

The recorded event materialization plan has four Parquet scan nodes and a union in the baseline, versus one Parquet scan node and a generate/explode node in the candidate. See [event-projection-plans.txt](event-projection-plans.txt).

## Validation and evidence

The optimised code (`8087479`) passed [the GitHub-hosted Spark suite](https://github.com/TOGUNOLUWATOBI/dat535-project/actions/runs/46164455402): **66 tests, four opt-in historical GUI skips and five documented expected failures**. This comprises 57 passing tests; the five expected failures remain unresolved correctness defects. The source checksum of the measured candidate matches the committed Gold source.

- [Raw five-date results](multi-date-results.json) and [1 GB heap validation](production-heap-check.json).
- [Raw single-day results](single-day-results.json) include commands, source fingerprints, input authorities, timings, row counts, Spark task metrics and all comparisons.
- [Measurement tools and reproduction commands](../../../scripts/performance/README.md).
- VM evidence directory: `/srv/dat535/benchmarks/2026-11-28/`. Console logs, memory traces, GNU time output, complete Spark event logs and frozen source trees remain there.

## Scope

This measures Gold, not cloud download, Staging, Silver, GUI rendering or a complete scheduled production execution. The full 53-date rebuild has not been benchmarked in this pass. The repeated evidence covers one weekday and the larger check covers five sampled dates; neither establishes whole-history runtime or end-to-end pipeline speed.

## Interpretation

Keep these two changes: they produced consistent single-day improvements and a matching five-date improvement while preserving the measured outputs. Spark job counts stay unchanged (222 for one day, 260 for five dates), so repeated table construction and gate actions remain candidates for a separate measured pass. Fix the documented metric-correctness defects separately so their intended output changes are reviewed as such.
