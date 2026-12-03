# Silver broadcast-join comparison — 28 November 2026

Broadcasting requested-date and file-provenance lookups reduced median
single-day runtime by 8.4% across three pairs, and five-date runtime by 23.1%
in one pair. All ten Silver tables match exactly. Peak sampled memory rose
about 7%; the improvement is runtime and shuffle, rather than memory usage.

## Technique selection

The [requested Databricks article](https://community.databricks.com/t5/community-articles/9-powerful-spark-optimization-techniques-in-databricks-with-real/td-p/132925)
was reviewed before implementation. Its small-table broadcast guidance applies
to Silver's publication selection. The [Apache Spark join documentation](https://spark.apache.org/docs/4.2.0/sql-performance-tuning.html#optimizing-the-join-strategy)
explains that explicit broadcast hints can still select broadcast joins when
automatic broadcasting is disabled.

This project uses Apache Spark on one VM, rather than Databricks. Photon,
autoscaling clusters and Delta-specific maintenance are outside this change.
Silver already uses Parquet, AQE, a cached publication lookup, and Parquet
materialization between builders to cut repeated lineage. Those existing
features are retained in both variants and are not credited as new improvements.
No repartitioning, salting or additional fact-table caching was introduced.

## Changes

- Broadcast the publication lookup when loading each staged NeTEx table.
- Broadcast requested operating dates when evaluating calendars and journeys.
- Broadcast the file/date/hash lookup when attaching SIRI provenance.
- Broadcast selected-date metadata across reconciliation branches.

These relations contain selection metadata, not stop calls or journey
definitions. The one-date selection contains one record, whose audit JSON is
848 bytes; that is a payload description, not the in-memory hash-table size.
The lookup scales with the number of requested dates, rather than the number
of stop calls. Broadcasting larger fact relations would require a separate
size/memory study.

## Single-day results

Three counterbalanced pairs on `2026-11-19`, in order B1, C1, C2, B2,
B3, C3. All ten tables match exactly in every pair. Each version produces
156,476 planned calls, 152,714 canonical ET calls and 156,476 reconciled rows.

| Repetition | Baseline seconds | Candidate seconds |
| --- | ---: | ---: |
| 01 | 96.046 | 87.907 |
| 02 | 95.972 | 87.957 |
| 03 | 91.885 | 91.018 |

| Metric, median of three runs | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| Wall time, seconds | 95.972 | 87.957 | -8.4% |
| Sampled peak process-group RSS, MiB | 2,555.33 | 2,731.25 | +6.9% |
| Spark jobs | 205 | 182 | -11.2% |
| Spark tasks | 542 | 464 | -14.4% |
| Shuffle write, MiB | 828.71 | 608.97 | -26.5% |
| Spark input, MiB | 8.77 | 9.16 | +4.4% |
| Executor run time, seconds | 65.200 | 58.287 | -10.6% |
| Disk spill, bytes | 0 | 0 | unchanged |

The demonstrated benefit is reduced shuffle and elapsed time. Memory and
input bytes are slightly higher. The third pair has a much smaller runtime
gain than the first two; three repetitions do not establish a precise
whole-history speedup. OS caches were not cleared. RSS sums a process group,
may count shared pages more than once, and uses one-second sampling.

Small lookup payloads still have hash-table overhead: 27 observed
`BroadcastExchange` data-size metrics in candidate 1 each report 67,109,872
bytes (about 64 MiB); see the [metric extract](broadcast-size-metrics.json).
These are Spark relation-size metrics, not a sum of
simultaneously resident memory. The audit JSON size above should not be used
as an estimate of broadcast memory consumption.

The [plan evidence](join-plans.txt) shows the staged lookup changing from
sort-merge to broadcast hash join, and the SIRI provenance join changing the
same way. Reconciliation's initial plan has 45 sort-merge nodes before and
35 afterward, with ten broadcast hash nodes. These are initial AQE plan-node
counts, not claims about execution counts; the task metrics above come from
the completed Spark event logs.

See [all raw measurements and comparisons](single-day-results.json).

## Five-date scale check

One baseline/candidate pair on `2026-01-01`, `2026-03-01`, `2026-06-01`,
`2026-09-01` and `2026-11-19`, with the same Spark controls. Both publication
gates passed, and all ten tables, schemas and quality results matched exactly.

| Metric | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| Wall time, seconds | 270.646 | 208.218 | -23.1% |
| Sampled peak process-group RSS, MiB | 3,026.87 | 3,233.74 | +6.8% |
| Spark jobs | 217 | 193 | -11.1% |
| Spark tasks | 988 | 949 | -3.9% |
| Shuffle write, MiB | 3,556.49 | 2,178.55 | -38.7% |
| Disk spill, MiB | 803.40 | 0 | -100.0% |

Both runs produce 81,262 journey definitions, 572,428 planned calls, 534,465
canonical ET calls and 705,688 reconciled rows. This is a one-pair scale check,
not a repeated estimate. It reduces shuffle and spill while using slightly more
sampled memory.

See [raw five-date measurements and comparison](multi-date-results.json).

## Method

- Baseline: frozen `3bd4f77` source archive; candidate: the same Silver code
  with the four modules above changed. The measured candidate's Python modules
  match the local source byte-for-byte.
- Existing NeTEx Staging and SIRI ET Bronze inputs on `group4-spark-vm`.
  Published data and the VM's original checkout are not replaced.
- Python 3.11.15, Spark 4.2.0, Java 17, `local[1]`, 2 GB driver heap,
  four shuffle partitions, 16 MiB scan partitions, cached batch size one,
  AQE enabled, adaptive shuffle coalescing disabled.
- Automatic broadcasting is disabled in both variants, matching the batch and
  workflow settings. Only the explicit candidate hints select broadcast joins.
- Wall time includes JVM startup, ten table builds, quality checks and atomic
  publication. Output comparison happens afterward, outside the timed build.
- Single-day cohort: `2026-11-19`; execution order B1 C1 C2 B2 B3 C3.
  All timed Spark runs are sequential. OS caches are not cleared.
- Plan/timing instrumentation is identical in both variants. Complete plans,
  Spark event logs, console output, GNU time output and one-second process-group
  RSS samples remain on the VM.

## Output equivalence

The Silver comparator excludes no table columns. It compares all ten tables as
SHA-256 row multisets, preserving duplicate multiplicity, numeric values,
provenance and every nested array's order. Operating-date partition values are
included. File and manifest schemas, input selection, the daily quality table,
and quality reports must agree; both publication gates must pass. Only the
quality report's generation timestamp and summary-row ordering are normalized.

These checks establish preservation of baseline behavior for the measured
inputs, not a general proof of metric correctness. The five separately tracked
Gold correctness defects remain documented expected failures.

## Validation and scope

The full suite passed locally and for commit `159782b` in the
[GitHub-hosted Spark job](https://github.com/TOGUNOLUWATOBI/dat535-project/actions/runs/46166849405):
68 tests, comprising 59 passes, four opt-in historical GUI skips and five
documented Gold expected failures. The new Spark fixture checks publication
selection, duplicate multiplicity and a broadcast physical plan with automatic
broadcasting disabled. Comparator fixtures check array order and partition dates.

The development and production workflow validation jobs also passed. Their
processing/deployment jobs do not run for this development-branch push.

This study measures Silver alone. It does not establish full 53-date, cluster,
cloud-download or end-to-end scheduled-pipeline performance. Summed RSS may
double-count shared pages and one-second sampling can miss brief peaks.

The workflow shares Silver's 2 GB heap, one local worker and disabled automatic
broadcasting, but leaves scan partition sizing and adaptive coalescing at their
defaults. The benchmark holds these at 16 MiB and disabled in both variants;
the reported wall times describe the recorded benchmark commands.

Reproduction tools: [scripts/performance](../../../scripts/performance/README.md).
VM evidence: `/srv/dat535/benchmarks/2026-11-28-silver/`.


