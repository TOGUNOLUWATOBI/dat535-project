# Pipeline performance measurements

## Silver

Freeze the baseline and candidate under `ROOT/code/baseline` and
`ROOT/code/candidate`, each containing `src/pipeline`. Use the Spark VM and new
benchmark directories outside the published data trees:

```bash
~/spark-env/bin/python scripts/performance/run_silver_study.py \
  /srv/dat535/benchmarks/2026-11-28-silver \
  --baseline-revision 3bd4f77 --candidate-revision 159782b \
  --dates 2026-11-19 --repetitions 3
```

This runs B1, C1, C2, B2, B3, C3 sequentially with identical Spark settings.
It stops on a failed build or comparison. Existing completed measurements can
be reused only if dates and Silver source fingerprints match. Keep the frozen
sources and inputs unchanged while resuming a study.

Individual measurements and comparisons can also be run directly:

```bash
~/spark-env/bin/python scripts/performance/measure_silver.py \
  --source ROOT/code/baseline --output ROOT/baseline-01 \
  --revision BASELINE_REVISION --dates 2026-11-19

~/dat535-gui-env/bin/python scripts/performance/compare_silver.py \
  ROOT/baseline-01/silver ROOT/candidate-01/silver \
  --output ROOT/comparison-01.json

~/spark-env/bin/python scripts/performance/summarize.py ROOT
```

The Silver runner records each table's pre-action physical plan, materialization
time, row count, full Spark task logs, process-group RSS samples, source hash,
command and input selection. Wall time includes startup, all ten tables and
publication gates; comparison runs afterward. Automatic broadcasting is disabled
in both variants, matching the historical batch wrapper; the candidate's explicit
date/provenance broadcast hints still apply. AQE remains enabled in both.

The Silver comparator excludes **no table columns** and preserves every nested
array's order. It reconstructs operating dates from Hive-style partition paths,
checks duplicate multiplicities and file/manifest schemas, and compares input
selection, daily quality summaries and quality reports. Only the quality-report
generation timestamp and summary-row ordering are normalized. Do not substitute
the Gold comparator: its array normalization is broader.

Use a new root for a different cohort. The additional runtime source hash omits
macOS `._` transfer metadata if present.

## Gold

Use a Linux VM with the project's processing and GUI environments. Measurements
write to a new directory and never replace an existing run. Inputs are existing
Silver tables; Bronze download time is outside this study.

Freeze two complete source copies before running: an unmodified baseline and a
candidate. Run them sequentially with the same dates and Spark settings:

```bash
~/spark-env/bin/python scripts/performance/measure_gold.py \
  --source-dir /srv/dat535/benchmarks/2026-11-28/code/baseline \
  --output-dir /srv/dat535/benchmarks/2026-11-28/baseline-01 \
  --revision 262a4e5 --run-id baseline-01 --dates 2026-11-19

~/spark-env/bin/python scripts/performance/measure_gold.py \
  --source-dir /srv/dat535/benchmarks/2026-11-28/code/candidate \
  --output-dir /srv/dat535/benchmarks/2026-11-28/candidate-01 \
  --revision CANDIDATE_REVISION --run-id candidate-01 --dates 2026-11-19

~/dat535-gui-env/bin/python scripts/performance/compare_gold.py \
  /srv/dat535/benchmarks/2026-11-28/baseline-01/gold-runs/baseline-01 \
  /srv/dat535/benchmarks/2026-11-28/candidate-01/gold-runs/candidate-01 \
  --output /srv/dat535/benchmarks/2026-11-28/comparison-01.json

~/spark-env/bin/python scripts/performance/summarize.py \
  /srv/dat535/benchmarks/2026-11-28
```

Use new output directories and run IDs for repetitions. Counterbalance execution
order rather than always running the candidate second. The summary only computes
paired medians after both measurements finish and their comparison passes.

Each measurement records the Gold source checksum, revision, input authorities,
command, versions, wall time, GNU time output, a sampled process-group RSS trace,
Spark event logs, gate status, table counts and console log. Spark event logs
contain the physical plans and job/task/I/O/spill metrics.

The comparator checks all table schemas and SHA-256 row multisets, including
duplicate multiplicity. It excludes only `gold_run_id` and normalizes ordering of
the Gold arrays/maps used for reasons and sampling metadata. All numeric values,
including approximate percentiles, must match exactly. A percentile mismatch
fails the check and needs investigation; it is never automatically accepted.

RSS is summed across processes in the benchmark process group. Shared pages may
be counted more than once, and one-second sampling may miss short peaks. It is
an approximate memory measure, not unique physical memory or JVM heap usage.
OS cache state is not cleared. Keep other VM workloads steady and report the
dataset, settings, run order, raw results and limitations with any speed claim.
