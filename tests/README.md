# Tests

Run from the repository root:

```bash
python -B -m unittest discover -s tests -t . -v
```

The suite targets the current `src/pipeline/Bronze`, `Staging`, `Silver` and
`Gold` packages. Tests of the removed `pipeline.ingestion`, `processing`,
`storage`, checkpoint and monthly-rebuild APIs have been retired. Their history
is retained in Git.

Without processing dependencies, the suite runs the standard-library tests and
explicitly skips the Spark and BigQuery/Parquet classes. For full coverage use
Python 3.11, Java 17 and `pip install -r requirements.txt`. Spark tests share one
local session and use temporary manifests and Parquet, with no server data.
BigQuery is mocked; no test downloads data or needs cloud credentials.

Coverage includes Bronze date/publication selection and file integrity, the
executor ZIP reader, Silver input provenance and calendar/DST decisions, Gold
inventory, event projection, punctuality boundaries, endpoint joins and gates,
plus workflow orchestration and daily history publication.

`test_workflow_branches.py` exercises the actual workflow job guards for pushes,
manual dispatches and schedules: Prod accepts only `main`; Dev accepts `dev`
and `ft/further-refactoring-and-cleanup`, with scheduled checkout pinned to `dev`.
Development pushes validate without running the processing job.

Silver join coverage checks that publication selection uses a broadcast hash
join with automatic broadcasting disabled, while retaining duplicate source rows
and rejecting other dates, providers and staging runs. Performance-tool tests
also verify that the Silver comparator preserves nested array order and reads
operating dates from partition directories.

## Known Gold regressions

Four tests use `unittest.expectedFailure` to document previously reviewed defects:

| Behavior to fix | Test module |
| --- | --- |
| Count the same journey on separate operating dates separately in periods | `test_gold_metrics` |
| Align planned and reported journey keys when a dated ID is present | `test_gold_metrics` |
| Require a recorded time kind for a recorded observation | `test_gold_metrics` |
| Reconcile endpoint occurrences across passing-time and SHA-256 call IDs | `test_gold_journeys` |

These are correctness gaps, not passing assertions. Fixing a defect produces an
unexpected success until its expected-failure marker is removed. The performance
pass preserves existing outputs and does not change these metric semantics.

Authority filtering before projection is now fixed and tested with a one-date
selection from a multi-date Silver batch. Incremental integration tests compare
all nine tables against a full rebuild, retain an unaffected season, verify
byte-for-byte daily file reuse and check that a retry starts no Spark session.

## Server GUI integration

The four `test_app` checks assert facts about the historical dataset and are
opt-in. They are separate from the workflow's date-independent GUI smoke checks:

```bash
DAT535_RUN_GUI_INTEGRATION=1 \
DAT535_GOLD_RUN=/srv/dat535/data/gold/kol/runs/gold-kol-53d-2026-v2 \
DAT535_SILVER_RUNS=/srv/dat535/data/silver/kol/runs \
~/dat535-gui-env/bin/python -B -m unittest tests.test_app -v
```
