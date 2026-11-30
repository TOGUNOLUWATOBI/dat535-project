# Manual Silver builds

`run_silver_2026.sh` packages the Silver modules and submits them to Spark
standalone using the VM paths/configuration in the script.

From the repository root:

```bash
bash src/pipeline/Silver/scripts/run_silver_2026.sh new-unique-run-id 2026-11-19
```

Dates are an optional comma-separated list; omitting them selects staged dates.
The wrapper **deletes existing output for the supplied run ID**, so use a fresh
ID to preserve prior evidence. It prints the final quality report. Override
`REPO_ROOT`, `DAT535_DATA_ROOT`, `SILVER_RUNS_DIR` and documented Spark variables
as needed.

The daily [orchestrator](../../../../.github/scripts/README.md) uses fresh output
directories and bounded date batches without this deletion step. See the
[Silver contract](../README.md) for grain and publication checks.
