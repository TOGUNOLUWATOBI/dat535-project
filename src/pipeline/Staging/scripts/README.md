# Manual quarterly staging

`stage_netex_2026_quarters.sh` reads downloaded dates from the Bronze NeTEx
manifest and builds the selected 2026 quarters on Spark standalone.

From the repository root on the VM:

```bash
bash src/pipeline/Staging/scripts/stage_netex_2026_quarters.sh q1
```

Omit the quarter argument for all four quarters. `REPO_ROOT`, `DAT535_DATA_ROOT`,
`BRONZE_MANIFEST` and `STAGING_RUNS_DIR` can override paths; inspect the script
for executor/cache settings.

This wrapper **deletes existing outputs for the selected quarter run names**.
Routine workflow execution uses fresh run roots via
[the orchestrator](../../../../.github/scripts/README.md) instead. Check the
[staging contract](../README.md) before replacing inputs used by Silver history.
