# Manual full Gold build

`run_gold_2026.sh` collects downloaded dates from the Bronze NeTEx manifest and
builds Gold over the authoritative Silver runs for that coverage.

From the repository root:

```bash
bash src/pipeline/Gold/scripts/run_gold_2026.sh new-unique-gold-id
```

Gold refuses an existing run ID. `DAT535_DATA_ROOT`, `BRONZE_MANIFEST`,
`REPO_ROOT` and `JAVA_HOME` control source/runtime paths. Read the resulting
`gold_manifest.json` and `quality/quality_report.json` before using the output.

This helper is a full build. Production's routine incremental path is in
[the workflow orchestrator](../../../../.github/scripts/README.md); manual
Actions rebuilds use `start_layer: gold` and `gold_mode: rebuild` on `main`.
See [incremental publication](../../../../docs/incremental-gold.md) for compatible
parents, lineage and affected-period calculations.
