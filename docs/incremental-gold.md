# Incremental Gold publication

Production pushes to main and scheduled runs default to `gold_mode: incremental`.
The GUI continues to read one complete immutable Gold snapshot containing every
published date. The input inventory still contains all authoritative Silver dates;
the date list is coverage metadata, not an instruction to rebuild every daily table.

## What runs

1. Select the last successful Gold snapshot via `gold/kol/runs/latest.json`.
   Without a pointer, use the broadest gate-passed legacy snapshot within the
   selected coverage. With no previous Gold, bootstrap a full snapshot once.
2. Compare its published dates and Silver authority fingerprints with the current
   inventory. Build daily journey, service, punctuality and quality tables only
   for dates missing from Gold.
3. Recompute the affected months and seasons from their underlying Silver event
   records. Existing daily line-service outputs supply the period service rollup.
   Preserve all other period rows. Small line dimensions may still be read across
   the inventory to preserve the existing line-label selection policy.
4. Reuse historical daily Parquet files through hard links (copy fallback across
   filesystems). Combined coverage and conservation gates still scan Gold outputs;
   this is not a promise of zero historical I/O. Historical Silver journey and
   quality builders are not rerun.
5. Write new metadata and publish by rename. After the pipeline and GUI smoke
   checks pass, history publication advances the checksum-protected latest pointer.

For example, adding 28 November recomputes daily Gold for that date, plus the
November and autumn summaries. January's daily rows and winter summaries remain.
P90/P95 and medians are recomputed from events, never averaged from daily values.

## Reruns and lineage

An unchanged date is not appended twice. With no missing Gold dates, reuse the
passed snapshot without starting Spark for Gold. Bronze/Staging/Silver behavior
is unchanged: the workflow may still execute its selected day upstream.

Every new snapshot has a manifest and quality report. `incremental` metadata
records its parent snapshot, newly calculated dates, source dates used for period
rollups and affected period keys. Retained rows keep their original `gold_run_id`
as calculation lineage; the manifest identifies the new cumulative snapshot.
The no-op manifest explicitly records reuse of the parent's checks and code
provenance. JSON metadata is copied before modification, never hard-linked.

The existing metric policy and approximate percentile accuracy remain unchanged.
Four pre-existing Gold correctness cases remain expected-failure tests; reuse does
not fix historical metric defects. The authority-before-projection reader defect
is fixed because narrow incremental reads must retain their date/provider filters.

## Explicit full rebuild

In GitHub Actions choose **Prod workflow**, branch `main`, `start_layer: gold`,
`gold_mode: rebuild`, and enable deployment if the rebuilt GUI should go live.
This recalculates Gold over all authoritative Silver dates without altering
historical Silver or Bronze. Pick a new output/run directory for CLI builds:

```bash
python .github/scripts/run_dev_pipeline.py \
  --environment prod --start-layer gold --gold-mode rebuild \
  --history-silver-runs /srv/dat535/data/silver/kol/runs \
  --run-root /srv/dat535/data/prod/runs/manual-gold-rebuild \
  --dates yesterday
```

The `dates` argument selects upstream work; the history view supplies cumulative
Gold coverage. A full rebuild is required when historical authority, schema,
metric-policy version or percentile settings change. Bump the policy version when
changing metric definitions. Existing snapshots are never overwritten.

Standalone Gold supports `--incremental-from PATH` or
`--incremental-from-latest GOLD_RUNS_DIRECTORY`. Omit both for a full rebuild.
For standalone incremental builds, provide the complete expected date coverage
using `--dates` or `--dates-file`; the workflow prepares that list automatically.
This change does not claim a measured production speedup; the new path is verified
against full rebuilds on local Spark fixtures before deployment.
