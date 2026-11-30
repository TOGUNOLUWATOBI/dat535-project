# Gold punctuality and publication

Gold converts reusable Silver calls into nine serving tables: journey
performance, daily/period line service, daily network/line/stop punctuality,
period network/line punctuality, and daily data quality.

| Module | Responsibility |
| --- | --- |
| `inputs.py` | Select one gate-passed Silver authority per date; filter before projection |
| `event_metrics.py` | Four event/baseline projections, counts, rates and percentiles |
| `journey_metrics.py` | Trip endpoints, service and period rollups |
| `incremental.py` | Select missing dates, affected periods and reusable snapshot files |
| `quality_and_publish.py` | Quality tables, conservation gates and snapshot metadata |
| `build_gold.py` | CLI and build orchestration |

Baselines are `et_aimed` and `netex_planned`. Departures are on time at 0-300
seconds late; arrivals at at most 300 seconds; severe delay exceeds 900 seconds.
Rates without eligible observations are null. Policy/schema versions and
approximate-percentile settings are recorded in the manifest.

Production incrementally computes missing dates and affected month/season
summaries while retaining a complete snapshot. Changed historical authority or
metric policy requires a full rebuild. See [incremental Gold](../../../docs/incremental-gold.md)
and the [manual full-build helper](scripts/README.md).

Four correctness cases remain open: planned/reported journey-key alignment,
date-qualified period journey counts, recorded-time classification and endpoint
IDs. Structural gates do not establish their business correctness. The
authority-filtering defect is fixed. See [tests](../../../tests/README.md) and
the [measured Gold study](../../../docs/performance/2026-11-28/README.md).
