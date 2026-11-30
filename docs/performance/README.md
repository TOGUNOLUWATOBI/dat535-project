# Performance comparisons

| Study | Changes | Measured runtime result |
| --- | --- | --- |
| [Gold, 28 November](2026-11-28/README.md) | Single event scan and combined percentile arrays | -30.8% median one-day; -27.9% five-date |
| [Silver, 28 November](2026-11-28-silver/README.md) | Broadcast small date/publication/provenance lookups | -8.4% median one-day; -23.1% five-date |

Each one-day estimate uses three pairs; each five-date scale check uses one.
All measured output tables match their baselines. Memory increased in several
comparisons, and no full 53-date or multi-node speedup is established.

The reports preserve the source revisions and defect status at measurement
time. Current unresolved cases are listed in [tests](../../tests/README.md).
Use the [measurement tools](../../scripts/performance/README.md) to reproduce
experiments with fixed inputs and isolated output roots.
