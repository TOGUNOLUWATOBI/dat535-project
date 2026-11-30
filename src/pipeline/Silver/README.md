# Silver calls and reconciliation

`build_silver.py` materialises ten tables with provenance and a publication gate.

| Module | Decision |
| --- | --- |
| `input_selection.py` | One staged publication and SIRI file per selected date |
| `netex_definitions.py` | Publication-scoped line, route, pattern and journey references |
| `calendar_and_calls.py` | Service dates, repeated visits and planned UTC calls |
| `siri_et_calls.py` | Canonical reported visits, duplicate counts and time/cancellation states |
| `reconciliation.py` | One-to-one planned/reported matching and eligibility reasons |
| `quality_and_publish.py` | Daily quality, conservation checks and atomic publication |

Definitions are publication-scoped; service dates are journey/date; planned and
canonical reported calls are visit-level. Reconciled rows retain planned and/or
reported references. Exact duplicates retain occurrence counts; ambiguity and
unresolved states are flagged instead of guessed. Three Python UDFs evaluate
day types, journey availability and Oslo time conversion.

The gate verifies each planned/canonical reported input appears exactly once,
daily totals agree and required definitions exist. Output includes
`silver_manifest.json`, `quality/quality_report.json`, input selection and daily
quality Parquet. Dated tables partition by operating date.

Use [the orchestrator](../../../.github/scripts/README.md) for fresh run roots.
CLI help from the repository root: `PYTHONPATH=src python -m pipeline.Silver.build_silver --help`.
The [manual wrapper](scripts/README.md) replaces a reused run ID. Measured
broadcast changes are in the [Silver study](../../../docs/performance/2026-11-28-silver/README.md).
