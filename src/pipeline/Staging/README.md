# NeTEx XML staging

`stage_netex.py` distributes ZIP reading to executors through
`zip_xml_reader.py`, then uses Spark `from_xml` and `schemas.py` to produce
16 entity tables for service definitions, passing times, calendars and stops.
Rows retain provider/date, generation, source hashes and frame/member positions.

Member accounting, parse failures and Parquet read-back counts must agree before
publication. The run includes `staging_manifest.json`; failed evidence is not
published as a successful input to Silver. The historical directory convention
uses `batch-2026-q1` through `q4`.

Prefer the [workflow runner](../../../.github/scripts/README.md) for isolated
processing; preview a selected day with `--start-layer staging --dry-run`.
The [quarterly wrapper](scripts/README.md) is a manual historical rebuild tool
and removes existing quarter outputs. Read its documentation before running.
