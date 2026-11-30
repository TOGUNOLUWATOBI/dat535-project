# Engineering scripts

The [performance tools](performance/README.md) measure isolated Silver/Gold
builds, capture Spark plans/events and memory samples, and compare complete
Parquet outputs. They do not deploy the GUI or replace published data.

Routine execution and publication live in
[`.github/scripts`](../.github/scripts/README.md); layer-specific manual helpers
live under `src/pipeline/<layer>/scripts/`. Report chart generation lives with
the [Overleaf source](../docs/Project_Report_Overleaf/README.md).
