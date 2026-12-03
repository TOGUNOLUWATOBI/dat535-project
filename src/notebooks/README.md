# Inspection notebooks

- `inspect_bronze.py` inspects Bronze manifests and available source records.
- `inspect_gold.ipynb` walks through the historical
  `gold-kol-53d-2026-v2` snapshot: tables, policy, sample coverage, punctuality,
  service changes and quality.

Run on the VM or update the explicit data paths to a local copy. The inspection
code reads data; the build command shown in notebook prose is a separate manual
operation. Saved outputs describe the historical snapshot, not the latest live
deployment. Its old runtime note is not a controlled benchmark.

Current benchmark evidence is in [docs/performance](../../docs/performance/README.md).
The report's monthly chart has a [saved numeric export and renderer](../../docs/Project_Report_Overleaf/README.md).
