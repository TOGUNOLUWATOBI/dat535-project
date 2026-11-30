# Medallion pipeline

```text
Bronze raw sources -> NeTEx staging -> Silver calls/reconciliation -> Gold metrics
```

- [Bronze](Bronze/README.md) preserves NeTEx ZIPs and SIRI ET query rows with manifests.
- [Staging](Staging/README.md) parses NeTEx XML into entity Parquet with provenance.
- [Silver](Silver/README.md) resolves definitions/calendars, normalises timestamps,
  canonicalises reported calls and reconciles planned/reported visits.
- [Gold](Gold/README.md) serves daily and period punctuality, service and quality.

The automated [runner](../../.github/scripts/README.md) creates isolated run
roots and stops on failure. Published data lives outside Git under
`/srv/dat535/data`. Production retains authoritative Silver history and uses
incremental Gold. The implemented provider/sampling configuration targets KOL
and 2026; year/season assumptions need review before extending coverage.

For tests and known correctness gaps, see [tests](../../tests/README.md).
