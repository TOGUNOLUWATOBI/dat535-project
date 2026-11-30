# Bronze ingestion

| Tool | Source | Preserved output |
| --- | --- | --- |
| [NeTEx](Netex/README.md) | Historical Entur GCS generations | Original ZIP |
| [SIRI ET](SIRI_ET/README.md) | Entur BigQuery, KOL and operating date | Raw returned columns in Snappy Parquet |

Both tools support monthly-step backfills and single-day ingestion. Under
`DAT535_DATA_ROOT` (normally `/srv/dat535/data`), outputs use
`bronze/<source>/kol/<YYYY-MM>/` plus `manifest.json`. Manifests capture source
identity, date, hashes, sizes/counts and status. Verified dates are skipped;
`--force` explicitly requests replacement. Failures/empty dates are recorded
and cause a non-zero result.

Download to a temporary file, validate, then publish by rename. Preserve the
prior evidence when deliberately replacing a historical date. BigQuery uses VM
credentials; no credential contents belong in Git. Credit the Entur source
under its NLOD terms.

[Staging](../Staging/README.md) consumes the NeTEx manifests. The
[workflow runner](../../../.github/scripts/README.md) isolates routine runs.
