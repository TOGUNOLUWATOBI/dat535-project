# SIRI ET Bronze downloader

`bronze_entur_siri_et.py` queries Entur's
`realtime_siri_et_last_recorded` table for KOL and one `operatingDate`, preserving
all returned columns in Snappy Parquet.

From the repository root:

```bash
python src/pipeline/Bronze/SIRI_ET/bronze_entur_siri_et.py \
  --mode single-day --date 2026-11-19
```

The processing environment needs the BigQuery client and authorised application
credentials. `GOOGLE_APPLICATION_CREDENTIALS` points to a key outside Git;
`GCP_PROJECT_ID` can select billing. Use `--help` for backfill options.

The manifest records date/query provenance, rows, bytes/billing, SHA-256 and
status. Empty days are unavailable; verified dates are skipped unless forced.
Files live at `bronze/siri_et/kol/<YYYY-MM>/kol_<date>.parquet` under the data
root. [Silver](../../Silver/README.md) later classifies duplicates, estimates
and cancellation states; ingestion preserves the source values.
