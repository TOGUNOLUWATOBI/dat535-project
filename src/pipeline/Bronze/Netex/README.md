# NeTEx Bronze downloader

`bronze_entur_netex.py` chooses the latest Kolumbus GCS generation published by
the target day's end in UTC. It preserves the ZIP and records generation,
publication/retrieval timestamps, SHA-256 and validation status.

From the repository root with the processing environment active:

```bash
python src/pipeline/Bronze/Netex/bronze_entur_netex.py \
  --mode single-day --date 2026-11-19
```

Use `--mode monthly-step --months 1-11 --until 2026-11-19` for the historical
sample. Run `--help` for year/date options. Size, source MD5 and ZIP/XML checks
precede publication. Verified files are skipped unless `--force` is supplied;
days without a suitable publication remain unavailable.

Outputs: `bronze/netex/kol/<YYYY-MM>/kol_<date>.zip` and `manifest.json` under
the data root. See [Bronze conventions](../README.md) and the
[project setup](../../../../README.md).
