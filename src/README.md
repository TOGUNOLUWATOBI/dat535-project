# Application and pipeline source

| Directory | Purpose |
| --- | --- |
| [app](app/README.md) | Read-only Streamlit explorer over published tables |
| [pipeline](pipeline/README.md) | Bronze ingestion, XML staging, Silver reconciliation and Gold metrics |
| [infrastructure](infrastructure/README.md) | Spark VM/master/worker setup |
| [notebooks](notebooks/README.md) | Inspection of raw inputs and the historical Gold snapshot |

Data lives outside the checkout, normally in `/srv/dat535/data`. Use Python 3.11
and Java 17 for processing; the GUI has its own environment. Repository-root
commands and environment configuration are in the [project README](../README.md).
