# DAT535 — Kolumbus punctuality

A Spark medallion pipeline that measures how punctual **Kolumbus** (`KOL`,
Rogaland) buses and boats are in 2026. It compares the times vehicles actually
reported (Entur **SIRI ET** real-time data) with the **live schedule** they
aimed for and with the **printed timetable** (Entur **NeTEx**), on 53 sampled
operating days from 2026-01-01 to 2026-11-19.

```text
Bronze             ─►  Staging          ─►  Silver                   ─►  Gold              ─►  GUI
raw NeTEx ZIPs         NeTEx XML as         planned and reported         punctuality,          Streamlit
+ SIRI ET Parquet      entity Parquet       stop calls, reconciled       service, quality      app
```

All data lives on the school server under `/srv/dat535/data/`
(`bronze/`, `staging/`, `silver/`, `gold/`); nothing is stored in Git.

## Repository layout

```text
src/
  app/              gold_app.py: read-only Streamlit GUI over Gold; run_gui.sh starts it
  infrastructure/   Spark standalone cluster setup (setup_spark.sh, README)
  notebooks/        inspect_bronze.py (Bronze inspection), inspect_gold.ipynb (Gold walkthrough)
  pipeline/
    Bronze/         NeTEx (Entur GCS) and SIRI ET (BigQuery) downloaders
    Staging/        NeTEx XML → entity Parquet (stage_netex.py + scripts/)
    Silver/         Calendars, planned and reported stop calls, reconciliation (build_silver.py + scripts/)
    Gold/           Punctuality, service and quality tables (build_gold.py + scripts/)
scripts/performance/  Benchmark and output-comparison tools for Silver and Gold
.github/workflows/  prod.yml (daily production run), dev.yml (development branch)
.github/scripts/    run_dev_pipeline.py (runs the layers), pipeline_history.py, smoke_dev_gui.py
docs/               Project definition and report (PDF + editable .docx), performance reports
```

## Documentation

| Document | Contents |
| --- | --- |
| [Project definition](docs/Project_Definition.pdf) | Two-page plan: outcome, dataset, Bronze/Silver/Gold design, delivery |
| [Project report](docs/Project_Report.pdf) | Full report: method, evaluation on the 53 sampled days, challenges, lessons learned |
| [Gold performance report](docs/performance/2026-11-28/REPORT.md) | Single event scan and array percentiles: −30.8% Gold time |
| [Silver performance report](docs/performance/2026-11-28-silver/REPORT.md) | Broadcast date lookups: −8.4% (1 day) / −23.1% (5 days) Silver time |
| [`src/notebooks/inspect_gold.ipynb`](src/notebooks/inspect_gold.ipynb) | Walkthrough of the published Gold run with results |

## Running the layers

Requires Python 3.11 with `~/spark-env` (PySpark 4.2) and Java 17 for Spark,
and `~/dat535-gui-env` for the GUI (`pip install -r requirements.txt` in each).

| Layer | Command |
| --- | --- |
| Spark cluster | `bash src/infrastructure/setup_spark.sh start` (see `src/infrastructure/README.md`) |
| Bronze | `python src/pipeline/Bronze/Netex/bronze_entur_netex.py --mode monthly-step --months 1-11 --until 2026-11-19`<br>`python src/pipeline/Bronze/SIRI_ET/bronze_entur_siri_et.py --mode monthly-step --months 1-11 --until 2026-11-19` |
| Staging | `bash src/pipeline/Staging/scripts/stage_netex_2026_quarters.sh` |
| Silver | `bash src/pipeline/Silver/scripts/run_silver_2026.sh <run-id> [YYYY-MM-DD,YYYY-MM-DD,...]` |
| Gold | `bash src/pipeline/Gold/scripts/run_gold_2026.sh <run-id>` |
| GUI | `bash src/app/run_gui.sh --restart` |

**Note:** `run_silver_2026.sh` deletes an existing Silver run with the same
`<run-id>` before rebuilding it, so use a new run ID unless you mean to replace
that run. Without dates it builds every staged date.

`monthly-step` takes days 1, 8, 15, 22 and 29 of each month plus the `--until`
date (default: today); with `--until 2026-11-19` this gives the 53 sampled days.
Both Bronze downloaders take `--mode single-day --date YYYY-MM-DD` for one day
and skip dates already verified on disk unless `--force` is given. SIRI ET reads
Entur's BigQuery table `realtime_siri_et_last_recorded` and needs Google
credentials with BigQuery access (`GOOGLE_APPLICATION_CREDENTIALS`, optional
`GCP_PROJECT_ID`).

## Gold

`src/pipeline/Gold/` reads the published Silver runs, picks one authoritative
run per date and writes one immutable run to `gold/kol/runs/<run-id>/`. The
historical walkthrough snapshot is `gold-kol-53d-2026-v2` (53 sampled dates,
quality gate passed); production can serve a newer cumulative snapshot.

| Table | One row per |
| --- | --- |
| `daily_network_punctuality` | date × event × baseline (every combination, also when nothing was measured) |
| `period_network_punctuality` | season or month × mode × event × baseline, with the days and weekdays sampled |
| `daily_line_punctuality` / `period_line_punctuality` | date, or season/month × line × mode × event × baseline |
| `daily_stop_punctuality` | date × quay × mode × event × baseline |
| `daily_line_service` / `period_line_service` | date, or season/month × line: scheduled, tracked and cancelled trips |
| `journey_performance` | date × trip: first-stop and last-stop delay |
| `daily_data_quality` | date: matching coverage, live-feed availability, exclusion reasons |

`baseline` is `et_aimed` (live schedule) or `netex_planned` (printed timetable);
`event_type` is `departure` or `arrival`. A departure is on time when 0–5 min
late (earlier counts as early), an arrival when at most 5 min late; very late
is more than 15 min. The rules are stored in `gold_manifest.json`. Rates with
nothing to measure are `NULL`, not 0. See `src/notebooks/inspect_gold.ipynb` for the
walkthrough.

**Known issues in `gold-kol-53d-2026-v2`:**

Stop-event counts and rates pass structural gates; those checks do not establish
every match's correctness. The earlier snapshot was reviewed against five Gold
defects. Four remain open in the current code:

| Defect | Affected output |
| --- | --- |
| Planned and reported trips get different journey keys when a dated ID is present (`dsj::…::sj::…` vs `sj::…`) | `journey_performance` (no first/last-stop delays), `scheduled_with_et_journey_count` is 0, tracked-trip counts in the service tables |
| Endpoint delays compare NeTEx `passing_time_id` with the SHA-256 `planned_call_id` (separate from the key issue) | First- and last-stop delays in `journey_performance` |
| An unknown or missing time kind counts as recorded | Recorded-call counts and endpoint status per trip |
| A journey on two operating dates counts once in a period | `contributing_journey_count` in the period tables (event counts and rates are not affected) |

The date/provider filter-before-projection defect was fixed in `ca9faae` and has
a passing regression test. That fix does not retroactively rebuild old snapshots.

In addition, 2,586 quay-days differ from the timetable by more than an hour (up
to 6 h), most likely a date/time matching issue. It drags the *mean* NeTEx delay
far below zero, and wrong timestamps can also shift medians and punctuality
categories, so the timetable-baseline (`netex_planned`) figures are provisional
until they are compared with and without these quay-days.

## GUI

`src/app/gold_app.py` is a read-only Streamlit app over the Gold run. It never
starts Spark: small tables are read with pandas, the large
`daily_stop_punctuality` with PyArrow filter pushdown. Stop names and the stops
each line serves come from Silver, since Gold only stores quay IDs.

`bash src/app/run_gui.sh --restart` runs it in the background on
`0.0.0.0:8501` (log: `/srv/dat535/data/metadata/gui.log`). Open
`http://152.94.163.144:8501`, or forward port 8501 over SSH/VS Code. No login.
Override `DAT535_GOLD_RUN`, `DAT535_SILVER_RUNS`, `DAT535_GUI_PORT` and
`DAT535_GUI_PYTHON` as needed.

The sidebar filters every page by time period (a season or a month), bus or
boat (never blended), and departures or arrivals. Times are measured against
the live schedule; the Overview and each line's detail also show the printed
timetable side by side.

| Page | Answers |
| --- | --- |
| 📊 Overview | How punctual is Kolumbus? On time, late, very late, typical and worst-5% delay, trips tracked and cancelled; live schedule vs timetable; the year by season or month; bus vs boat; day by day |
| 🚏 Lines | Which lines perform worst or best? Searchable ranking, then one line's departures/arrivals and daily trend |
| 📍 Stops | Where do delays build up? Named quays ranked by late rate, for a period or one day, optionally on one line |
| 🔄 Changes | When did lines start or end, and when did a line's route change (stops added or dropped)? Read from Silver's planned stop calls; dated to the first sampled day a change shows up |
| 🩺 Data quality | Can the numbers be trusted? Quality gate, live feed, matching coverage, why stops were not measurable |

Every period number is shown with its sample (days, date range, weekdays),
because each month is only 4–5 sampled days.

## Deployment

`.github/workflows/prod.yml` runs daily at **07:15 UTC** and after every push to
`main` (including merged pull requests), using that exact commit. It runs
**Bronze NeTEx + SIRI ET → Staging → Silver → Gold → all GUI page checks** for
**yesterday in Europe/Oslo**.

- Only the selected day's Bronze, Staging and Silver are processed. Incremental
  Gold calculates missing daily dates and affected month/season summaries,
  retaining historical results in a complete snapshot (Gold run ID `prod-gold`).
- Each build writes to `/srv/dat535/data/prod/runs/gh-<run-id>-<attempt>/`.
- Only after all checks pass:
  - new Bronze files and manifest records are added to `/srv/dat535/data/bronze/`;
  - the new Silver day is registered under `/srv/dat535/data/silver/kol/runs/`
    and the cumulative Gold run under `/srv/dat535/data/gold/kol/runs/`;
  - the production GUI on **8501** is restarted on the new outputs and the port is checked.
- Staging outputs stay in the run directory, recorded in `metadata/production_runs/`.
  Registered Silver and Gold paths link to successful run directories, so keep
  those directories while history or the live GUI refers to them.
- Existing dates are kept; reruns reuse the existing Silver run for a date and
  the original Bronze files. A failed build keeps its logs and leaves the running
  GUI alone.
- Production validation and processing are restricted to `main`; manual runs
  selected on another branch skip both jobs.

Manual runs can select dates and a starting layer. Production deployment is
allowed only from `main` and must be selected for manual runs. Use the Dev
workflow to exercise either development branch. Development and
production share the `dat535-processing` concurrency group, so two Spark builds
never compete on the VM, and each run has its own checkout and data directory.
The running GUI keeps its original checkout while the next build is tested.
Both workflows keep logs and elapsed times as seven-day artifacts.

Production defaults to `gold_mode: incremental`. Use `gold_mode: rebuild` for an
explicit historical recalculation when inputs or metric policy change. See
[incremental Gold](docs/incremental-gold.md) for compatibility and reuse rules.
Gold uses a 1 GB driver heap, 16 MiB scan partitions and four shuffle partitions
to leave memory for the running GUI and runner; affected-period work and quality
checks can still read history.

The `dat535` runner service must be running on the server:
`sudo systemctl start actions.runner.TOGUNOLUWATOBI-dat535-project.dat535-spark.service`.

### Daily development workflow

`.github/workflows/dev.yml` is a separate **Dev workflow** for
`dev` and `ft/further-refactoring-and-cleanup`:

- Every day at **07:15 UTC** (08:15 Oslo in winter, 09:15 in summer), it runs
  **Bronze NeTEx + SIRI ET → Staging → Silver → Gold → GUI smoke checks**.
  Scheduled runs check out `dev`.
  The default date is **yesterday in Europe/Oslo**, calculated when the run starts.
- Branch pushes run syntax, workflow and orchestration checks. They do not
  trigger another cloud download or full Spark build.
- Manual runs can select `bronze`, `staging`, `silver` or `gold` as the starting
  layer. All downstream layers still run. Supply `yesterday`, comma-separated
  dates, or `manifest` for the existing Bronze manifest's downloaded dates.
  Select either supported development branch; its exact commit is validated
  and then processed. Manual Dev runs from other branches skip their jobs.
- Each execution writes to a fresh
  `/srv/dat535/data/dev/runs/gh-<run-id>-<attempt>/`. Starting below Bronze reads
  the existing published upstream inputs; it does not overwrite them. Silver
  backfills are split into at most five dates per batch.
- Scheduled successes deploy the development GUI on **8502**. Manual runs can
  opt into deployment. The main GUI on **8501** uses the production workflow.
  Development uses a separate checkout directory and the exact validated commit.
- Layer logs and elapsed times are attached as seven-day GitHub artifacts and
  recorded in the run's `metadata/run.json`. Failed runs retain their diagnostics;
  a failed build does not deploy its GUI. Data directories remain on the VM and
  need to be included in the project's disk-retention policy, together with the
  per-run checkout directories on the runner.

GitHub schedules and the manual Run workflow button require the workflow file to
be on the **default branch**. The workflow then explicitly checks out the
development branch, not main's pipeline code. See
[GitHub's workflow-trigger documentation](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/trigger-a-workflow).
The self-hosted `dat535` runner must have the documented Spark/GUI environments,
Java and Google Application Default Credentials with BigQuery access. Set the
repository variable `GCP_PROJECT_ID` if its billing project is not supplied by
those credentials. The development workflow uses the existing VM credential file
`/home/ubuntu/.config/gcp/dat535-bq-key.json`; the repository variable
`GOOGLE_APPLICATION_CREDENTIALS` can override this path. The runner user must be
able to read the file. Credential contents stay on the VM.

Each development run is an isolated **previous-day snapshot**. Production keeps
the historical dates and includes the new day in its Gold build. The season
windows in Gold are fixed to 2026; extending them to December and later years
needs a change to the Gold policy.

Preview the commands without creating outputs or launching Spark:

```bash
python .github/scripts/run_dev_pipeline.py --start-layer staging \
  --dates 2026-01-01 --run-root /tmp/dat535-dev-preview --dry-run
```

## Performance

Two measured optimisations, each with before/after timings, output-equivalence
checks (all tables compared row by row) and reproduction commands:

| Layer | Change | 1 day (median of 3) | 5 days |
| --- | --- | --- | --- |
| Gold | One event scan with `explode`; two array `percentile_approx` aggregations replace five scalar ones | 179.6 s → 124.3 s (−30.8%) | 515.2 s → 371.4 s (−27.9%) |
| Silver | Broadcast the small date/publication lookups | 96.0 s → 88.0 s (−8.4%) | 270.6 s → 208.2 s (−23.1%) |

Details: [Gold report](docs/performance/2026-11-28/REPORT.md),
[Silver report](docs/performance/2026-11-28-silver/REPORT.md),
[tools](scripts/performance/README.md). The studies use fixed inputs and do not
measure the full 53-date pipeline. One earlier full 53-date Gold build took
about 50 minutes (an unbenchmarked observation from the walkthrough notebook).

## Data licence

Data from Entur, under the Norwegian Licence for Open Government Data (NLOD).
