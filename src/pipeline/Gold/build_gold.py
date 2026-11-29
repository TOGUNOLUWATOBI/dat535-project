"""Build one Gold run:  python -m pipeline.Gold.build_gold --gold-run-id ID --dates 2026-01-01 ..."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sys
import tempfile
from typing import Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.Gold import (
    DEFAULT_GOLD_RUNS_DIR, DEFAULT_PERCENTILE_ACCURACY, DEFAULT_PROVIDER, DEFAULT_SHUFFLE_PARTITIONS,
    DEFAULT_SILVER_RUNS_DIR,
)
from pipeline.Gold.event_metrics import (
    build_daily_line_punctuality, build_daily_network_punctuality, build_daily_stop_punctuality,
    build_logical_event_projection,
)
from pipeline.Gold.inputs import build_silver_inventory
from pipeline.Gold.incremental import (
    DAILY_TABLES, PERIOD_TABLES, latest_gold, period_filter, plan_update, publish_noop, subset,
)
from pipeline.Gold.journey_metrics import (
    build_daily_line_service, build_journey_performance, build_period_line_service, build_period_punctuality,
)
from pipeline.Gold.quality_and_publish import build_daily_data_quality, publish_gold_outputs


def run_gold_pipeline(
    *,
    gold_run_id: str,
    expected_dates: Sequence[str],
    provider: str = DEFAULT_PROVIDER,
    silver_runs_dir: str | Path = DEFAULT_SILVER_RUNS_DIR,
    gold_runs_dir: str | Path = DEFAULT_GOLD_RUNS_DIR,
    allowed_run_ids: Sequence[str] | None = None,
    shuffle_partitions: int = DEFAULT_SHUFFLE_PARTITIONS,
    percentile_accuracy: int = DEFAULT_PERCENTILE_ACCURACY,
    driver_memory: str = "2g",
    incremental_from: str | Path | None = None,
    history_gold_runs: str | Path | None = None,
) -> Path:
    """Silver -> 9 Gold tables -> quality gate -> published run folder."""
    started_at_utc = datetime.now(timezone.utc).isoformat()
    inventory = build_silver_inventory(silver_runs_dir=silver_runs_dir, expected_dates=expected_dates,
                                       provider=provider, allowed_run_ids=allowed_run_ids)
    final_dir = Path(gold_runs_dir) / gold_run_id
    if final_dir.exists():
        raise FileExistsError(f'Gold runs are immutable: {final_dir}')
    previous = (Path(incremental_from).resolve() if incremental_from else
                latest_gold(Path(history_gold_runs), inventory.provider, inventory.expected_dates) if history_gold_runs else None)
    update = plan_update(inventory, previous, percentile_accuracy)
    incremental = incremental_from is not None or history_gold_runs is not None
    meta = update.metadata() if incremental else {'mode': 'full_rebuild'}
    print(f'Gold mode: {meta["mode"]}; daily dates: {len(update.new_dates)}; '
          f'period source dates: {len(update.period_dates)}; reused dates: '
          f'{len(inventory.expected_dates) - len(update.new_dates)}', flush=True)
    if previous and not update.new_dates:
        return publish_noop(previous, final_dir, gold_run_id, meta)
    daily_inventory = subset(inventory, update.new_dates)
    period_inventory = subset(inventory, update.period_dates)
    stage_dir = Path(tempfile.mkdtemp(prefix=f'gold_stage_{gold_run_id}_'))

    spark = (SparkSession.builder.master("local[1]").appName(f"gold-{gold_run_id}")
             .config("spark.driver.memory", driver_memory)
             .config("spark.sql.shuffle.partitions", str(int(shuffle_partitions)))
             .config("spark.sql.autoBroadcastJoinThreshold", "-1")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())

    def materialize(df, name):
        """Write an intermediate result once and read it back, so later tables reuse it instead of recomputing."""
        df.write.mode("overwrite").parquet(str(stage_dir / name))
        return spark.read.parquet(str(stage_dir / name))

    try:
        run, pct = {"gold_run_id": gold_run_id}, {"percentile_accuracy": percentile_accuracy}
        # Read historical event facts only for affected months/seasons. Daily
        # journey and quality builders only see dates not already in Gold.
        period_events = materialize(build_logical_event_projection(spark, period_inventory), "events")
        events = period_events.filter(F.col('operating_date').cast('string').isin(list(update.new_dates)))
        journeys = materialize(build_journey_performance(spark, daily_inventory, **run), "journey_performance")
        line_service = materialize(build_daily_line_service(spark, daily_inventory, journeys, **run), "daily_line_service")
        tables = {
            "journey_performance": journeys,
            "daily_line_service": line_service,
            "daily_line_punctuality": build_daily_line_punctuality(spark, daily_inventory, events, **run, **pct),
            "daily_stop_punctuality": build_daily_stop_punctuality(events, **run, **pct),
            "daily_network_punctuality": build_daily_network_punctuality(spark, daily_inventory, events, **run, **pct),
            "daily_data_quality": build_daily_data_quality(spark, daily_inventory, journeys, **run),
        }
        daily_updates = dict(tables)
        if previous:
            for name in DAILY_TABLES:
                tables[name] = spark.read.parquet(str(previous / name)).unionByName(tables[name])
        affected = period_filter(update.affected_periods)
        rollups = {
            'period_line_punctuality': build_period_punctuality(
                spark, period_inventory, period_events, include_line=True, label_inventory=inventory,
                selected_periods=update.affected_periods, **run, **pct),
            'period_network_punctuality': build_period_punctuality(
                spark, period_inventory, period_events, include_line=False,
                selected_periods=update.affected_periods, **run, **pct),
            'period_line_service': build_period_line_service(
                spark, period_inventory, tables['daily_line_service'].filter(
                    F.col('operating_date').cast('string').isin(list(update.period_dates))),
                selected_periods=update.affected_periods, **run),
        }
        for name in PERIOD_TABLES:
            fresh = rollups[name].filter(affected)
            tables[name] = (spark.read.parquet(str(previous / name)).filter(~affected).unionByName(fresh)
                            if previous else fresh)
        return publish_gold_outputs(spark=spark, inventory=inventory, tables=tables, gold_run_id=gold_run_id,
                                    gold_runs_dir=gold_runs_dir, repo_root=Path(__file__).resolve().parents[3],
                                    started_at_utc=started_at_utc, percentile_accuracy=percentile_accuracy,
                                    shuffle_partitions=shuffle_partitions, previous_gold=previous,
                                    daily_updates=daily_updates, incremental_meta=meta)
    finally:
        spark.stop()
        shutil.rmtree(stage_dir, ignore_errors=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build Kolumbus Gold analytical layer.")
    parser.add_argument("--gold-run-id", required=True, help="Immutable identifier for this Gold run.")
    parser.add_argument("--provider", default=DEFAULT_PROVIDER, help="Provider code (default: KOL).")
    parser.add_argument("--silver-runs-dir", default=DEFAULT_SILVER_RUNS_DIR, help="Silver runs root directory.")
    parser.add_argument("--gold-runs-dir", default=DEFAULT_GOLD_RUNS_DIR, help="Gold runs root directory.")
    parser.add_argument("--dates", nargs="+", default=[], help="Operating dates (YYYY-MM-DD).")
    parser.add_argument("--dates-file", help="JSON list of dates, or an object with a 'dates' list.")
    parser.add_argument("--allowed-run-ids", nargs="+", help="Only use these Silver run IDs.")
    parser.add_argument("--shuffle-partitions", type=int, default=DEFAULT_SHUFFLE_PARTITIONS)
    parser.add_argument("--percentile-accuracy", type=int, default=DEFAULT_PERCENTILE_ACCURACY)
    parser.add_argument("--driver-memory", default="2g")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--incremental-from', help='Reuse this gate-passed Gold snapshot; add missing dates only.')
    mode.add_argument('--incremental-from-latest', help='Published Gold runs directory; bootstrap once if empty.')
    args = parser.parse_args(argv)

    dates = list(args.dates)
    if args.dates_file:
        raw = json.loads(Path(args.dates_file).read_text(encoding="utf-8"))
        dates += [str(d) for d in (raw.get("dates", []) if isinstance(raw, dict) else raw)]
    if not dates:
        parser.error("Provide --dates and/or --dates-file.")

    published = run_gold_pipeline(
        gold_run_id=args.gold_run_id, expected_dates=dates, provider=args.provider,
        silver_runs_dir=args.silver_runs_dir, gold_runs_dir=args.gold_runs_dir, allowed_run_ids=args.allowed_run_ids,
        shuffle_partitions=args.shuffle_partitions, percentile_accuracy=args.percentile_accuracy,
        driver_memory=args.driver_memory, incremental_from=args.incremental_from,
        history_gold_runs=args.incremental_from_latest)
    print(f"Published Gold run to: {published}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
