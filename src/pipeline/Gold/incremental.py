"""Plan incremental snapshots and reuse immutable Gold files without recomputing them."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
from typing import TYPE_CHECKING

from pipeline.Gold import GOLD_SCHEMA_VERSION, GOLD_TABLES, METRIC_POLICY_VERSION, SEASON_WINDOWS_2026, current_metric_policy
if TYPE_CHECKING:
    from pipeline.Gold.inputs import SilverInventory

DAILY_TABLES = tuple(name for name in GOLD_TABLES if not name.startswith('period_'))
PERIOD_TABLES = tuple(name for name in GOLD_TABLES if name.startswith('period_'))


def period_keys(days):
    keys = {('month', day[:7]) for day in days}
    keys.update(('season', name) for name, (start, end) in SEASON_WINDOWS_2026.items()
                if any(start <= day <= end for day in days))
    return keys


def subset(inventory, days):
    days = set(days)
    return replace(inventory, expected_dates=tuple(sorted(days)),
                   authorities=tuple(a for a in inventory.authorities if a.operating_date in days))


@dataclass(frozen=True)
class UpdatePlan:
    previous: Path | None
    new_dates: tuple[str, ...]
    period_dates: tuple[str, ...]
    affected_periods: tuple[tuple[str, str], ...]

    def metadata(self):
        return {'mode': 'incremental' if self.previous else 'bootstrap',
                'previous_gold_run': str(self.previous) if self.previous else None,
                'processed_daily_dates': list(self.new_dates),
                'period_source_dates': list(self.period_dates),
                'recomputed_periods': [list(key) for key in self.affected_periods]}


def load_manifest(path):
    return json.loads((path / 'gold_manifest.json').read_text())


def latest_gold(runs_root: Path, provider: str, expected_dates) -> Path | None:
    """Use the published pointer, or bootstrap from the broadest compatible legacy snapshot."""
    pointer = runs_root / 'latest.json'
    if pointer.exists():
        payload = json.loads(pointer.read_text())
        path = Path(payload['gold_run']).resolve()
        if hashlib.sha256((path / 'gold_manifest.json').read_bytes()).hexdigest() != payload['manifest_sha256']:
            raise ValueError('Published Gold pointer checksum mismatch; inspect history before rebuilding.')
        return path
    if not runs_root.is_dir():
        return None
    candidates = []
    for path in runs_root.iterdir():
        if not path.is_dir() or path.name.startswith(('.', 'diagnostic-', 'failed-', 'superseded-')):
            continue
        if not (path / 'gold_manifest.json').is_file():
            continue
        m = load_manifest(path)
        dates = set(m.get('published_operating_dates', []))
        if (m.get('status') == 'complete' and m.get('gate_status') == 'passed'
                and m.get('provider') == provider and dates and dates <= set(expected_dates)):
            candidates.append((len(dates), m.get('completed_at_utc', ''), str(path.resolve())))
    return Path(max(candidates)[2]) if candidates else None


def plan_update(inventory: SilverInventory, previous: Path | None, percentile_accuracy: int) -> UpdatePlan:
    expected = set(inventory.expected_dates)
    old_dates = set()
    if previous is not None:
        m = load_manifest(previous)
        if (m.get('status') != 'complete' or m.get('gate_status') != 'passed'
                or m.get('provider') != inventory.provider):
            raise ValueError('Previous Gold snapshot must be complete, gate-passed and use the same provider.')
        if (m.get('gold_schema_version') != GOLD_SCHEMA_VERSION
                or m.get('metric_policy_version') != METRIC_POLICY_VERSION
                or m.get('metric_policy') != current_metric_policy()
                or m.get('percentile_method') != {'function': 'percentile_approx', 'accuracy': percentile_accuracy}
                or m.get('season_windows_2026') != json.loads(json.dumps(SEASON_WINDOWS_2026))):
            raise ValueError('Gold schema, metric policy or percentile settings changed; use a full rebuild.')
        old_dates = set(m['published_operating_dates'])
        if not old_dates <= expected:
            raise ValueError('Incremental publication cannot remove historical dates; use a full rebuild.')
        authority = m.get('date_authority', {})
        for a in inventory.authorities:
            if a.operating_date not in old_dates:
                continue
            expected_authority = {'source_silver_run_id': a.source_silver_run_id,
                                  'publication_id': a.publication_id,
                                  'silver_manifest_sha256': a.silver_manifest_sha256}
            if authority.get(a.operating_date) != expected_authority:
                raise ValueError(f'Silver authority changed for {a.operating_date}; use a full rebuild.')
        for table in GOLD_TABLES:
            folder = previous / table
            files = list(folder.glob('*.parquet'))
            if not files or len(files) != len(list(folder.rglob('*.parquet'))):
                raise ValueError(f'Previous Gold table missing or partition layout unsupported: {table}; use a full rebuild.')
    new = tuple(sorted(expected - old_dates))
    affected = period_keys(new)
    scope = tuple(sorted(day for day in expected if period_keys([day]) & affected))
    return UpdatePlan(previous, new, scope, tuple(sorted(affected)))


def period_filter(keys):
    from pyspark.sql import functions as F
    condition = F.lit(False)
    for kind, label in keys:
        condition = condition | ((F.col('period_type') == kind) & (F.col('period_label') == label))
    return condition


def reuse_files(source: Path, destination: Path):
    """Hard links keep old snapshots independent of the parent's directory lifetime."""
    destination.mkdir(parents=True, exist_ok=True)
    for path in sorted(source.glob('*.parquet')):
        name = hashlib.sha256(str(path.resolve()).encode()).hexdigest()
        target = destination / f'history-{name}.parquet'
        try:
            os.link(path, target)
        except OSError:
            shutil.copy2(path, target)  # Separate filesystems cannot share hard links.


def publish_noop(previous: Path, final: Path, gold_run_id: str, metadata: dict) -> Path:
    """A retry with no new dates reuses its passed snapshot, without starting Spark."""
    if final.exists():
        raise FileExistsError(final)
    stage = final.with_name(f'.staging-{final.name}')
    stage.mkdir(parents=True, exist_ok=False)
    try:
        for name in GOLD_TABLES:
            reuse_files(previous / name, stage / name)
        shutil.copytree(previous / 'quality', stage / 'quality')
        m = load_manifest(previous)
        m.update(gold_run_id=gold_run_id, incremental={**metadata, 'no_new_dates': True},
                 started_at_utc=datetime.now(timezone.utc).isoformat(),
                 completed_at_utc=datetime.now(timezone.utc).isoformat(),
                 quality_report_path=str(final / 'quality/quality_report.json'))
        for name in GOLD_TABLES:
            m['output_tables'][name]['path'] = str(final / name)
        # JSON files are copied, never hard-linked, before changing run metadata.
        qpath = stage / 'quality/quality_report.json'
        quality = json.loads(qpath.read_text())
        quality.update(gold_run_id=gold_run_id, reused_checks_from=str(previous))
        qpath.write_text(json.dumps(quality, indent=2))
        from pipeline.Gold.quality_and_publish import _tree_fingerprint
        m['artifact_tree_fingerprint'] = _tree_fingerprint(stage)
        (stage / 'gold_manifest.json').write_text(json.dumps(m, indent=2))
        stage.rename(final)
        return final
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise
