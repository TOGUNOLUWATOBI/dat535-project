"""Incremental snapshots preserve history and agree with a full Gold rebuild."""

from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tests.fixtures import SparkTestCase, available, gold_inventory


class UpdatePlanningTests(unittest.TestCase):
    def test_only_affected_months_and_seasons_are_selected(self):
        from pipeline.Gold.incremental import period_keys
        self.assertEqual(period_keys(['2026-11-28']), {('month', '2026-11'), ('season', 'autumn-2026')})
        self.assertEqual(period_keys(['2026-12-01']), {('month', '2026-12')})

    def test_latest_pointer_rejects_changed_manifest_and_bootstrap_selects_history(self):
        from pipeline.Gold.incremental import latest_gold
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, days in [('history', ['2026-01-01', '2026-11-01']), ('small', ['2026-11-01'])]:
                folder = root / name
                folder.mkdir()
                (folder / 'gold_manifest.json').write_text(json.dumps(dict(
                    status='complete', gate_status='passed', provider='KOL', published_operating_dates=days)))
            expected = ['2026-01-01', '2026-11-01', '2026-11-02']
            self.assertEqual(latest_gold(root, 'KOL', expected), (root / 'history').resolve())
            (root / 'latest.json').write_text(json.dumps(dict(gold_run=str(root / 'history'), manifest_sha256='bad')))
            with self.assertRaisesRegex(ValueError, 'checksum mismatch'):
                latest_gold(root, 'KOL', expected)


class IncrementalGoldTests(SparkTestCase):
    def make_silver(self, root):
        from pyspark.sql import types as T
        from tests.fixtures import silver_run
        days = ['2026-01-01', '2026-11-01', '2026-11-02']
        run = silver_run(root, name='batch', days=days)
        quality = run / 'quality/quality_report.json'
        payload = json.loads(quality.read_text())
        for row in payload['daily_summaries']:
            row['publication_id'] = f'pub-{row["operating_date"]}'
        quality.write_text(json.dumps(payload))
        def write(name, rows, fields):
            schema = T.StructType([T.StructField(key, kind, True) for key, kind in fields.items()])
            self.spark.createDataFrame(rows, schema).write.parquet(str(run / name))
        string, timestamp = T.StringType(), T.TimestampType()
        tables = {name: [] for name in ('lines', 'journey_service_dates', 'netex_stop_calls',
                                        'siri_et_stop_calls', 'reconciled_stop_calls')}
        for day, delay in zip(days, [30, -120, 900]):
            dt = datetime.fromisoformat(day)
            common = dict(provider='KOL', operating_date=date.fromisoformat(day), publication_id=f'pub-{day}')
            times = {f'{kind}_{event}_utc': dt + timedelta(seconds=offset)
                     for event in ('arrival', 'departure')
                     for kind, offset in [('planned', 0), ('aimed', 60), ('reported', 60+delay)]}
            tables['lines'].append(dict(common, line_id='line-1', public_code='1', line_name='Test'))
            tables['journey_service_dates'].append(dict(common, service_journey_id='sj-1',
                resolved_line_id='line-1', resolved_transport_mode='bus', service_status='scheduled'))
            tables['netex_stop_calls'].append(dict(common, service_journey_id='sj-1',
                passing_time_id=f'pt-{day}', quay_id='quay-1', passing_time_index=0,
                planned_departure_utc=dt, planned_arrival_utc=dt))
            siri = dict(common, et_canonical_id=f'et-{day}', service_journey_id='sj-1',
                dated_service_journey_id=None, line_ref='line-1', stop_point_ref='quay-1',
                arrival_time_kind='recorded', departure_time_kind='recorded',
                journey_cancellation_state='not_cancelled', stop_cancellation_state='not_cancelled',
                duplicate_status='unique', **{k:v for k,v in times.items() if not k.startswith('planned')})
            tables['siri_et_stop_calls'].append(siri)
            rec = dict(common, **times, et_canonical_id=f'et-{day}', service_journey_id='sj-1',
                dated_service_journey_id=None, planned_call_id=hashlib.sha256(day.encode()).hexdigest(),
                resolved_line_id='line-1', line_ref='line-1', resolved_transport_mode='bus',
                quay_id='quay-1', reconciliation_status='matched')
            for event in ('arrival', 'departure'):
                rec[f'reported_{event}_delay_sec'] = float(delay)
                rec[f'netex_{event}_deviation_sec'] = float(delay+60)
                rec[f'planned_{event}_disagreement_sec'] = 60.0
                for family in (f'reported_{event}_delay', f'netex_{event}_comparison'):
                    rec[f'eligible_{family}'] = True
                    rec[f'exclusion_{family}'] = []
            tables['reconciled_stop_calls'].append(rec)
        for name, rows in tables.items():
            fields = {}
            for key, value in rows[0].items():
                fields[key] = (T.DateType() if key == 'operating_date' else timestamp if key.endswith('_utc')
                               else T.BooleanType() if key.startswith('eligible_') else T.ArrayType(string)
                               if key.startswith('exclusion_') else T.DoubleType() if key.endswith('_sec')
                               else T.IntegerType() if key == 'passing_time_index' else string)
            write(name, rows, fields)
        return days

    def build(self, root, name, days, previous=None):
        repo = Path(__file__).resolve().parents[1]
        command = [sys.executable, '-B', '-m', 'pipeline.Gold.build_gold', '--gold-run-id', name,
                   '--dates', *days, '--silver-runs-dir', str(root / 'silver'),
                   '--gold-runs-dir', str(root / 'gold'), '--driver-memory', '1g', '--shuffle-partitions', '2']
        if previous:
            command += ['--incremental-from', str(previous)]
        env = dict(os.environ, PYTHONPATH=str(repo / 'src'))
        env.pop('PYSPARK_GATEWAY_PORT', None)
        env.pop('PYSPARK_GATEWAY_SECRET', None)
        log = root / f'{name}.log'
        with log.open('w') as handle:
            result = subprocess.run(command, env=env, cwd=repo, stdout=handle, stderr=subprocess.STDOUT, timeout=240)
        self.assertEqual(result.returncode, 0, log.read_text()[-6000:])
        return root / 'gold' / name

    def test_incremental_matches_full_rebuild_and_retry_starts_no_spark(self):
        from pipeline.Gold import GOLD_TABLES
        from pipeline.Gold.inputs import build_silver_inventory
        from pipeline.Gold.incremental import plan_update
        from pipeline.Gold.build_gold import run_gold_pipeline
        from tests.test_performance_tools import load
        compare = load('compare_gold')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            days = self.make_silver(root / 'silver')
            previous = self.build(root, 'previous', days[:2])
            old_manifest = (previous / 'gold_manifest.json').read_bytes()
            updated = self.build(root, 'incremental', days, previous)
            full = self.build(root, 'full', days)
            for name in GOLD_TABLES:
                self.assertEqual(compare.rows(updated / name, {'gold_run_id'}),
                                 compare.rows(full / name, {'gold_run_id'}), name)
            info = json.loads((updated / 'gold_manifest.json').read_text())
            self.assertEqual(info['incremental']['processed_daily_dates'], ['2026-11-02'])
            self.assertEqual(info['incremental']['period_source_dates'], days[1:])
            self.assertEqual(info['published_operating_dates'], days)
            # Old daily parquet is reused byte-for-byte, rather than recalculated.
            old_file = next((previous / 'journey_performance').glob('*.parquet'))
            self.assertIn(old_file.stat().st_ino,
                          [p.stat().st_ino for p in (updated / 'journey_performance').glob('*.parquet')])
            inventory = build_silver_inventory(silver_runs_dir=root / 'silver', expected_dates=days)
            bad = replace(inventory, authorities=tuple(replace(a, publication_id='changed') for a in inventory.authorities))
            with self.assertRaisesRegex(ValueError, 'authority changed'):
                plan_update(bad, updated, 10000)
            with self.assertRaisesRegex(ValueError, 'percentile settings changed'):
                plan_update(inventory, updated, 10)
            with patch('pipeline.Gold.build_gold.SparkSession') as spark:
                retry = run_gold_pipeline(gold_run_id='retry', expected_dates=days,
                    silver_runs_dir=root / 'silver', gold_runs_dir=root / 'gold', incremental_from=updated)
                spark.builder.master.assert_not_called()
            for name in GOLD_TABLES:
                self.assertEqual(compare.rows(retry / name, {'gold_run_id'}),
                                 compare.rows(updated / name, {'gold_run_id'}), name)
            self.assertEqual((previous / 'gold_manifest.json').read_bytes(), old_manifest)
            with self.assertRaises(FileExistsError):
                run_gold_pipeline(gold_run_id='retry', expected_dates=days, silver_runs_dir=root / 'silver',
                                  gold_runs_dir=root / 'gold', incremental_from=updated)
