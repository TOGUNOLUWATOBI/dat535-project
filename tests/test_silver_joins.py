"""Publication lookup joins keep selection and duplicate semantics without fact shuffles."""

from pathlib import Path
import tempfile

from tests.fixtures import SparkTestCase


class PublicationJoinTests(SparkTestCase):
    def test_staged_selection_broadcasts_and_preserves_source_multiplicity(self):
        from pipeline.Silver.netex_definitions import _load_staged_table

        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp) / 'batch-2026-q4'
            self.spark.createDataFrame([
                ('KOL', '2026-11-19', 'keep'), ('KOL', '2026-11-19', 'keep'),
                ('KOL', '2026-11-20', 'other-date'), ('OTHER', '2026-11-19', 'other-provider'),
            ], 'provider string, snapshot_date string, value string').write.parquet(str(run / 'lines'))
            lookup = self.spark.createDataFrame([
                ('batch-2026-q4', '2026-11-19', 'publication-1'),
                ('different-run', '2026-11-19', 'publication-2'),
            ], 'staging_run string, snapshot_date string, publication_id string')
            previous = self.spark.conf.get('spark.sql.autoBroadcastJoinThreshold')
            try:
                self.spark.conf.set('spark.sql.autoBroadcastJoinThreshold', '-1')
                result = _load_staged_table(self.spark, [str(run)], 'lines', lookup)
                rows = result.select('value', 'publication_id').collect()
                self.assertEqual([(r.value, r.publication_id) for r in rows],
                                 [('keep', 'publication-1'), ('keep', 'publication-1')])
                plan = result._jdf.queryExecution().executedPlan().toString()
                self.assertIn('BroadcastHashJoin', plan)
                self.assertNotIn('SortMergeJoin', plan)
            finally:
                self.spark.conf.set('spark.sql.autoBroadcastJoinThreshold', previous)
