"""Compare all Silver values, duplicate multiplicities, schemas and quality results."""

import argparse
from collections import Counter
from datetime import date
import hashlib
import json
from pathlib import Path
import sys

import pyarrow.parquet as pq


def canonical(value):
    """Keep array order: Silver arrays can contain ordered references and evidence."""
    if isinstance(value, dict):
        return {key: canonical(item) for key, item in sorted(value.items())}
    if isinstance(value, (tuple, list)):
        return [canonical(item) for item in value]
    return value


def rows(path):
    if not path.is_dir():
        raise FileNotFoundError(f'Missing output table: {path}')
    result = Counter()
    for file in sorted(path.rglob('*.parquet')):
        partitions = dict(part.split('=', 1) for part in file.relative_to(path).parts[:-1] if '=' in part)
        for batch in pq.ParquetFile(file).iter_batches(batch_size=2048):
            for row in batch.to_pylist():
                # Spark omits partition columns from data-file footers.
                for key, value in partitions.items():
                    if key != 'operating_date':
                        raise ValueError(f'Unsupported partition column: {key}')
                    row[key] = None if value == '__HIVE_DEFAULT_PARTITION__' else date.fromisoformat(value)
                encoded = json.dumps(canonical(row), sort_keys=True, default=str, ensure_ascii=False).encode()
                result[hashlib.sha256(encoded).hexdigest()] += 1
    return result


def same_file_schemas(before_path, after_path):
    files = [*sorted(before_path.rglob('*.parquet')), *sorted(after_path.rglob('*.parquet'))]
    if not files:
        return True  # Empty partitioned tables are checked against manifest schemas.
    expected = pq.read_schema(files[0])
    return all(expected.equals(pq.read_schema(file), check_metadata=False) for file in files[1:])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('candidate', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    before = json.loads((args.baseline / 'silver_manifest.json').read_text())
    after = json.loads((args.candidate / 'silver_manifest.json').read_text())
    report = dict(baseline_gate=before['gate_status'], candidate_gate=after['gate_status'],
                  same_input_selection=before['input_selection'] == after['input_selection'],
                  same_manifest_schemas=before['output_table_schemas'] == after['output_table_schemas'],
                  normalization='No columns excluded; array order preserved; SHA-256 row multisets.', tables={})
    same = (report['baseline_gate'] == report['candidate_gate'] == 'passed'
            and report['same_input_selection'] and report['same_manifest_schemas']
            and before['output_table_rows'] == after['output_table_rows'])
    for name, expected_count in before['output_table_rows'].items():
        print(f'Comparing {name} ({expected_count:,} baseline rows)', file=sys.stderr, flush=True)
        a, b = rows(args.baseline / name), rows(args.candidate / name)
        schema_equal = same_file_schemas(args.baseline / name, args.candidate / name)
        equal = schema_equal and a == b and sum(a.values()) == expected_count
        report['tables'][name] = dict(baseline_rows=sum(a.values()), candidate_rows=sum(b.values()),
                                     schema_equal=schema_equal, baseline_only_rows=sum((a-b).values()),
                                     candidate_only_rows=sum((b-a).values()), equal=equal)
        same &= equal
    quality_name = 'quality/daily_quality_summary'
    report['same_daily_quality_summary'] = (
        same_file_schemas(args.baseline / quality_name, args.candidate / quality_name)
        and rows(args.baseline / quality_name) == rows(args.candidate / quality_name))
    quality_before = json.loads((args.baseline / 'quality/quality_report.json').read_text())
    quality_after = json.loads((args.candidate / 'quality/quality_report.json').read_text())
    # Wall-clock generation timestamps and row order in the summary are run-specific.
    for payload in (quality_before, quality_after):
        payload.pop('generated_at_utc', None)
        payload['daily_summaries'] = sorted(payload['daily_summaries'], key=lambda row: json.dumps(row, sort_keys=True))
    report['same_quality_report'] = quality_before == quality_after
    report['equal'] = bool(same and report['same_daily_quality_summary'] and report['same_quality_report'])
    args.output.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report['equal'] else 1)


if __name__ == '__main__':
    main()
