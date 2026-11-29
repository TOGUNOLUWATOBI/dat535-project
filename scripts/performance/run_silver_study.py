"""Run counterbalanced Silver pairs sequentially; stop on failures or changed outputs."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--dates', nargs='+', required=True)
    parser.add_argument('--repetitions', type=int, default=3)
    parser.add_argument('--baseline-revision', default='3bd4f77')
    parser.add_argument('--candidate-revision', default='3bd4f77-plus-date-broadcasts')
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error('--repetitions must be positive')
    root = args.root.resolve()
    tools = Path(__file__).resolve().parent
    status = root / 'study-status.json'
    for number in range(1, args.repetitions + 1):
        # B1 C1 C2 B2 B3 C3 reduces a systematic warm-cache advantage.
        order = ('baseline', 'candidate') if number % 2 else ('candidate', 'baseline')
        for kind in order:
            digest = hashlib.sha256()
            for path in sorted((root / 'code' / kind / 'src/pipeline/Silver').glob('*.py')):
                digest.update(path.name.encode())
                digest.update(path.read_bytes())
            output = root / f'{kind}-{number:02d}'
            report_path = output / 'measurement.json'
            if output.exists():
                report = json.loads(report_path.read_text())
                if (report['status'] != 'complete' or report['dates'] != args.dates
                        or report['silver_code_sha256'] != digest.hexdigest()):
                    raise RuntimeError(f'Existing measurement has different source/dates or is incomplete: {output}')
            else:
                status.write_text(json.dumps({'status': 'running', 'measurement': output.name}))
                with (root / f'{output.name}-launch.log').open('w') as log:
                    subprocess.run([sys.executable, str(tools / 'measure_silver.py'),
                        '--source', str(root / 'code' / kind), '--output', str(output),
                        '--revision', args.baseline_revision if kind == 'baseline' else args.candidate_revision,
                        '--dates', *args.dates], check=True, stdout=log, stderr=subprocess.STDOUT)
        comparison = root / f'comparison-{number:02d}.json'
        if comparison.exists():
            if not json.loads(comparison.read_text())['equal']:
                raise RuntimeError(f'Existing comparison failed: {comparison}')
        else:
            with (root / f'comparison-{number:02d}.log').open('w') as log:
                subprocess.run(['/home/ubuntu/dat535-gui-env/bin/python', str(tools / 'compare_silver.py'),
                    str(root / f'baseline-{number:02d}/silver'), str(root / f'candidate-{number:02d}/silver'),
                    '--output', str(comparison)], check=True, stdout=log, stderr=subprocess.STDOUT)
        subprocess.run([sys.executable, str(tools / 'summarize.py'), str(root)], check=True)
    status.write_text(json.dumps({'status': 'complete', 'repetitions': args.repetitions}))


if __name__ == '__main__':
    main()
