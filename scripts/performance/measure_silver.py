"""Measure an isolated Silver build on the Spark VM, retaining plans and task logs."""

import argparse
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import time

from measure_gold import memory_sample


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--revision', required=True)
    parser.add_argument('--dates', nargs='+', required=True)
    parser.add_argument('--driver-memory', default='2g')
    parser.add_argument('--staging-runs-dir', default='/srv/dat535/data/staging/netex/kol/runs')
    parser.add_argument('--siri-et-dir', default='/srv/dat535/data/bronze/siri_et/kol')
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    events = output / 'spark-events'
    events.mkdir()
    # Both variants receive identical plan/timing instrumentation. The source copies stay frozen.
    launcher = output / 'launch_silver.py'
    launcher.write_text('''import json, os, time
from pathlib import Path
import pipeline.Silver.build_silver as build
root = Path(os.environ['DAT535_MEASUREMENT_DIR'])
original = build._write_and_read_table
def measured(spark, tmp_dir, name, df, **kwargs):
    (root / (name + '-plan.txt')).write_text(df._jdf.queryExecution().toString())
    start = time.monotonic()
    result = original(spark, tmp_dir, name, df, **kwargs)
    with (root / 'table-timings.jsonl').open('a') as handle:
        handle.write(json.dumps({'table': name, 'seconds': time.monotonic()-start,
                                 'rows': result[1]}) + '\\n')
    return result
build._write_and_read_table = measured
raise SystemExit(build.main())
''')
    digest, runtime_digest = hashlib.sha256(), hashlib.sha256()
    for path in sorted((source / 'src/pipeline/Silver').glob('*.py')):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
        if not path.name.startswith('._'):
            runtime_digest.update(path.name.encode())
            runtime_digest.update(path.read_bytes())
    command = ['/usr/bin/time', '-v', '-o', str(output / 'time.txt'),
        '/home/ubuntu/spark-env/bin/spark-submit', '--master', 'local[1]',
        '--driver-memory', args.driver_memory,
        '--conf', 'spark.sql.autoBroadcastJoinThreshold=-1',
        '--conf', 'spark.sql.inMemoryColumnarStorage.batchSize=1',
        '--conf', 'spark.sql.files.maxPartitionBytes=16777216',
        '--conf', 'spark.sql.adaptive.coalescePartitions.enabled=false',
        '--conf', 'spark.eventLog.enabled=true', '--conf', 'spark.eventLog.compress=false',
        '--conf', 'spark.eventLog.rolling.enabled=false',
        '--conf', f'spark.eventLog.dir={events.as_uri()}', str(launcher),
        '--dates', ','.join(args.dates), '--shuffle-partitions', '4',
        '--staging-runs-dir', args.staging_runs_dir, '--siri-et-dir', args.siri_et_dir,
        '--output-dir', str(output / 'silver')]
    env = dict(os.environ, JAVA_HOME='/home/ubuntu/dat535-runtime/java17/jdk-17.0.21+9-jre',
               PYTHONPATH=str(source / 'src'), PYSPARK_PYTHON='/home/ubuntu/spark-env/bin/python',
               PYTHONDONTWRITEBYTECODE='1', DAT535_MEASUREMENT_DIR=str(output))
    for key in ('SPARK_HOME', 'PYSPARK_DRIVER_PYTHON', 'PYSPARK_DRIVER_PYTHON_OPTS'):
        env.pop(key, None)
    report = dict(status='running', revision=args.revision, silver_code_sha256=digest.hexdigest(),
                  runtime_silver_code_sha256=runtime_digest.hexdigest(),
                  dates=args.dates, command=command, platform=platform.platform(),
                  python=platform.python_version(), pyspark=importlib.metadata.version('pyspark'),
                  started_at_utc=datetime.now(timezone.utc).isoformat(),
                  rss_definition='Sampled sum of process-group RSS; shared pages may count more than once.')
    report_path = output / 'measurement.json'
    report_path.write_text(json.dumps(report, indent=2))
    start, peak = time.monotonic(), 0
    with (output / 'console.log').open('w') as log, (output / 'memory.csv').open('w') as samples:
        samples.write('elapsed_sec,process_group_rss_kib,process_count,host_available_kib\n')
        process = subprocess.Popen(command, cwd=source, env=env, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        while process.poll() is None:
            rss, count, available = memory_sample(process.pid)
            peak = max(peak, rss)
            samples.write(f'{time.monotonic()-start:.3f},{rss},{count},{available}\n')
            samples.flush()
            time.sleep(1)
        code = process.wait()
    report.update(status='complete' if code == 0 else 'failed', returncode=code,
                  elapsed_sec=round(time.monotonic()-start, 3), sampled_peak_process_group_rss_kib=peak)
    manifest = output / 'silver/silver_manifest.json'
    if manifest.is_file():
        silver = json.loads(manifest.read_text())
        report.update(gate_status=silver['gate_status'], table_rows=silver['output_table_rows'],
                      input_selection=silver['input_selection'])
    report_path.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2), flush=True)
    raise SystemExit(code)


if __name__ == '__main__':
    main()
