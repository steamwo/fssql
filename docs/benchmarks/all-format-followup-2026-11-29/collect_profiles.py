"""Collect candidate-only hotspot diagnostics after all formal timings finish."""
import hashlib
import json
import os
from pathlib import Path
import subprocess

root = Path('/workspace/work/all-format-perf')
engine = root / 'after'
go = '/workspace/work/join-100m/go1.23.2/bin/go'
env = dict(os.environ, GOMAXPROCS='1', GOGC='100', GOMEMLIMIT='off')
config = []
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    # 2M Parquet finishes too quickly for a useful 100Hz CPU profile.
    rows, pattern = (100000000, 'part-*') if fmt == 'parquet' else (2000000, 'part-00000')
    prefix = root / ('final-' + fmt)
    command = [str(engine), '-source', 'local', '-format', fmt, '-case', 'left', '-file-pattern', pattern, '-sql-rows', str(rows), '-profile-prefix', str(prefix)]
    print('PROFILE', fmt, rows, flush=True)
    run = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, check=True)
    result = json.loads(run.stdout)
    (root / ('final-' + fmt + '-profile-sample.json')).write_text(json.dumps(result, indent=2) + '\n')
    for kind, arguments in [
        ('cpu', [str(prefix) + '.cpu']),
        ('alloc', ['-alloc_space', '-base', str(prefix) + '.before.heap', str(prefix) + '.after.heap']),
    ]:
        report = subprocess.run([go, 'tool', 'pprof', '-top', '-nodecount=30', *arguments], text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, check=True)
        (root / ('final-' + fmt + '-' + kind + '.txt')).write_text(report.stdout)
    config.append(dict(format=fmt, rows=rows, case='left', command=command, engine_sha256=hashlib.sha256(engine.read_bytes()).hexdigest()))
(root / 'profile-config.json').write_text(json.dumps(dict(samples=config, note='Candidate-only single hotspot samples collected after formal timings. Profiler overhead affects counters and timing; not part of the A/B matrix. CPU percentages overlap between parent and child call chains.'), indent=2) + '\n')
