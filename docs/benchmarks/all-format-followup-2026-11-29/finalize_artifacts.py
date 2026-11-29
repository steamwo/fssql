"""Publish only a completed, validated benchmark matrix and its provenance."""
import hashlib
import json
import os
from pathlib import Path
import shutil

root = Path('/workspace/work/all-format-perf')
repo = Path('/workspace/fssql')
out = repo / 'docs/benchmarks/all-format-followup-2026-11-29'
validation = json.loads((root / 'validation.json').read_text())
assert validation['records'] == 144 and validation['passed_records'] == 142
assert validation['candidate_passed'] == validation['candidate_records'] == 48
files = [
    'config.json', 'samples.jsonl', 'summary.json', 'validation.json',
    's3-verification.json', 'run.py', 'rerun_controls.py',
    'summarize_all_formats.py', 'render_results.py', 'render_pr.py', 'collect_profiles.py',
    'finalize_artifacts.py', 'profile-config.json',
    'superseded-scan-only-after.jsonl', 'superseded-reference-options.jsonl',
    'superseded-2m-controls.jsonl', 'superseded-interrupted-group.jsonl',
    'calibration-errors.jsonl', 'baseline-range-regression.log',
    'tests.log', 'race.log', 'tests-final.log', 'range-race.log', 'duckdb-final.log',
    'restored-matrix.log', 'controls-final.log', 'profiles-final.log',
]
for fmt in ['parquet', 'csv', 'json', 'ndjson']:
    files += [f'final-{fmt}-cpu.txt', f'final-{fmt}-alloc.txt', f'final-{fmt}-profile-sample.json']
credentials = [os.environ[key].encode() for key in ['FSSQL_MINIO_ACCESS_KEY', 'FSSQL_MINIO_SECRET_KEY'] if len(os.environ.get(key, '')) > 4]
assert len(credentials) == 2, 'source the existing S3 environment before checking artifacts'
for filename in files:
    source = root / filename
    data = source.read_bytes()
    data.decode('utf-8')
    assert all(value not in data for value in credentials), 'credential found in artifact'
    if filename.endswith('.json'):
        json.loads(data)
    elif filename.endswith('.jsonl'):
        for line in data.splitlines():
            json.loads(line)
    shutil.copyfile(source, out / filename)

report = repo / 'docs/all-format-scan-join-followup.md'
text = report.read_text()
intro, verification = text.split('## 验证\n', 1)
intro = intro.split('## 最终 2M 控制组', 1)[0]
results = (root / 'results.md').read_text()
profiles = (root / 'profile-analysis.md').read_text()
report.write_text(intro.rstrip() + '\n\n' + results.rstrip() + '\n\n' + profiles.rstrip() + '\n\n## 验证\n' + verification)

inventory = []
for file in sorted(out.iterdir()):
    if file.name == 'artifact-sha256.json':
        continue
    data = file.read_bytes()
    assert all(value not in data for value in credentials), 'credential found in artifact'
    inventory.append(dict(file=file.name, bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
(out / 'artifact-sha256.json').write_text(json.dumps(inventory, indent=2) + '\n')
print('published', len(inventory), 'evidence files')
