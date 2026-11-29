"""Replace the exploratory 2M cohort with fresh controls after the full matrix."""
import json
import os
from pathlib import Path
import subprocess
import sys

root = Path('/workspace/work/all-format-perf')
archive = root / 'superseded-2m-controls.jsonl'
assert not archive.exists(), 'controls were already restarted'
samples = root / 'samples.jsonl'
records = [json.loads(line) for line in samples.read_text().splitlines()]
assert len(records) == 144, 'finish the original matrix first'
small = [r for r in records if r['phase'] == '2m']
full = [r for r in records if r['phase'] == '100m']
assert len(small) == 96 and len(full) == 48
archive.write_text(''.join(json.dumps(r) + '\n' for r in small))
samples.write_text(''.join(json.dumps(r) + '\n' for r in full))
config_path = root / 'config.json'
config = json.loads(config_path.read_text())
config['measurement']['2m']['cohort'] = 'All 96 controls rerun together after the full-scale matrix, using final engine and reference options. The exploratory controls are preserved separately without selecting outliers.'
config['measurement']['100m']['cohort'] = 'Completed full-scale samples retained across resumptions. Candidate is ed46e88; reference uses final explicit-schema/CSV-buffer settings. All records use fresh processes and run serially.'
config_path.write_text(json.dumps(config, indent=2) + '\n')
subprocess.run([sys.executable, str(root / 'run.py')], env=dict(os.environ), check=True)
