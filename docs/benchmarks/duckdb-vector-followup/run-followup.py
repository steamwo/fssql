import json, os, pathlib, random, statistics, subprocess, time

root = pathlib.Path('/workspace/work/join-profile')
env = dict(os.environ, GOMAXPROCS='1', GOGC='100', GOMEMLIMIT='off', TZ='UTC')
records = []
randomizer = random.Random(81)
with (root / 'followup-samples.jsonl').open('w', buffering=1) as output:
    for source in ['local', 's3']:
        for case in ['inner', 'left']:
            for iteration in range(4):
                engines = ['pr81', 'followup', 'duckdb']
                randomizer.shuffle(engines)
                for engine in engines:
                    if engine == 'duckdb':
                        command = ['/workspace/.fssql-dev/duckdb-venv/bin/python', '/workspace/work/join-100m/duck_sample.py', '--case', case, '--source', source]
                    else:
                        binary = '/workspace/work/join-100m/after' if engine == 'pr81' else str(root / 'followup')
                        command = [binary, '-case', case, '-source', source]
                    result = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=1200)
                    if result.returncode:
                        raise RuntimeError(f'{engine}/{source}/{case}: {result.stderr} {result.stdout}')
                    record = dict(json.loads(result.stdout), engine=engine, iteration=iteration, warmup=iteration == 0, command=command)
                    records.append(record)
                    output.write(json.dumps(record) + '\n')
                    print(source, case, engine, iteration, round(record['seconds'], 3), flush=True)
summary = []
for source in ['local', 's3']:
    for case in ['inner', 'left']:
        for engine in ['pr81', 'followup', 'duckdb']:
            selected = [r for r in records if r['source'] == source and r['case'] == case and r['engine'] == engine and not r['warmup']]
            item = dict(source=source, case=case, engine=engine, measured_samples=len(selected))
            for metric in ['seconds', 'cpu_seconds', 'allocated_bytes', 'gc_cycles']:
                if all(metric in r for r in selected):
                    item[metric] = statistics.median(r[metric] for r in selected)
            summary.append(item)
(root / 'followup-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
print(json.dumps(summary, indent=2), flush=True)
