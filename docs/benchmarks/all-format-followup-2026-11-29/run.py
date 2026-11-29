import hashlib, json, os, pathlib, random, statistics, subprocess, time

root = pathlib.Path('/workspace/work/all-format-perf')
env = dict(os.environ, GOMAXPROCS='1', GOGC='100', GOMEMLIMIT='off', TZ='UTC')
python = '/workspace/.fssql-dev/duckdb-venv/bin/python'
duck = '/workspace/fssql/tools/benchmark-100m-vectors/duck_files.py'
rng = random.Random(81)
records = [json.loads(line) for line in (root/'samples.jsonl').read_text().splitlines()] if (root/'samples.jsonl').exists() else []
completed = {(r['phase'],r['format'],r['source'],r['case'],r['engine'],r['iteration']) for r in records if r.get('status') in ('PASS','FAIL')}
with (root/'samples.jsonl').open('a', buffering=1) as output:
    # Repeated 2M controls cover variance without substituting for the full
    # physical 100M input. Every timed sample is an independent process.
    for phase, pattern, rows, iterations, sources in [
        ('2m', 'part-00000', 2000000, range(4), ['local']),
        ('100m', 'part-*', 100000000, range(1), ['local','s3']),
    ]:
        for fmt in ['parquet','csv','json','ndjson']:
            for source in sources:
                for case in ['inner','left']:
                    for iteration in iterations:
                        engines = ['before','after','duckdb']
                        rng.shuffle(engines)
                        for engine in engines:
                            if (phase,fmt,source,case,engine,iteration) in completed:continue
                            common = ['-format',fmt,'-source',source,'-case',case,'-file-pattern',pattern,'-sql-rows',str(rows)]
                            if engine == 'duckdb':
                                command = [python, duck] + ['--'+s[1:] if s.startswith('-') else s for s in common]
                            else:
                                command = [str(root/engine)] + common
                            warmup = phase == '2m' and iteration == 0
                            print('START',phase,fmt,source,case,engine,iteration,flush=True)
                            start = time.time()
                            run = subprocess.run(command,env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=1800)
                            if run.returncode:
                                error = {'phase':phase,'format':fmt,'source':source,'case':case,'engine':engine,'iteration':iteration,'error':run.stderr,'stdout':run.stdout,'status':'FAIL','command':command,'warmup':warmup,'elapsed_seconds':time.time()-start}
                                output.write(json.dumps(error)+'\n')
                                if engine == 'before':
                                    print('BASELINE FAIL',phase,fmt,source,case,run.stderr.strip(),flush=True)
                                    continue
                                raise RuntimeError(error)
                            record = dict(json.loads(run.stdout),phase=phase,engine=engine,iteration=iteration,warmup=warmup,status='PASS',command=command,started_at_unix=start)
                            records.append(record)
                            output.write(json.dumps(record)+'\n')
                            print('PASS',phase,fmt,source,case,engine,iteration,round(record['seconds'],3),flush=True)
summary=[]
for phase in ['2m','100m']:
    for fmt in ['parquet','csv','json','ndjson']:
        for source in ['local','s3']:
            for case in ['inner','left']:
                for engine in ['before','after','duckdb']:
                    group=[r for r in records if r.get('status')=='PASS' and not r['warmup'] and all(r[k]==v for k,v in [('phase',phase),('format',fmt),('source',source),('case',case),('engine',engine)])]
                    if not group:continue
                    item=dict(phase=phase,format=fmt,source=source,case=case,engine=engine,measured_samples=len(group))
                    for metric in ['seconds','cpu_seconds','allocated_bytes','gc_cycles']:
                        if all(metric in r for r in group):item[metric]=statistics.median(r[metric] for r in group)
                    values=[r['seconds'] for r in group];item['min_seconds']=min(values);item['max_seconds']=max(values)
                    summary.append(item)
(root/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print('ALL COMPLETE',len(records),flush=True)
