import json,os,pathlib,platform,subprocess,time,hashlib
root=pathlib.Path('/workspace/work/join-100m');python='/workspace/.fssql-dev/duckdb-venv/bin/python'
env=dict(os.environ,GOMAXPROCS='1',GOGC='100',GOMEMLIMIT='off',TZ='UTC',OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1')
config={
 'cases':['inner','left','numeric','varchar'],'warmups':2,'samples':7,'seed_rows':1000000,'repeats':100,
 'memory_budget_bytes':256*1024**2,'go':'go1.23.2','duckdb':'2.0.0',
 'before_commit':'00f4f56295a5d89619ed64eea4030cae3daa8c8b','after_commit':'0c6f45dfb2d9c102ef6fb3b0854fbf9719df4a70',
 'candidate_production_diff':'none; only benchmark source added to each checkout',
 'cpu_max':pathlib.Path('/sys/fs/cgroup/cpu.max').read_text().strip(),'memory_max':pathlib.Path('/sys/fs/cgroup/memory.max').read_text().strip(),
 'platform':platform.platform(),'cpu_model':next(v.split(':',1)[1].strip() for v in pathlib.Path('/proc/cpuinfo').read_text().splitlines() if v.startswith('model name')),
 'harness_sha256':hashlib.sha256(pathlib.Path('/workspace/fssql/tools/benchmark-100m-vectors/main.go').read_bytes()).hexdigest(),
 'binaries':{v:hashlib.sha256((root/v).read_bytes()).hexdigest() for v in ['before','after']},
 'fixture':json.loads((root/'fixture.json').read_text()),'measurement':'sequential, fresh process per warmup/sample, setup excluded, operator init/build/probe/emit/release included, RSS is process high-water including setup',
}
assert pathlib.Path('/workspace/fssql/tools/benchmark-100m-vectors/main.go').read_bytes()==pathlib.Path('/workspace/work/join-perf/baseline/tools/benchmark-100m-vectors/main.go').read_bytes()
(root/'run-config.json').write_text(json.dumps(config,indent=2)+'\n')
with (root/'samples.jsonl').open('w',buffering=1) as out:
 for case in config['cases']:
  engines=['before-materialized','after-materialized','before-stable','after-stable','duck-default','duck-forced'] if case in ['inner','left'] else ['before-materialized','after-materialized','duck-default']
  for iteration in range(9):
   phase='warmup' if iteration<2 else 'measured'
   for engine in engines:
    if engine.startswith('duck'):
     cmd=[python,str(root/'duck_sample.py'),'--case',case]
     if engine=='duck-forced':cmd+=['--force-probe']
    else:
     version,path=engine.split('-',1);cmd=[str(root/version),'-fixture',str(root/'seed.bin'),'-case',case,'-path',path]
    started=time.time()
    sample=subprocess.run(cmd,env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,timeout=1200)
    if sample.returncode:
     failure={'case':case,'engine':engine,'phase':phase,'iteration':iteration,'command':cmd,'returncode':sample.returncode,'stderr':sample.stderr,'stdout':sample.stdout}
     (root/'failure.json').write_text(json.dumps(failure,indent=2));raise RuntimeError(failure)
    record=json.loads(sample.stdout);record.update({'engine':engine,'phase':phase,'iteration':iteration,'sample_index':iteration-2 if iteration>=2 else iteration,'process_wall_seconds':time.time()-started,'command':cmd})
    out.write(json.dumps(record)+'\n')
    print(f'{case} {engine} {phase} {iteration+1}/9: {record["seconds"]:.3f}s, alloc={record.get("allocated_bytes",0)/1024**2:.3f}MiB, GC={record.get("gc_cycles","n/a")}',flush=True)
print('COMPLETE',flush=True)
