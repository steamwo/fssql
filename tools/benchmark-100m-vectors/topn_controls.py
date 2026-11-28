import json,os,pathlib,subprocess,time
root=pathlib.Path('/workspace/work/join-100m');python='/workspace/.fssql-dev/duckdb-venv/bin/python';env=dict(os.environ,GOMAXPROCS='1',TZ='UTC',OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1')
with (root/'samples.jsonl').open('a',buffering=1) as out:
 for case in ['numeric','varchar']:
  for iteration in range(9):
   cmd=[python,str(root/'duck_sample.py'),'--case',case,'--materialized-seed'];start=time.time()
   r=subprocess.run(cmd,env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,check=True)
   record=json.loads(r.stdout);record.update({'engine':'duck-full-topn','phase':'warmup' if iteration<2 else 'measured','iteration':iteration,'sample_index':iteration-2 if iteration>=2 else iteration,'process_wall_seconds':time.time()-start,'command':cmd});out.write(json.dumps(record)+'\n');print(case,iteration+1,record['seconds'],flush=True)
config=json.loads((root/'run-config.json').read_text());config['additional_topn_control']={'engine':'duck-full-topn','method':'MATERIALIZED 1M seed CTE blocks source dynamic-filter pruning; EXPLAIN ANALYZE verifies 100M rows into TOP_N','warmups':2,'measured_samples':7,'seed_materialization_in_timed_query':True};(root/'run-config.json').write_text(json.dumps(config,indent=2)+'\n')
