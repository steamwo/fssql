import json,os,pathlib,subprocess,time
root=pathlib.Path('/workspace/work/join-100m');python='/workspace/.fssql-dev/duckdb-venv/bin/python';env=dict(os.environ,GOMAXPROCS='1',GOGC='100',GOMEMLIMIT='off',TZ='UTC')
with (root/'sql-checks.jsonl').open('w',buffering=1) as out:
 for source in ['local','s3']:
  for case in ['inner','left']:
   for engine in ['before','after','duckdb']:
    if engine=='duckdb':cmd=[python,str(root/'duck_sample.py'),'--case',case,'--source',source]
    else:cmd=[str(root/engine),'-case',case,'-source',source]
    print('START',source,case,engine,flush=True)
    r=subprocess.run(cmd,env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=1200)
    if r.returncode:
     record={'source':source,'case':case,'engine':engine,'status':'FAIL','returncode':r.returncode,'stderr':r.stderr,'stdout':r.stdout};out.write(json.dumps(record)+'\n');print('FAIL',record,flush=True);continue
    record=json.loads(r.stdout);record['engine']=engine;record['status']='PASS';record['sampling']='single diagnostic run, not a median';out.write(json.dumps(record)+'\n');print('PASS',source,case,engine,record['seconds'],flush=True)
print('COMPLETE',flush=True)
