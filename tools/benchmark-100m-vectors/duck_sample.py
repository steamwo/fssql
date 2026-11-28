import argparse,json,pathlib,resource,time
import duckdb
p=argparse.ArgumentParser();p.add_argument('--case',required=True);p.add_argument('--source',default='operator');p.add_argument('--seed-rows',type=int,default=1000000);p.add_argument('--plan',action='store_true');p.add_argument('--force-probe',action='store_true');p.add_argument('--materialized-seed',action='store_true');a=p.parse_args()
root=pathlib.Path('/workspace/work/join-100m')
con=duckdb.connect(str(root/'seed.duckdb'),read_only=True,config={'threads':1,'memory_limit':'256MiB','temp_directory':str(root/'duck-tmp')})
if a.force_probe:con.execute("SET disabled_optimizers='join_order,build_side_probe_side'")
if a.source=='operator':
    fact=f'(SELECT s.id,s.grp,s.value,s.payload FROM seed s CROSS JOIN range(100) r WHERE s.id<{a.seed_rows})'
    sqls={'inner':f'SELECT COUNT(*),SUM(d.weight) FROM {fact} f JOIN dim d ON f.grp=d.grp','left':f'SELECT COUNT(*),COUNT(d.grp) FROM {fact} f LEFT JOIN dim_small d ON f.grp=d.grp','numeric':f'SELECT id,value FROM {fact} f ORDER BY value DESC,id ASC LIMIT 100','varchar':f'SELECT id,payload FROM {fact} f ORDER BY payload ASC,id ASC LIMIT 100'}
    sql=sqls[a.case];logical=a.seed_rows*100
    if a.materialized_seed:
        assert a.case in ['numeric','varchar']
        col='value' if a.case=='numeric' else 'payload';order='value DESC,id ASC' if a.case=='numeric' else 'payload ASC,id ASC'
        sql=f'WITH input_seed AS MATERIALIZED (SELECT id,{col} FROM seed WHERE id<{a.seed_rows}) SELECT id,{col} FROM input_seed CROSS JOIN range(100) r ORDER BY {order} LIMIT 100'
else:
    uri='/workspace/fssql-data/wide-100m-v1/parquet/part-*.parquet'
    if a.source=='s3':
        import os
        con.execute("SET extension_directory='/workspace/.fssql-dev/duckdb-extensions'");con.execute('LOAD httpfs')
        con.execute("SET s3_endpoint='127.0.0.1:19000'");con.execute('SET s3_use_ssl=false');con.execute("SET s3_url_style='path'");con.execute("SET s3_region='us-east-1'")
        con.execute('SET s3_access_key_id=?',[os.environ['FSSQL_MINIO_ACCESS_KEY']]);con.execute('SET s3_secret_access_key=?',[os.environ['FSSQL_MINIO_SECRET_KEY']])
        uri='s3://'+os.environ['FSSQL_MINIO_BUCKET']+'/wide-100m-v1/parquet/part-*.parquet'
    source=f"(SELECT id%1000 AS grp FROM read_parquet('{uri}'))"
    if a.case=='inner':sql=f'SELECT COUNT(*),SUM(d.weight) FROM {source} f JOIN dim d ON f.grp=d.grp'
    else:sql=f'SELECT COUNT(*),COUNT(d.grp) FROM {source} f LEFT JOIN dim_small d ON f.grp=d.grp'
    logical=100000000
if a.plan:
    plan=con.execute('EXPLAIN ANALYZE '+sql).fetchall()
    print('\n'.join(str(v) for row in plan for v in row));raise SystemExit(0)
cpu0=resource.getrusage(resource.RUSAGE_SELF);start=time.perf_counter();rows=con.execute(sql).fetchall();seconds=time.perf_counter()-start;cpu1=resource.getrusage(resource.RUSAGE_SELF)
result={'case':a.case,'path':'duckdb-materialized-seed' if a.materialized_seed else ('duckdb-forced-probe' if a.force_probe else 'duckdb-default'),'source':a.source,'rows':logical,'seconds':seconds,'cpu_seconds':cpu1.ru_utime+cpu1.ru_stime-cpu0.ru_utime-cpu0.ru_stime,'process_max_rss_bytes':cpu1.ru_maxrss*1024,'reference_version':duckdb.__version__,'sql':sql}
if a.case=='inner':
    assert rows==[(logical,logical*250.75)],rows
    result['sum']=rows[0][1]
elif a.case=='left':
    assert rows==[(logical,logical//2)],rows
    result['matched']=rows[0][1]
else:
    order='value DESC,id ASC' if a.case=='numeric' else 'payload ASC,id ASC'
    column='value' if a.case=='numeric' else 'payload'
    best=con.execute(f'SELECT id,{column} FROM seed WHERE id<{a.seed_rows} ORDER BY {order} LIMIT 1').fetchone()
    assert len(rows)==100 and all(row==best for row in rows),(rows[:2],best)
    result.update({'output_rows':len(rows),'top_id':best[0],'top_value' if a.case=='numeric' else 'top_payload':best[1]})
print(json.dumps(result))
