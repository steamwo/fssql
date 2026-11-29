import hashlib,json,pathlib,struct
import duckdb
root=pathlib.Path('/workspace/work/join-100m')
source='/workspace/fssql-data/wide-100m-v1/parquet/part-00000.parquet'
con=duckdb.connect(str(root/'seed.duckdb'),config={'threads':1,'memory_limit':'256MiB'})
extra=','.join(f'(id % {17+j})::BIGINT AS extra_{j:02d}' for j in range(60))
con.execute(f"CREATE OR REPLACE TABLE seed AS SELECT id, (id%1000)::BIGINT AS grp, (((id*48271)%1000003)::DOUBLE/16) AS value, printf('p%010d',(id*7919)%1000000) AS payload,{extra} FROM read_parquet('{source}') WHERE id<1000000 ORDER BY id")
con.execute('CREATE OR REPLACE TABLE dim AS SELECT range::BIGINT AS grp,(1+range::DOUBLE*0.5)::DOUBLE AS weight FROM range(1000)')
con.execute('CREATE OR REPLACE TABLE dim_small AS SELECT range::BIGINT AS grp FROM range(500)')
assert con.execute('SELECT count(*),min(id),max(id),sum(id) FROM seed').fetchone()==(1000000,0,999999,499999500000)
cursor=con.execute('SELECT id,grp,value,payload FROM seed ORDER BY id')
with (root/'seed.bin').open('wb',buffering=1024*1024) as out:
    while True:
        rows=cursor.fetchmany(10000)
        if not rows:break
        for identifier,grp,value,payload in rows:
            out.write(struct.pack('<qqd11s',identifier,grp,value,payload.encode('ascii')))
con.execute('CHECKPOINT');con.close()
digest=hashlib.sha256((root/'seed.bin').read_bytes()).hexdigest()
metadata={'source':source,'source_manifest_sha256':hashlib.sha256(pathlib.Path('/workspace/fssql-data/wide-100m-v1/manifest.json').read_bytes()).hexdigest(),'seed_rows':1000000,'repeat':100,'logical_rows':100000000,'column_count_duckdb':64,'record_bytes':35,'record_fields':[['id','little-endian int64'],['grp','little-endian int64'],['value','little-endian float64'],['payload','11 ASCII bytes']],'seed_sha256':digest,'id':'existing Parquet id, 0..999999','grp':'id % 1000','value':'((id * 48271) % 1000003) / 16.0','payload':"printf('p%010d', (id * 7919) % 1000000)",'weight':'1.0 + grp * 0.5','provenance':'Reconstructed report-shaped fixture from existing Parquet IDs; original benchmark seed formulas/harness were not attached.'}
(root/'fixture.json').write_text(json.dumps(metadata,indent=2)+'\n')
print(json.dumps(metadata,indent=2))
