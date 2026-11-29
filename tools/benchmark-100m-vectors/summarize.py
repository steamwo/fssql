import json,pathlib,statistics,collections
root=pathlib.Path('/workspace/work/join-100m')
records=[json.loads(v) for v in (root/'samples.jsonl').read_text().splitlines()]
summary={}
for case in ['inner','left','numeric','varchar']:
 engines=sorted({r['engine'] for r in records if r['case']==case})
 for engine in engines:
  samples=[r for r in records if r['case']==case and r['engine']==engine and r['phase']=='measured']
  if not samples:continue
  seconds=[r['seconds'] for r in samples];median=statistics.median(seconds)
  item={'count':len(samples),'median_seconds':median,'mad_seconds':statistics.median(abs(s-median) for s in seconds),'min_seconds':min(seconds),'max_seconds':max(seconds)}
  for metric in ['allocated_bytes','gc_cycles','gc_pause_ns','cpu_seconds','process_max_rss_bytes','rss_end_bytes','managed_peak_bytes','managed_after_bytes','heap_before_bytes','heap_after_bytes']:
   values=[r[metric] for r in samples if metric in r]
   if values:item['median_'+metric]=statistics.median(values)
  for r in samples:
   assert r['rows']==100000000
   if case=='inner':assert r['sum']==25075000000
   elif case=='left':assert r['matched']==50000000
   else:assert r['output_rows']==100
   if 'managed_after_bytes' in r:assert r['managed_after_bytes']==0
  if case in ['numeric','varchar']:
   key='top_value' if case=='numeric' else 'top_payload'
   pairs={(r.get('top_id',0),r[key]) for r in samples}
   assert len(pairs)==1
   item['validated_top_tuple']=list(next(iter(pairs)))
  summary[case+'/'+engine]=item
(root/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
for case in ['inner','left','numeric','varchar']:
 for engine in ['before-materialized','after-materialized','before-stable','after-stable','duck-default','duck-forced','duck-full-topn']:
  key=case+'/'+engine
  if key in summary:
   s=summary[key];print(case,engine,s['count'],f"{s['median_seconds']:.6f}s",'MAD',f"{s['mad_seconds']:.6f}s",'alloc MiB',f"{s.get('median_allocated_bytes',0)/2**20:.6f}", 'GC',s.get('median_gc_cycles','n/a'))
