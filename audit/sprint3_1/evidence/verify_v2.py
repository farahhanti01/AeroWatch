import json,math,csv,collections
from pathlib import Path
root=Path(__file__).resolve().parents[3]
base=root/'data/delta/exports'
def load(p):return json.loads(p.read_text(encoding='utf-8-sig'))
out=base/'operations/web_index'
manifest=load(base/'bi/cube_manifest.json');previous=load(root/'audit/sprint3/evidence/independent_validation.json')
assert manifest['baseline']==previous['baseline'] and manifest['source_counts']==previous['sources']
catalog=load(base/'operations/catalog.json');assert len(catalog['tables'])==36
weather=load(out/'metar_v2.json');stations=load(out/'weather_stations.json')
assert len(weather)==5299 and len(set(r['station_id'] for r in stations))==len(stations)
assert all(r['raw_text'] is None or isinstance(r['raw_text'],str) for r in weather)
pca={}
for name,expected in [('pca_stream.json',7),('pca_history.json',49268)]:
    d=load(out/name);assert d['rows']==expected==sum(c['count'] for c in d['clusters'])==sum(c['count'] for c in d['histogram'])
    assert all(math.isfinite(r['pc1']) and math.isfinite(r['pc2']) for r in d['sample'])
    assert 0<=sum(d['explained_variance'])<=1+1e-8
    pca[name]={k:d[k] for k in ['rows','version','table','explained_variance']};pca[name]['displayed']=len(d['sample']);pca[name]['clusters']=len(d['clusters'])
index=load(out/'historical_score_index.json');assert sum(r['count'] for r in index.values())==49268
secrets=[line.split('=',1)[1].strip().strip('"').strip("'").encode() for line in (root/'.env').read_text(encoding='utf-8-sig').splitlines() if '=' in line and 'PASSWORD' in line and len(line.split('=',1)[1])>8]
hits=[];scanned=0
for folder in [root/'web-next/.next/static',root/'web-next/app',root/'web-next/components',root/'web-next/lib']:
 for f in folder.rglob('*'):
    if f.is_file():
      scanned+=1
      if any(s in f.read_bytes() for s in secrets):hits.append(str(f.relative_to(root)))
assert not hits
result={'gold_baseline_unchanged':True,'source_counts':manifest['source_counts'],'baseline':manifest['baseline'],'catalog_tables':len(catalog['tables']),'metar_rows':len(weather),'distinct_stations':len(stations),'pca':pca,'historical_score_aircraft':len(index),'secret_scan_files':scanned,'secret_hits':hits}
print(json.dumps(result,indent=2))
