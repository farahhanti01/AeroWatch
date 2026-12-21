"""Read-only V2 export. PCA is descriptive on existing scored evaluation rows."""
from pathlib import Path
import numpy as np
from deltalake import DeltaTable
from index_data import ROOT, OUT, put
from export_delta import normalize

def project(path, features, name):
    delta=DeltaTable(str(ROOT/'data/delta'/path))
    columns=['icao24','prediction','score_atypicite']+features
    rows=delta.to_pyarrow_table(columns=columns).to_pylist()
    valid=[r for r in rows if all(r.get(f) is not None and np.isfinite(r[f]) for f in features)]
    x=np.array([[r[f] for f in features] for r in valid],dtype=float)
    mean=x.mean(axis=0);std=x.std(axis=0);std[std==0]=1
    scaled=(x-mean)/std
    _,s,v=np.linalg.svd(scaled,full_matrices=False)
    projected=scaled@v[:2].T
    variance=s*s
    clusters=[]
    for p in sorted(set(r['prediction'] for r in valid)):
        subset=[r for r in valid if r['prediction']==p]
        clusters.append({'prediction':p,'count':len(subset),'means':{f:float(np.mean([r[f] for r in subset])) for f in features},'score_mean':float(np.mean([r['score_atypicite'] for r in subset]))})
    scores=np.array([r['score_atypicite'] for r in valid]); counts,edges=np.histogram(scores,bins=12)
    # Deterministic uniform thinning from sorted physical score order, preserving all seven streaming points.
    order=sorted(range(len(valid)),key=lambda i:(valid[i]['prediction'],valid[i]['score_atypicite'],valid[i]['icao24']))
    sample=order[::max(1,int(np.ceil(len(order)/1200)))]
    points=[{'icao24':valid[i]['icao24'],'prediction':valid[i]['prediction'],'score':valid[i]['score_atypicite'],'pc1':float(projected[i,0]),'pc2':float(projected[i,1])} for i in sample]
    put(name,{'table':path,'version':delta.version(),'rows':len(valid),'features':features,'explained_variance':[float(x) for x in variance[:2]/variance.sum()],'sample':points,'clusters':clusters,'histogram':[{'interval':f'{edges[i]:.2f}–{edges[i+1]:.2f}','count':int(n)} for i,n in enumerate(counts)]})
    if name=='pca_history.json':
        by_aircraft={}
        for r in valid:
            group=by_aircraft.setdefault(r['icao24'],[])
            group.append(r)
        put('historical_score_index.json',{ident:{'count':len(group),'mean':float(np.mean([r['score_atypicite'] for r in group])),'max':float(max(r['score_atypicite'] for r in group)),'top':[{'prediction':r['prediction'],'score_atypicite':r['score_atypicite']} for r in sorted(group,key=lambda r:r['score_atypicite'],reverse=True)[:3]]} for ident,group in by_aircraft.items()})
    print(path,len(valid),len(points),len(clusters))

def main():
    stream=['vitesse_moyenne_m_s','altitude_moyenne_m','variation_altitude_m','variation_cap_deg','variation_vitesse_m_s','duree_s','distance_km']
    historic=['estimated_ground_speed_mps','bearing_sin','bearing_cos','turn_deg','estimated_acceleration_mps2','duration_s','interval_irregularity']
    project('gold/opensky_trajectory_scores',stream,'pca_stream.json')
    project('gold/historical_motion_scores',historic,'pca_history.json')
    metar=DeltaTable(str(ROOT/'data/delta/silver/metar'))
    cols=['station_id','observed_at','latitude','longitude','temp_c','wind_speed_mps','wind_dir_degrees','visibility_m','flight_category','pressure_hpa','wx_string','raw_text']
    records=[normalize(r) for r in metar.to_pyarrow_table(columns=cols).to_pylist()]
    records.sort(key=lambda r:(r['observed_at'] or '',r['station_id']),reverse=True)
    latest={}
    for r in records: latest.setdefault(r['station_id'],r)
    put('metar_v2.json',records);put('weather_stations.json',list(latest.values()))
    print('METAR',len(records),'stations',len(latest))
if __name__=='__main__':main()
