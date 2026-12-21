"use client";

import {useCallback,useEffect,useMemo,useState} from "react";
import Link from "next/link";
import dynamic from "next/dynamic";
import {ResponsiveContainer,ScatterChart,Scatter,Cell,XAxis,YAxis,CartesianGrid,Tooltip,BarChart,Bar} from "recharts";
import {href,useContextParams} from "@/lib/navigation";
import {SegmentMap} from "./geospatial-explorer";
import type {Overlay} from "./traffic-map";
const MapView=dynamic(()=>import("./traffic-map"),{ssr:false,loading:()=> <div className="map">Chargement…</div>});
type Source="historique"|"flux";
type Row=Record<string,any>;
type Contribution={key:string;label:string;unit:string;raw:number;mean:number;std:number;standardized:number;centroid:number;difference:number;square:number;percentage:number};
type Calculation={cluster:number;nearest:number;distance:number;squared_distance:number;distances:Record<string,number>;contributions:Contribution[];recorded_score?:number;absolute_error?:number;matches?:boolean};
type Model={source:Source;run_id:string;experiment:string;version:number;table:string;features:string[];mean:number[];std:number[];centers:Record<string,number[]>;params:Row;run_params:Row;summary:Row;projection:Row;scored_count:number};
type Segment={id:string;source:Source;icao24:string;prediction:number;score_atypicite:number;segment_start:number;segment_end:number;start_utc:string;end_utc:string;feature_id?:string;latitude:number|null;longitude:number|null;has_track:boolean;observation_id?:string|null};
type Evidence={segment:Segment;actual:Calculation;simulation?:Calculation;features:string[];run_id:string;version:number;alerts:Row[];observed_positions:number};
const colors=["#426B5B","#765E86","#855E20","#B54E58"];
const format=(v:any,d=3)=>v==null?"Indisponible":typeof v==="number"?v.toLocaleString("fr-FR",{maximumFractionDigits:d}):String(v);
const sourceLabel=(s:Source)=>s==="historique"?"Historique · 2019":"Streaming · 2026";
const validSource=(s:unknown):s is Source=>s==="historique"||s==="flux";
async function api<T>(body:Row,signal?:AbortSignal,retries=2):Promise<T>{
 const r=await fetch("/api/ml",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body),signal});
 if(r.status===429&&retries>0){await new Promise(resolve=>setTimeout(resolve,800));if(signal?.aborted)throw Error("Requête annulée.");return api<T>(body,signal,retries-1)}
 const d=await r.json();if(!r.ok)throw Error(d.error??"Données ML indisponibles.");return d;
}
function useML<T>(body:Row|null){
 const [data,setData]=useState<T|null>(null),[error,setError]=useState(""),[loading,setLoading]=useState(false);
 const key=body?JSON.stringify(body):"";
 useEffect(()=>{setData(null);setError("");if(!key){setLoading(false);return;}const controller=new AbortController();setLoading(true);api<T>(JSON.parse(key),controller.signal).then(v=>{if(!controller.signal.aborted)setData(v)}).catch(e=>{if(!controller.signal.aborted)setError(e.message)}).finally(()=>{if(!controller.signal.aborted)setLoading(false)});return()=>controller.abort()},[key]);
 return {data,error,loading};
}
function Panel({title,subtitle,children}:{title:string;subtitle?:string;children:React.ReactNode}){return <section className="panel"><div className="panel-heading"><h2>{title}</h2>{subtitle&&<span>{subtitle}</span>}</div>{children}</section>}
function KPIs({items}:{items:[string,unknown,string][]}){return <div className="ml-kpis">{items.map(([label,value,note])=><article key={label}><small>{label}</small><strong>{format(value)}</strong><span>{note}</span></article>)}</div>}
function Status({loading,error}:{loading:boolean;error:string}){return error?<p className="empty error" role="alert">{error}</p>:loading?<p className="empty">Lecture des données et artefacts validés…</p>:null}
function contextFor(s:Segment){return {icao24:s.icao24,source:s.source,date:s.end_utc.slice(0,10),segment_id:s.id,timestamp:String(s.segment_end),segment_start:String(s.segment_start),segment_end:String(s.segment_end),observation_id:s.observation_id??""}}
function SegmentLinks({segment}:{segment:Segment}){const c=contextFor(segment);return <div className="context-actions">{segment.has_track?<><Link className="button" href={href("/replay",c)}>Rejouer le segment</Link><Link className="button" href={href("/aircraft",c)}>Aircraft Intelligence</Link></>:<span className="muted">Trajectoire indisponible dans l’index.</span>}{segment.latitude!=null&&segment.longitude!=null&&<Link className="button" href={href("/live",{...c,geoSource:segment.source,geoStart:c.date,geoEnd:c.date,geoIcao:segment.icao24,radarSearch:segment.icao24})}>Radar · positions du jour</Link>}</div>}
function Performance({model:m}:{model:Model}){
 const s=m.summary,h=m.source==="historique",splits=s.splits??{};
 const params=m.run_params,p=m.params,clusters=m.projection.clusters??[];
 const train=h?splits.train:s.train,test=h?splits.test:s.test;
 const countFor=(i:number)=>clusters.find((c:Row)=>c.prediction===i)?.count??0;
 return <Panel title={"K-means · "+sourceLabel(m.source)} subtitle={"Gold v"+m.version+" · "+m.table}>
 <KPIs items={h?[["Train",train,"Segments"],["Validation",splits.validation,"Segments"],["Test",test,"Segments"],["K",p.k,"Clusters"]]:[["Train",train,"Segments"],["Test",test,"Segments"],["K",p.k,"Clusters"]]}/>
 <dl><div><dt>Silhouette entraînement</dt><dd>{format(h?s.train_silhouette:s.train_silhouettes?.[p.k],4)}</dd></div><div><dt>Silhouette test</dt><dd>{format(s.test_silhouette,4)}{!h&&s.test_silhouette==null?" · un seul cluster évalué":""}</dd></div>{h&&<div><dt>ARI validation (seed alternatif)</dt><dd>{format(s.validation_seed_ari,4)}</dd></div>}<div><dt>Distance</dt><dd>Euclidienne · StandardScaler (mean/std)</dd></div><div><dt>Seed / iterations max</dt><dd>{p.seed} / {p.maxIter}</dd></div><div><dt>Modèle rechargé</dt><dd>{s.reload_equal?"Résultats identiques (preuve archivée)":"Indisponible"}</dd></div></dl>
 <h3>Partition temporelle</h3>{h?<p className="muted">Train avant {params.train_before} ; validation avant {params.validation_before} ; test à partir du {params.validation_before}. Segments traversant les frontières exclus. Vitesse sol géodésique estimée.</p>:<p className="muted">Frontière {params.cutoff_epoch?new Date(Number(params.cutoff_epoch)*1000).toISOString():"indisponible"}. {s.complete} segments complets ; {s.complete-train-test} traversant la frontière exclus. Test de sept segments, un seul cluster observé : évaluation statistique limitée.</p>}
 <h3>Configurations évaluées</h3><div className="table-scroll"><table><thead><tr><th>K</th><th>Silhouette {h?"validation":"train"}</th></tr></thead><tbody>{Object.entries(h?s.validation_silhouettes??{}:s.train_silhouettes??{}).map(([k,v])=><tr key={k}><td>{k}{Number(k)===p.k?" · retenu":""}</td><td>{format(v,4)}</td></tr>)}</tbody></table></div>{h&&<p className="muted">Distances test P50/P95/P99 : {format(s.test_distance_quantiles?.p50)} / {format(s.test_distance_quantiles?.p95)} / {format(s.test_distance_quantiles?.p99)} · couverture du test éligible {format(100*s.coverage_of_eligible_test,1)} % · {format(s.test_unseen_aircraft_segments,0)} segments d’appareils absents du train.</p>}<h3>Distribution sur le test</h3><div className="ml-distribution">{Object.keys(m.centers).map(k=><div key={k}><span>Cluster {k}</span><progress value={countFor(Number(k))} max={m.scored_count||1} style={{accentColor:colors[Number(k)%4]}}/><strong>{format(countFor(Number(k)),0)}</strong></div>)}</div>
 <p className="muted">Scores d’atypicité = distance au centroïde dans l’espace standardisé. Aucun diagnostic de sécurité aérienne.</p><a href={"http://localhost:5000/#/experiments/"+m.experiment+"/runs/"+m.run_id} target="_blank" rel="noreferrer">MLflow · run {m.run_id.slice(0,12)}…</a>
 </Panel>
}
function ClusterExplorer({model:m,select}:{model:Model;select:(source:Source,id:string)=>void}){
 const [hidden,setHidden]=useState<number[]>([]),[term,setTerm]=useState(""),[minimum,setMinimum]=useState(""),[zoom,setZoom]=useState(1),[chosen,setChosen]=useState<Row|null>(null);
 const p=m.projection;
 const sample:Row[]=useMemo(()=>(p.sample??[]).filter((r:Row)=>!hidden.includes(r.prediction)&&(!term||r.icao24.includes(term.toLowerCase()))&&(!minimum||r.score>=Number(minimum))),[p.sample,hidden,term,minimum]);
 const domain=(field:string):[number,number]=>{const values=sample.map(r=>Number(r[field]));if(!values.length)return [-1,1];const a=Math.min(...values),b=Math.max(...values),center=chosen&&zoom>1?Number(chosen[field]):(a+b)/2,width=Math.max((b-a)*.58,.5)/zoom;return [center-width,center+width]};
 const clusters:Row[]=p.clusters??[];
 return <Panel title={"Projection PCA · "+sourceLabel(m.source)} subtitle="PCA descriptive · scores Gold existants">
 <p className="muted">{format(p.rows,0)} segments évalués · {p.sample.length} points échantillonnés · variance PC1 {format(100*p.explained_variance[0],1)} % · PC2 {format(100*p.explained_variance[1],1)} %.</p>
 <div className="ml-filters"><label>ICAO24<input aria-label={"Filtre PCA "+m.source} value={term} onChange={e=>{setTerm(e.target.value);setChosen(null)}}/></label><label>Score min<input type="number" min="0" step=".1" value={minimum} onChange={e=>{setMinimum(e.target.value);setChosen(null)}}/></label><label>Zoom<select aria-label={"Zoom PCA "+m.source} value={zoom} onChange={e=>setZoom(Number(e.target.value))}>{[1,2,4,8].map(v=><option key={v} value={v}>×{v}</option>)}</select></label><button onClick={()=>{setZoom(1);setChosen(null)}}>Recentrer PCA</button></div>
 <div className="cluster-legend">{Object.keys(m.centers).map(k=>{const n=Number(k);return <button key={k} className="badge" aria-pressed={!hidden.includes(n)} onClick={()=>{setHidden(v=>v.includes(n)?v.filter(i=>i!==n):[...v,n]);setChosen(null)}} style={{color:colors[n%4]}}>Cluster {k} · {format(clusters.find(r=>r.prediction===n)?.count??0,0)}</button>})}</div>
 {sample.length?<div className="chart tall"><ResponsiveContainer width="100%" height="100%"><ScatterChart><CartesianGrid stroke="var(--line)"/><XAxis dataKey="pc1" type="number" name="PC1" domain={domain("pc1")} allowDataOverflow tickFormatter={v=>format(v,2)} tick={{fontSize:10}}/><YAxis dataKey="pc2" type="number" name="PC2" domain={domain("pc2")} allowDataOverflow tickFormatter={v=>format(v,2)} tick={{fontSize:10}} width={52}/><Tooltip cursor={{strokeDasharray:"3 3"}} content={({active,payload})=>{const row=payload?.[0]?.payload;if(!active||!row)return null;return <div className="ml-pca-tooltip"><strong>{row.icao24}</strong><div>Cluster {row.prediction} · score {format(row.score,5)}</div><div>PC1 {format(row.pc1,3)} · PC2 {format(row.pc2,3)}</div></div>}}/><Scatter data={sample} isAnimationActive={false} fill={colors[0]} onClick={v=>{if(v.payload)setChosen(v.payload)}}>{sample.map((r,i)=><Cell key={r.id??i} fill={colors[r.prediction%4]} stroke={chosen?.id&&chosen.id===r.id?"#202B27":undefined} strokeWidth={chosen?.id&&chosen.id===r.id?3:0}/>)}</Scatter></ScatterChart></ResponsiveContainer></div>:<p className="empty">Aucun point dans cette sélection.</p>}
 {chosen&&<div className="geo-selection"><strong>{chosen.icao24} · cluster {chosen.prediction} · score {format(chosen.score)}</strong>{chosen.id?<button onClick={()=>select(m.source,chosen.id)}>Expliquer ce segment</button>:<span className="muted">Identifiant exact indisponible.</span>}</div>}
 <h3>Distribution des distances au centre</h3><div className="chart"><ResponsiveContainer width="100%" height="100%"><BarChart data={p.histogram}><CartesianGrid stroke="var(--line)" vertical={false}/><XAxis dataKey="interval" tick={{fontSize:10}} minTickGap={15}/><YAxis/><Tooltip contentStyle={{background:"var(--surface)"}}/><Bar dataKey="count" name="Segments" fill={colors[0]}/></BarChart></ResponsiveContainer></div>
 <h3>Profils moyens du test par cluster</h3><div className="table-scroll cluster-profiles ml-profiles"><table><thead><tr><th>Variable</th>{clusters.map(r=><th key={r.prediction}>C{r.prediction} · n={r.count}</th>)}</tr></thead><tbody>{m.features.map(k=><tr key={k}><td>{k.replaceAll("_"," ")}</td>{clusters.map(r=><td key={r.prediction}>{format(r.means[k])}</td>)}</tr>)}<tr><td>Score moyen</td>{clusters.map(r=><td key={r.prediction}>{format(r.score_mean)}</td>)}</tr></tbody></table></div>
 <p className="muted">La PCA descriptive n’utilise pas les échelles du modèle entraîné. Le zoom ne change ni les coordonnées PCA ni les scores.</p>
 </Panel>
}
type Filter={model:Source;cluster:string;icao24:string;start:string;end:string;minScore:string;maxScore:string};
function Investigation({initialModel,initialId,select}:{initialModel:Source;initialId:string;select:(source:Source,id:string)=>void}){
 const {params,update}=useContextParams();
 const initial:Filter={model:initialModel,cluster:params.get("mlCluster")??"",icao24:params.has("mlPage")?params.get("mlIcao")??"":params.get("mlIcao")??initialId,start:params.get("mlStart")??"",end:params.get("mlEnd")??"",minScore:params.get("mlMin")??"",maxScore:params.get("mlMax")??""};
 const [filter,setFilter]=useState(initial),[applied,setApplied]=useState(initial),[page,setPage]=useState(Number(params.get("mlPage")??1)),[picked,setPicked]=useState("");
 const apply=(next:Filter)=>{setApplied(next);setPage(1);setPicked("");update({mlModel:next.model,mlCluster:next.cluster,mlIcao:next.icao24,mlStart:next.start,mlEnd:next.end,mlMin:next.minScore,mlMax:next.maxScore,mlPage:"1"})};
 const changePage=(value:number)=>{setPage(value);setPicked("");update({mlPage:String(value)})};
 const q={action:"list",model:applied.model,cluster:applied.cluster===""?undefined:Number(applied.cluster),icao24:applied.icao24||undefined,start:applied.start||undefined,end:applied.end||undefined,minScore:applied.minScore===""?undefined:Number(applied.minScore),maxScore:applied.maxScore===""?undefined:Number(applied.maxScore),page,limit:20};
 const state=useML<{items:Segment[];total:number;version:number}>(q);
 const rows=state.data?.items??[];
 const overlays:Overlay[]=rows.filter(r=>r.latitude!=null&&r.longitude!=null).map(r=>({latitude:r.latitude!,longitude:r.longitude!,label:r.icao24+" · score "+format(r.score_atypicite),detail:r.end_utc,kind:"ml",id:r.id,source:r.source,score:r.score_atypicite}));
 const current=rows.find(r=>r.id===picked);
 function exportCsv(){
  const header=["segment_id","source","icao24","cluster","score","debut_utc","fin_utc","latitude","longitude"];
  const quote=(v:unknown)=>'"'+String(v??"").replaceAll('"','""')+'"';
  const csv=[header.join(","),...rows.map(r=>[r.id,r.source,r.icao24,r.prediction,r.score_atypicite,r.start_utc,r.end_utc,r.latitude,r.longitude].map(quote).join(","))].join("\r\n");
  const object=URL.createObjectURL(new Blob([csv],{type:"text/csv;charset=utf-8"}));const a=document.createElement("a");a.href=object;a.download="aerowatch-segments-page-"+page+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(object),1000);
 }
 return <Panel title="Anomaly Investigation Center" subtitle="Classement réel · score décroissant · Gold">
 <div className="ml-filters"><label>Modèle<select aria-label="Modèle investigation" value={filter.model} onChange={e=>setFilter(v=>({...v,model:e.target.value as Source,cluster:""}))}><option value="historique">Historique</option><option value="flux">Streaming</option></select></label><label>Cluster<select aria-label="Cluster investigation" value={filter.cluster} onChange={e=>setFilter(v=>({...v,cluster:e.target.value}))}><option value="">Tous</option>{Array.from({length:filter.model==="flux"?2:4},(_,i)=><option key={i}>{i}</option>)}</select></label><label>ICAO24<input aria-label="ICAO24 investigation" value={filter.icao24} onChange={e=>setFilter(v=>({...v,icao24:e.target.value.toLowerCase()}))}/></label><label>Début UTC<input type="date" aria-label="Début investigation" value={filter.start} onChange={e=>setFilter(v=>({...v,start:e.target.value}))}/></label><label>Fin UTC<input type="date" aria-label="Fin investigation" value={filter.end} onChange={e=>setFilter(v=>({...v,end:e.target.value}))}/></label><label>Score min<input type="number" min="0" step=".1" aria-label="Score min investigation" value={filter.minScore} onChange={e=>setFilter(v=>({...v,minScore:e.target.value}))}/></label><label>Score max<input type="number" min="0" step=".1" aria-label="Score max investigation" value={filter.maxScore} onChange={e=>setFilter(v=>({...v,maxScore:e.target.value}))}/></label><button onClick={()=>apply(filter)}>Appliquer les filtres</button><button onClick={()=>{const reset:Filter={model:filter.model,cluster:"",icao24:"",start:"",end:"",minScore:"",maxScore:""};setFilter(reset);apply(reset)}}>Réinitialiser</button></div>
 <Status {...state}/>{state.data&&<><div className="map-toolbar"><span>{format(state.data.total,0)} segments correspondants · Gold v{state.data.version}</span><button disabled={!rows.length} onClick={exportCsv}>Exporter CSV · page affichée</button></div>
 <div className="table-scroll"><table className="ml-ranking"><thead><tr><th>Rang filtré</th><th>ICAO24</th><th>Fin UTC</th><th>Cluster</th><th>Distance</th><th>Localisation</th><th>Investigation</th></tr></thead><tbody>{rows.map((r,i)=><tr key={r.id} className={picked===r.id?"selected":""} onClick={()=>setPicked(r.id)}><td>{(page-1)*20+i+1}</td><td>{r.icao24}</td><td>{r.end_utc}</td><td>{r.prediction}</td><td>{format(r.score_atypicite,5)}</td><td>{r.latitude!=null&&r.longitude!=null?"Position de fin":"Indisponible"}</td><td><button onClick={()=>select(r.source,r.id)}>Expliquer</button></td></tr>)}</tbody></table></div>
 {!rows.length&&<p className="empty">Aucun segment correspondant aux filtres.</p>}
 <div className="pagination"><button disabled={page<=1} onClick={()=>changePage(page-1)}>Précédent</button><span>{page} / {Math.max(1,Math.ceil(state.data.total/20))}</span><button disabled={page*20>=state.data.total} onClick={()=>changePage(page+1)}>Suivant</button></div>
 {overlays.length>0&&<><MapView points={[]} events={overlays} onEventSelect={setPicked}/><p className="muted">Carte des positions de fin de la page affichée, lorsque disponibles.</p></>}
 {current&&<div className="geo-selection"><strong>{current.icao24} · {format(current.score_atypicite,5)}</strong><button onClick={()=>select(current.source,current.id)}>Expliquer ce segment</button><SegmentLinks segment={current}/></div>}</>}
 </Panel>
}
function ContributionChart({calculation}:{calculation:Calculation}){
 const rows=[...calculation.contributions].sort((a,b)=>b.square-a.square);
 return <div className="ml-contributions"><ResponsiveContainer width="100%" height={Math.max(280,rows.length*36)}><BarChart data={rows} layout="vertical" margin={{left:8,right:35}}><CartesianGrid stroke="var(--line)" horizontal={false}/><XAxis type="number" domain={[0,100]} unit=" %"/><YAxis type="category" dataKey="label" width={165} tick={{fontSize:11}}/><Tooltip formatter={v=>[format(v,3)+" %","Part de la distance²"]} contentStyle={{background:"var(--surface)"}}/><Bar dataKey="percentage" fill="var(--primary)" radius={[0,4,4,0]}/></BarChart></ResponsiveContainer></div>
}
function ContributionTable({c}:{c:Calculation}){
 return <div className="table-scroll"><table><thead><tr><th>Variable</th><th>Valeur</th><th>Moyenne train</th><th>Écart-type train</th><th>Standardisée</th><th>Centroïde</th><th>Écart signé</th><th>Écart²</th><th>Contribution %</th></tr></thead><tbody>{c.contributions.map(r=><tr key={r.key}><td>{r.label} ({r.unit})</td><td>{format(r.raw,6)}</td><td>{format(r.mean,6)}</td><td>{format(r.std,6)}</td><td>{format(r.standardized,8)}</td><td>{format(r.centroid,8)}</td><td>{format(r.difference,8)}</td><td>{format(r.square,8)}</td><td>{format(r.percentage,3)}</td></tr>)}</tbody></table></div>
}
function explanation(c:Calculation){
 const top=[...c.contributions].sort((a,b)=>b.square-a.square).slice(0,2);
 if(c.squared_distance===0)return "Le vecteur standardisé coïncide avec le centroïde sur les dimensions du modèle.";
 return top.map(r=>r.label+" : "+format(r.percentage,2)+" % de la distance² (écart "+format(r.difference,4)+").").join(" ")+" Ces écarts décrivent la distance statistique au centre ; ils ne démontrent aucune cause ni aucun danger aéronautique.";
}
function ExplainDetail({detail:d}:{detail:Evidence}){
 const c=d.actual;
 const initial=Object.fromEntries(c.contributions.map(r=>[r.key,String(r.raw)]));
 const [values,setValues]=useState(initial),[sim,setSim]=useState<Calculation|null>(null),[busy,setBusy]=useState(false),[error,setError]=useState("");
 async function simulate(){
  setBusy(true);setError("");setSim(null);
  try{if(Object.values(values).some(v=>!v.trim()||!Number.isFinite(Number(v))))throw Error("Saisissez sept valeurs numériques finies.");
   const r=await api<Evidence>({action:"simulate",model:d.segment.source,id:d.segment.id,values:Object.fromEntries(Object.entries(values).map(([k,v])=>[k,Number(v)]))});setSim(r.simulation??null);
  }catch(e){setError(e instanceof Error?e.message:"Simulation indisponible.")}finally{setBusy(false)}
 }
 return <><Panel title="Explainable AI · contribution à la distance" subtitle={sourceLabel(d.segment.source)+" · Gold v"+d.version}>
 <div className="geo-selection"><div><strong>{d.segment.icao24} · cluster {c.cluster}</strong><p className="muted">{d.segment.start_utc} → {d.segment.end_utc}</p><p className="muted">Identifiant : {d.segment.id}</p></div><span className={"badge "+(c.matches?"green":"critical")}>{c.matches?"Score réconcilié":"Écart à investiguer"}</span></div>
 <KPIs items={[["Score Gold",c.recorded_score,"Distance euclidienne"],["Distance recalculée",c.distance,"Racine de la somme des écarts²"],["Cluster",c.cluster,"Affectation archivée"]]}/>
 <p className="muted">Écart absolu : {c.absolute_error?.toExponential(3)} · tolérance 10⁻⁹ · centre le plus proche {c.nearest}. Run MLflow {d.run_id}. Calcul (x − moyenne train) / écart-type train, puis (z − centre)² / somme des écarts². La somme des écarts² donne la distance². Les pourcentages indiquent la part de chaque variable.</p>
 <ContributionChart calculation={c}/><p className="ml-explanation">{explanation(c)}</p><ContributionTable c={c}/>
 <SegmentLinks segment={d.segment}/><h3>Alertes Flink réellement associées</h3><p className="muted">Jointure sur identifiant d’observation présente dans les {d.observed_positions} positions indexées de l’intervalle du segment.</p>
 {d.alerts.length?<div className="table-scroll"><table><thead><tr><th>Observation</th><th>Vitesse m/s</th><th>Seuil m/s</th><th>Parcours</th></tr></thead><tbody>{d.alerts.map(a=><tr key={a.anomaly_id}><td>{a.observation_id}</td><td>{format(a.observed_speed_mps)}</td><td>{format(a.threshold_mps)}</td><td><Link href={href("/alerts",{icao24:d.segment.icao24,source:d.segment.source,observation_id:a.observation_id})}>Investiguer</Link></td></tr>)}</tbody></table></div>:<p className="empty">Aucune correspondance Flink trouvée pour cet intervalle.</p>}
 </Panel><Panel title="What-if Analysis" subtitle="Simulation numérique · aucune écriture Gold">
 <p className="muted">Modifiez les variables à partir de ce segment réel. Le pipeline archivé recalcule la standardisation, le centre le plus proche et la distance. Les valeurs modifiées ne sont pas des observations et ne garantissent pas un segment physiquement cohérent.</p>
 <div className="ml-filters simulation-inputs">{c.contributions.map(r=><label key={r.key}>{r.label} ({r.unit})<input aria-label={"Simulation "+r.key} type="number" step="any" value={values[r.key]} onChange={e=>{setValues(v=>({...v,[r.key]:e.target.value}));setSim(null)}}/></label>)}</div>
 <div className="context-actions"><button disabled={busy} onClick={()=>void simulate()}>{busy?"Simulation…":"Calculer la simulation"}</button><button onClick={()=>{setValues(initial);setSim(null);setError("")}}>Réinitialiser les valeurs réelles</button></div>
 {error&&<p className="empty error">{error}</p>}
 {sim&&<div className="ml-simulation"><span className="badge amber">SIMULATION · hors données réelles</span><KPIs items={[["Cluster simulé",sim.cluster,"Centre le plus proche"],["Distance simulée",sim.distance,"Distance standardisée"],["Variation de distance",sim.distance-c.distance,"Par rapport au score réel recalculé"]]}/><ContributionChart calculation={sim}/><ContributionTable c={sim}/></div>}
 </Panel></>
}
export default function AIWorkspace(){
 const {params,context,update}=useContextParams();
 const explicit=validSource(params.get("mlModel"))?params.get("mlModel") as Source:validSource(context.source)?context.source:"historique";
 const id=params.get("mlSegment")??context.segment_id??"";
 const tab=params.get("mlTab")??(id?"explain":context.icao24?"investigation":"models");
 const a=useML<Model>(tab==="models"?{action:"overview",model:"historique"}:null),b=useML<Model>(tab==="models"?{action:"overview",model:"flux"}:null);
 const detail=useML<Evidence>(tab==="explain"&&id?{action:"explain",model:explicit,id}:null);
 const choose=useCallback((model:Source,id:string)=>update({mlTab:"explain",mlModel:model,mlSegment:id,...(tab==="models"?{mlCluster:"",mlIcao:"",mlStart:"",mlEnd:"",mlMin:"",mlMax:"",mlPage:""}:{})}),[update,tab]);
 return <><div className="studio-tabs" role="tablist" aria-label="Espaces AI Lab">{[["models","Model Performance & Cluster Explorer"],["investigation","Anomaly Investigation"],["explain","Explainable AI & What-if"]].map(([k,label])=><button key={k} role="tab" aria-selected={tab===k} onClick={()=>update({mlTab:k})}>{label}</button>)}</div>
 {tab==="models"?<><Status {...a}/><Status {...b}/><div className="grid-two">{b.data&&<Performance model={b.data}/>} {a.data&&<Performance model={a.data}/>}</div><div className="grid-two">{b.data&&<ClusterExplorer model={b.data} select={choose}/>} {a.data&&<ClusterExplorer model={a.data} select={choose}/>}</div><SegmentMap icao24={context.icao24||undefined}/><Panel title="Investiguer les scores Gold"><p className="muted">Accédez au classement complet filtrable, aux profils individuels et aux explications.</p><button onClick={()=>update({mlTab:"investigation"})}>Ouvrir Anomaly Investigation</button></Panel></>:tab==="investigation"?<Investigation initialModel={explicit} initialId={context.icao24??""} select={choose}/>:<>{!id?<Panel title="Sélection d’un segment"><p className="empty">Sélectionnez un segment réel dans Anomaly Investigation ou dans la projection PCA.</p><button onClick={()=>update({mlTab:"investigation"})}>Ouvrir le classement</button></Panel>:<><div className="context-actions"><button onClick={()=>update({mlTab:"investigation"})}>Retour à l’investigation</button></div><Status {...detail}/>{detail.data&&<ExplainDetail key={detail.data.segment.id} detail={detail.data}/>}</>}</>}
 </>;
}
