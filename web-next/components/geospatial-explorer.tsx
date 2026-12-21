"use client";

import {useCallback,useEffect,useState} from "react";
import dynamic from "next/dynamic";
import Link from "next/link";
import {href,segmentContext} from "@/lib/navigation";
import type {Bounds,GeoCell,Overlay} from "./traffic-map";
const MapView=dynamic(()=>import("./traffic-map"),{ssr:false,loading:()=> <div className="map">Chargement de la carte…</div>});
type Row=Record<string,any>;
type GeoResponse={engine:string;items:Row[];total:Record<string,any>;returned:number;query_ms:number;prepare_ms:number;response_ms:number;versions:Record<string,{version:number}>};
export function useGeo(query:Record<string,unknown>|null){
 const [data,setData]=useState<GeoResponse|null>(null),[error,setError]=useState(""),[loading,setLoading]=useState(false);
 const key=query?JSON.stringify(query):"";
 useEffect(()=>{
  if(!key){setData(null);setError("");setLoading(false);return}
  const controller=new AbortController();
  setLoading(true);setError("");setData(null);
  async function request(retry=true):Promise<void>{
   try{const r=await fetch("/api/geospatial",{method:"POST",headers:{"Content-Type":"application/json"},body:key,signal:controller.signal});
    if(r.status===429&&retry){await new Promise(resolve=>setTimeout(resolve,900));if(!controller.signal.aborted)await request(false);return}
    const d=await r.json();if(!r.ok)throw Error(d.error??"Analyse indisponible");
    if(!controller.signal.aborted){setData(d);setLoading(false)}
   }catch(e){if(!controller.signal.aborted){setError(e instanceof Error?e.message:"Analyse indisponible");setLoading(false)}}
  }
  const timeout=setTimeout(()=>void request(),350);
  return()=>{clearTimeout(timeout);controller.abort()};
 },[key]);
 return {data,error,loading};
}
export function useViewport(initial:Bounds=[-30,20,25,60]){
 const [bounds,setBounds]=useState(initial),[zoom,setZoom]=useState(4);
 const onViewport=useCallback((value:Bounds,z:number)=>{const rounded=value.map(v=>Math.round(v*10000)/10000) as Bounds;setBounds(prev=>prev.every((v,i)=>v===rounded[i])?prev:rounded);setZoom(z)},[]);
 return {bounds,zoom,onViewport};
}
const number=(v:string)=>v.trim()===""?undefined:Number(v);
const fmt=(v:any)=>v==null?"—":typeof v==="number"?v.toLocaleString("fr-FR",{maximumFractionDigits:3}):String(v);
export function geographicFilters(values:Record<string,string>){
 return {source:values.source||undefined,start:values.start||undefined,end:values.end||undefined,region:values.region||undefined,
  minAltitude:number(values.minAltitude??""),maxAltitude:number(values.maxAltitude??""),minSpeed:number(values.minSpeed??""),maxSpeed:number(values.maxSpeed??"")};
}
function Panel({title,subtitle,children}:{title:string;subtitle?:string;children:React.ReactNode}){return <section className="panel"><div className="panel-heading"><h2>{title}</h2>{subtitle&&<span>{subtitle}</span>}</div>{children}</section>}
export function DensityExplorer(){
 const {bounds,zoom,onViewport}=useViewport();
 const [shape,setShape]=useState("hex"),[sizeMode,setSizeMode]=useState("auto"),[source,setSource]=useState("historique"),[start,setStart]=useState(""),[end,setEnd]=useState(""),[minAltitude,setMinAltitude]=useState(""),[maxAltitude,setMaxAltitude]=useState(""),[minSpeed,setMinSpeed]=useState(""),[maxSpeed,setMaxSpeed]=useState(""),[region,setRegion]=useState("");
 const [selected,setSelected]=useState<GeoCell|null>(null);
 const size=sizeMode==="auto"?(zoom>=8?.25:zoom>=6?.5:zoom>=4?1:2):Number(sizeMode);
 const values={source,start,end,region,minAltitude,maxAltitude,minSpeed,maxSpeed};
 const {data,error,loading}=useGeo({kind:"density",shape,size,bounds,...geographicFilters(values),limit:500});
 const cell=(data?.items??[]).find(r=>r.cell===selected?.cell) as GeoCell|undefined;
 const link=cell?href("/analytics",{tab:"studio",source,region,geo_cell:cell.cell,geo_bbox:bounds.join(","),geoStart:start,geoEnd:end,geo_min_alt:minAltitude,geo_max_alt:maxAltitude,geo_min_speed:minSpeed,geo_max_speed:maxSpeed}):"";
 return <Panel title="Densité géographique Gold" subtitle="Snapshot · DuckDB · agrégation serveur">
 <div className="geo-filter-grid"><label>Forme<select aria-label="Forme de densité" value={shape} onChange={e=>setShape(e.target.value)}><option value="hex">Hexagones</option><option value="square">Heatmap mailles carrées</option></select></label><label>Résolution (degrés)<select aria-label="Résolution géographique" value={sizeMode} onChange={e=>setSizeMode(e.target.value)}><option value="auto">Adaptative au zoom</option>{[.25,.5,1,2,5].map(v=><option key={v}>{v}</option>)}</select></label><label>Source<select aria-label="Source géographique" value={source} onChange={e=>setSource(e.target.value)}><option value="historique">Historique</option><option value="flux">Streaming enregistré</option><option value="">Toutes sources</option></select></label><label>Début UTC<input aria-label="Début géographique" type="date" value={start} onChange={e=>setStart(e.target.value)}/></label><label>Fin UTC<input aria-label="Fin géographique" type="date" value={end} onChange={e=>setEnd(e.target.value)}/></label><label>Région 1°<input aria-label="Région géographique" value={region} onChange={e=>setRegion(e.target.value)} placeholder="33:-8"/></label><label>Altitude min (m)<input aria-label="Altitude min géographique" type="number" value={minAltitude} onChange={e=>setMinAltitude(e.target.value)}/></label><label>Altitude max (m)<input aria-label="Altitude max géographique" type="number" value={maxAltitude} onChange={e=>setMaxAltitude(e.target.value)}/></label><label>Vitesse min (m/s)<input aria-label="Vitesse min géographique" type="number" value={minSpeed} onChange={e=>setMinSpeed(e.target.value)}/></label><label>Vitesse max (m/s)<input aria-label="Vitesse max géographique" type="number" value={maxSpeed} onChange={e=>setMaxSpeed(e.target.value)}/></label></div>
 {loading&&<p className="muted" role="status">Calcul des cellules du viewport…</p>}{error&&<p className="empty error">{error}</p>}
 {data&&<div className="geo-metrics"><span><strong>{fmt(data.total.observations)}</strong> observations</span><span><strong>{fmt(data.total.aircraft)}</strong> appareils distincts du périmètre</span><span><strong>{data.returned}/{data.total.cells}</strong> cellules · {size}°</span><span>{data.engine} · SQL {data.query_ms} ms · réponse {data.response_ms} ms · Gold v{data.versions.fact_flight_observation.version}</span></div>}
 <MapView points={[]} cells={(data?.items??[]) as GeoCell[]} onCellSelect={setSelected} onViewport={onViewport} autoFit={false} initialView={[40,5,4]}/>
 <p className="muted">Mailles angulaires (non équivalentes en surface), intensité selon le nombre d’observations. Les distincts par cellule ne sont pas additifs. Les mesures nulles sont exclues lorsqu’un filtre physique est actif. Zoom et déplacement recalculent le périmètre ; maximum 500 cellules.</p>
 {data&&data.returned===0&&<p className="empty">Aucune observation dans ce périmètre.</p>}{data&&data.returned<data.total.cells&&<p className="amber">Limite atteinte, cellules triées par nombre de positions ; zoomez pour obtenir le détail.</p>}
 {cell&&<div className="geo-selection"><div><strong>{fmt(cell.observations)} observations · {fmt(cell.aircraft)} appareils distincts</strong><p className="muted">{cell.cell} · mêmes filtres et emprise de calcul</p></div><Link className="button" href={link}>Explorer la cellule dans Analytics Studio</Link></div>}
 </Panel>
}
export function scoreOverlay(r:Row):Overlay{
 const label=r.icao24+" · score "+fmt(r.score_atypicite)+" · "+(r.source==="flux"?"Streaming":"Historique");
 return {latitude:r.latitude,longitude:r.longitude,label,detail:"Distance au centroïde · "+(r.source==="flux"?(r.fin_utc??""):new Date(r.position_time*1000).toISOString()),kind:"ml",source:r.source,score:r.score_atypicite,id:String(r.source)+":"+String(r.feature_id??r.fin_utc)+":"+r.icao24};
}
export function SegmentMap({icao24}:{icao24?:string}){
 const {data,error,loading}=useGeo({kind:"segments",icao24:icao24||undefined,limit:100});
 const [source,setSource]=useState(""),[selected,setSelected]=useState("");
 const actual=(data?.items??[]).filter(r=>(!source||r.source===source)&&r.latitude!=null&&r.longitude!=null);
 const overlay=actual.map(scoreOverlay),row=actual.find(r=>scoreOverlay(r).id===selected);
 return <Panel title="Localisation des segments atypiques" subtitle="Positions de fin réellement disponibles · scores ML">
 <div className="layer-controls"><label>Modèle <select aria-label="Modèle cartographique" value={source} onChange={e=>{setSource(e.target.value);setSelected("")}}><option value="">Tous</option><option value="historique">Historique</option><option value="flux">Streaming</option></select></label><span className="badge">{actual.length} segments géolocalisés affichés</span></div>
 {loading&&<p className="muted">Lecture des scores et des observations correspondantes…</p>}{error&&<p className="empty error">{error}</p>}
 <MapView points={[]} events={overlay} onEventSelect={setSelected}/>
 {data&&<p className="muted">{data.total.geolocated}/{data.total.matched} segments de l’échantillon ont une position de fin disponible. Maximum 25 scores par modèle. Position historique jointe par ICAO24 et timestamp exact ; streaming : coordonnée de fin du segment. Un score statistique n’est pas un diagnostic aéronautique.</p>}
 {row&&<div className="geo-selection"><strong>{row.icao24} · {fmt(row.score_atypicite)}</strong><Link className="button" href={href("/replay",segmentContext(row,row.source))}>Rejouer ce segment</Link><Link className="button" href={href("/aircraft",{icao24:row.icao24})}>Aircraft Intelligence</Link></div>}
 </Panel>
}
