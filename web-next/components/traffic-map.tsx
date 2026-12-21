"use client";
import {useEffect,useRef,useState} from "react";
import L from "leaflet";
import type {FeatureCollection} from "geojson";
import {Maximize,Minimize,LocateFixed,Download} from "lucide-react";

export type Bounds=[number,number,number,number];
export type Point={icao24:string;latitude:number;longitude:number;position_time:number;cap_deg?:number|null;callsign?:string|null;altitude_m?:number|null;vitesse_m_s?:number|null;source?:string;observation_id?:string};
export type Overlay={latitude:number|string;longitude:number|string;label:string;detail?:string;id?:string;category?:string;kind?:"airport"|"weather"|"alert"|"ml";source?:string;score?:number};
export type GeoCell={q:number;r:number;latitude:number;longitude:number;polygon:number[][];observations:number;aircraft:number;cell:string};
export type TrackColor="plain"|"altitude"|"speed"|"time";
const empty:Point[]=[];
const noOverlays:Overlay[]=[];
const noCells:GeoCell[]=[];
const valid=(p:{latitude:number|string;longitude:number|string})=>p.latitude!=null&&p.longitude!=null&&Number.isFinite(Number(p.latitude))&&Number.isFinite(Number(p.longitude))&&Math.abs(Number(p.latitude))<=90&&Math.abs(Number(p.longitude))<=180;
const coords=(p:{latitude:number|string;longitude:number|string}):L.LatLngTuple=>[Number(p.latitude),Number(p.longitude)];
const colors={primary:"#426B5B",accent:"#C66A3D",muted:"#B7AA8D",red:"#A23938",purple:"#765E86",green:"#267A68"};
const categoryColors:Record<string,string>={VFR:colors.green,MVFR:colors.purple,IFR:colors.red,LIFR:"#855E20"};
const trackPalette=["#426B5B","#B7AA8D","#C66A3D"];
const fmt=(v:number|null|undefined,d=1)=>v==null?"—":v.toLocaleString("fr-FR",{maximumFractionDigits:d});

function lineColor(p:Point,mode:TrackColor,min:number,max:number){
 if(mode==="plain")return colors.accent;
 const value=mode==="altitude"?p.altitude_m:mode==="speed"?p.vitesse_m_s:p.position_time;
 if(value==null||!Number.isFinite(value))return "#777D77";
 const limits=mode==="altitude"?[3000,9000]:mode==="speed"?[100,220]:[min+(max-min)/3,min+2*(max-min)/3];
 return trackPalette[value<limits[0]?0:value<limits[1]?1:2];
}
function exportMap(points:Point[],track:Point[],overlays:Overlay[],cells:GeoCell[]){
 const features:FeatureCollection["features"]=[];
 for(const p of points.filter(valid))features.push({type:"Feature",properties:{...p,kind:"observation"},geometry:{type:"Point",coordinates:[p.longitude,p.latitude]}});
 for(const p of overlays.filter(valid))features.push({type:"Feature",properties:{...p},geometry:{type:"Point",coordinates:[Number(p.longitude),Number(p.latitude)]}});
 for(const c of cells)features.push({type:"Feature",properties:{cell:c.cell,observations:c.observations,distinct_aircraft:c.aircraft},geometry:{type:"Polygon",coordinates:[c.polygon]}});
 let segment:Point[]=[];
 const flush=()=>{if(segment.length>1)features.push({type:"Feature",properties:{kind:"observed_track",icao24:segment[0].icao24,start:segment[0].position_time,end:segment.at(-1)?.position_time},geometry:{type:"LineString",coordinates:segment.map(p=>[p.longitude,p.latitude])}});segment=[]};
 for(const p of track){const prev=segment.at(-1);if(!valid(p)){flush();continue}if(prev&&(p.position_time-prev.position_time>900||p.position_time<prev.position_time||Math.abs(p.longitude-prev.longitude)>180||p.icao24!==prev.icao24))flush();segment.push(p)}flush();
 const blob=new Blob([JSON.stringify({type:"FeatureCollection",features})],{type:"application/geo+json"});const url=URL.createObjectURL(blob);const a=document.createElement("a");a.href=url;a.download="aerowatch-carte.geojson";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
}
export default function TrafficMap({points,selected,onSelect,track=empty,airports=noOverlays,weather=noOverlays,events=noOverlays,cells=noCells,density=false,onWeatherSelect,onEventSelect,onCellSelect,onViewport,cluster=true,trackColor="plain",playedUntil,follow=true,autoFit=true,initialView}:{points:Point[];selected?:string;onSelect?:(id:string)=>void;track?:Point[];airports?:Overlay[];weather?:Overlay[];events?:Overlay[];cells?:GeoCell[];density?:boolean;onWeatherSelect?:(id:string)=>void;onEventSelect?:(id:string)=>void;onCellSelect?:(cell:GeoCell)=>void;onViewport?:(bounds:Bounds,zoom:number)=>void;cluster?:boolean;trackColor?:TrackColor;playedUntil?:number;follow?:boolean;autoFit?:boolean;initialView?:[number,number,number]}) {
 const wrapper=useRef<HTMLDivElement>(null),ref=useRef<HTMLDivElement>(null),map=useRef<L.Map|null>(null),layer=useRef<L.LayerGroup|null>(null),overlays=useRef<L.LayerGroup|null>(null),tracks=useRef<L.LayerGroup|null>(null),lastBounds=useRef(""),lastOverlay=useRef(""),lastFollow=useRef(follow),viewport=useRef(onViewport);
 const initial=useRef(initialView??[32,-7,5] as [number,number,number]);
 const callbacks=useRef({onSelect,onWeatherSelect,onEventSelect,onCellSelect});const pointSignature=useRef(""),overlaySignature=useRef(""),trackSignature=useRef("");
 useEffect(()=>{callbacks.current={onSelect,onWeatherSelect,onEventSelect,onCellSelect}},[onSelect,onWeatherSelect,onEventSelect,onCellSelect]);
 const [full,setFull]=useState(false),[baseError,setBaseError]=useState(false),[detail,setDetail]=useState(false),[revision,setRevision]=useState(0);
 useEffect(()=>{viewport.current=onViewport},[onViewport]);
 useEffect(()=>{
  if(!ref.current)return;
  const [lat,lon,zoom]=initial.current;
  const m=L.map(ref.current,{zoomControl:true,scrollWheelZoom:true,preferCanvas:false,worldCopyJump:true,zoomAnimation:false,fadeAnimation:false,markerZoomAnimation:false,minZoom:2,maxZoom:13}).setView([lat,lon],zoom);
  map.current=m;overlays.current=L.layerGroup().addTo(m);tracks.current=L.layerGroup().addTo(m);layer.current=L.layerGroup().addTo(m);
  m.attributionControl.addAttribution("Natural Earth · Domaine public");
  let low:L.LayerGroup|null=null,high:L.LayerGroup|null=null,loading=false,timer:ReturnType<typeof setTimeout>|undefined,disposed=false;
  function draw(data:FeatureCollection){
   const g=L.layerGroup();
   L.geoJSON(data,{style:{color:"#ADBBAA",weight:1,fillColor:"#F6F2E6",fillOpacity:1},interactive:false}).addTo(g);
   for(const f of data.features){const p=f.properties;if(!p||!Number.isFinite(p.LABEL_X)||!Number.isFinite(p.LABEL_Y))continue;const label=document.createElement("span");label.textContent=p.NAME_FR||p.NAME;L.marker([p.LABEL_Y,p.LABEL_X],{interactive:false,icon:L.divIcon({className:"country-label",html:label,iconSize:[100,20],iconAnchor:[50,10]})}).addTo(g);}
   return g;
  }
  function showBase(){
   if(disposed)return;
   if(m.getZoom()>=6&&high){if(low&&m.hasLayer(low))m.removeLayer(low);if(!m.hasLayer(high))high.addTo(m);setDetail(true);}
   else if(low){if(high&&m.hasLayer(high))m.removeLayer(high);if(!m.hasLayer(low))low.addTo(m);setDetail(false);}
   // Base paths must remain behind analytic overlays and tracks.
   for(const g of [low,high])g?.eachLayer(l=>{if(l instanceof L.GeoJSON)l.bringToBack();});
   if(m.getZoom()>=6&&!high&&!loading){loading=true;fetch("/world-50m.geojson").then(r=>{if(!r.ok)throw Error();return r.json()}).then((data:FeatureCollection)=>{if(disposed)return;high=draw(data);showBase()}).catch(()=>{if(!disposed)setDetail(false)});}
  }
  fetch("/world.geojson").then(r=>{if(!r.ok)throw Error();return r.json()}).then((data:FeatureCollection)=>{if(disposed)return;low=draw(data);showBase()}).catch(()=>{if(!disposed)setBaseError(true)});
  function moved(){showBase();setRevision(v=>v+1);clearTimeout(timer);timer=setTimeout(()=>{if(disposed)return;const b=m.getBounds(),wrap=(v:number)=>((v+180)%360+360)%360-180;const wide=b.getEast()-b.getWest()>=360;viewport.current?.([wide?-180:wrap(b.getWest()),Math.max(-90,b.getSouth()),wide?180:wrap(b.getEast()),Math.min(90,b.getNorth())],m.getZoom());},250)}
  m.on("moveend zoomend",moved);moved();
  const resize=new ResizeObserver(()=>{if(map.current===m)m.invalidateSize({animate:false});});resize.observe(ref.current);
  const onFull=()=>{setFull(document.fullscreenElement===wrapper.current);setTimeout(()=>{if(map.current===m)m.invalidateSize({animate:false});},100)};
  document.addEventListener("fullscreenchange",onFull);
  return()=>{disposed=true;clearTimeout(timer);resize.disconnect();document.removeEventListener("fullscreenchange",onFull);map.current=null;layer.current=null;overlays.current=null;tracks.current=null;lastBounds.current="";lastOverlay.current="";pointSignature.current="";overlaySignature.current="";trackSignature.current="";m.stop();m.remove();};
 },[]);
 useEffect(()=>{
  const m=map.current,g=layer.current;if(!m||!g)return;const signature=JSON.stringify([points,selected,cluster,revision,autoFit,playedUntil,follow]);if(signature===pointSignature.current)return;pointSignature.current=signature;g.clearLayers();
  const actual=points.filter(valid),bounds=actual.map(coords);
  const groups=new Map<string,Point[]>();
  for(const p of actual){
   const projected=m.project(coords(p),m.getZoom());
   const key=cluster&&actual.length>40&&m.getZoom()<=8&&p.icao24!==selected?Math.floor(projected.x/55)+":"+Math.floor(projected.y/55):"point:"+p.icao24+":"+p.position_time;
   const group=groups.get(key)??[];group.push(p);groups.set(key,group);
  }
  for(const group of groups.values()){
   if(group.length>1){
    const center=L.latLngBounds(group.map(coords)).getCenter();
    const icon=L.divIcon({className:"geo-cluster",html:"<span>"+group.length+"</span>",iconSize:[38,38],iconAnchor:[19,19]});
    L.marker(center,{icon}).bindTooltip(group.length+" appareils dans ce groupe affiché").on("click",()=>m.fitBounds(group.map(coords),{padding:[25,25],maxZoom:10,animate:false})).addTo(g);continue;
   }
   const p=group[0],angle=Number.isFinite(p.cap_deg)?Number(p.cap_deg)-45:0,color=p.icao24===selected?colors.accent:colors.primary;
   const icon=L.divIcon({className:"plane-marker",html:"<span style='color:"+color+";transform:rotate("+angle+"deg)'>"+(Number.isFinite(p.cap_deg)?"✈":"●")+"</span>",iconSize:[26,26],iconAnchor:[13,13]});
   const label=document.createElement("span");label.textContent=(p.callsign||p.icao24)+" · "+p.icao24+" · "+new Date(p.position_time*1000).toISOString().slice(0,19)+" UTC · "+fmt(p.altitude_m)+" m · "+fmt(p.vitesse_m_s)+" m/s";
   L.marker(coords(p),{icon,zIndexOffset:p.icao24===selected?500:0}).bindTooltip(label).on("click",()=>callbacks.current.onSelect?.(p.icao24)).addTo(g);
  }
  const key=bounds.map(v=>v.join(",")).join("|"), changed=key!==lastBounds.current;
  if(autoFit&&bounds.length&&(changed||lastFollow.current!==follow)){
   if(playedUntil!==undefined&&!follow){if(!lastBounds.current||lastFollow.current!==follow){const b=track.filter(valid).map(coords);if(b.length)m.fitBounds(b,{padding:[40,40],maxZoom:10,animate:false});}}
   else if(playedUntil!==undefined&&follow&&lastBounds.current)m.panTo(bounds[0],{animate:false});
   else m.fitBounds(bounds,{padding:[45,45],maxZoom:9,animate:false});
   lastBounds.current=key;
  }lastFollow.current=follow;
 },[points,selected,cluster,revision,autoFit,playedUntil,follow,track]);
 useEffect(()=>{
  const g=tracks.current;if(!g)return;const signature=JSON.stringify([track,trackColor,playedUntil]);if(signature===trackSignature.current)return;trackSignature.current=signature;g.clearLayers();
  const times=track.map(p=>p.position_time).filter(Number.isFinite),min=Math.min(...times),max=Math.max(...times);
  let path:L.LatLngTuple[]=[],style="",remaining=false;
  function flush(){if(path.length>1)L.polyline(path,{color:style,weight:3,opacity:remaining?.55:.95,dashArray:remaining?"5 7":undefined}).addTo(g!);path=[];}
  for(let i=1;i<track.length;i++){
   const prev=track[i-1],p=track[i];if(!valid(prev)||!valid(p)||p.icao24!==prev.icao24||p.position_time-prev.position_time>900||p.position_time<prev.position_time||Math.abs(p.longitude-prev.longitude)>180){flush();continue;}
   const rest=playedUntil!==undefined&&p.position_time>playedUntil,color=rest?"#8C9A90":lineColor(p,trackColor,min,max);
   if(style!==color||remaining!==rest){flush();style=color;remaining=rest;}
   if(!path.length)path.push(coords(prev));path.push(coords(p));
  }flush();

 },[track,trackColor,playedUntil]);
 useEffect(()=>{
  const m=map.current,g=overlays.current;if(!m||!g)return;const signature=JSON.stringify([airports,weather,events,density,density?points:points.length,cells,autoFit]);if(signature===overlaySignature.current)return;overlaySignature.current=signature;g.clearLayers();
  for(const [items,fallback] of [[airports,colors.purple],[weather,colors.green],[events,colors.red]] as const){
   for(const p of items.filter(valid)){
    const color=p.kind==="ml"?colors.purple:p.kind==="alert"?colors.red:p.category?categoryColors[p.category]??"#737E76":fallback;
    const label=document.createElement("span");label.textContent=p.label+(p.detail?" · "+p.detail:"");
    const item=L.circleMarker(coords(p),{radius:items===events?7:4,color,fillColor:color,fillOpacity:.85,weight:items===events?2:1,className:items===events?"geo-event "+(p.kind??""):items===weather?"geo-weather":"geo-airport"}).bindTooltip(label).on("click",()=>{if(p.id&&items===weather)callbacks.current.onWeatherSelect?.(p.id);if(p.id&&items===events)callbacks.current.onEventSelect?.(p.id)});
    item.addTo(g);
   }
  }
  if(density){const count=new Map<string,number>();for(const p of points.filter(valid)){const k=Math.floor(p.latitude)+":"+Math.floor(p.longitude);count.set(k,(count.get(k)||0)+1);}const max=Math.max(1,...count.values());for(const [k,n] of count){const [lat,lon]=k.split(":").map(Number);L.rectangle([[lat,lon],[lat+1,lon+1]],{color:colors.primary,weight:1,fillColor:colors.accent,fillOpacity:.12+.55*n/max,interactive:false,className:"geo-local-density"}).bindTooltip(n+" appareils affichés").addTo(g);}}
  const maximum=Math.max(1,...cells.map(c=>c.observations));
  for(const c of cells){
   // Cell intensity is proportional to observed count within the returned grid, not a continuous interpolated heat surface.
   const opacity=.14+.72*Math.sqrt(c.observations/maximum),polygon=c.polygon.map(([lon,lat])=>[Math.max(-90,Math.min(90,lat)),Math.max(-180,Math.min(180,lon))] as L.LatLngTuple);
   const element=L.polygon(polygon,{color:colors.primary,weight:1,fillColor:colors.primary,fillOpacity:opacity,className:"geo-cell"}).bindTooltip(fmt(c.observations,0)+" observations · "+fmt(c.aircraft,0)+" appareils distincts").on("click",()=>callbacks.current.onCellSelect?.(c));
   element.addTo(g);
  }
  const visible=weather.length?weather:events;
  const key=visible.map(v=>coords(v).join(",")).join("|");
  if(autoFit&&!points.length&&visible.length&&key!==lastOverlay.current){const b=visible.filter(valid).map(coords);if(b.length)m.fitBounds(b,{padding:[25,25],maxZoom:8,animate:false});lastOverlay.current=key;}
 },[airports,weather,events,density,points,cells,autoFit]);
 const all=[...airports,...weather,...events];
 const maxCell=Math.max(0,...cells.map(c=>c.observations));
 return <><div className="map-frame" ref={wrapper}><div className="map" ref={ref} aria-label="Carte des positions aériennes"/><div className="map-tools"><button aria-label="Recentrer" title="Recentrer" onClick={()=>{const data=points.length?points:track.length?track:all;if(data.filter(valid).length)map.current?.fitBounds(data.filter(valid).map(coords),{padding:[40,40],maxZoom:9,animate:false});else map.current?.setView([initial.current[0],initial.current[1]],initial.current[2]);}}><LocateFixed size={17}/></button><button aria-label={full?"Quitter le plein écran":"Plein écran"} title="Plein écran" onClick={()=>{if(full)void document.exitFullscreen();else void wrapper.current?.requestFullscreen();}}>{full?<Minimize size={17}/>:<Maximize size={17}/>}</button><button aria-label="Exporter carte GeoJSON" title="Exporter carte GeoJSON" disabled={!points.length&&!track.length&&!all.length&&!cells.length} onClick={()=>exportMap(points,track,all,cells)}><Download size={17}/></button></div>{baseError&&<div className="map-notice">Fond indisponible · coordonnées observées conservées</div>}<span className="geo-map-scale">{detail?"Natural Earth 1:50m":"Natural Earth 1:110m"}</span></div>
 <div className="geo-map-legend">{points.length>0&&<span><i style={{background:colors.primary}}/> Position observée</span>}{airports.length>0&&<span><i style={{background:colors.purple}}/> Aéroport</span>}{weather.length>0&&<span>{Object.entries(categoryColors).map(([k,c])=><span key={k}><i style={{background:c}}/>{k} </span>)}<span><i style={{background:"#737E76"}}/> Non renseigné</span></span>}{events.length>0&&<span><i style={{background:events.some(p=>p.kind==="ml")?colors.purple:colors.red}}/> Événement / score localisé</span>}{cells.length>0&&<span><i style={{background:colors.primary}}/> Intensité : 1 à {fmt(maxCell,0)} observations / cellule</span>}{density&&<span>Densité des appareils affichés · maille 1°</span>}{track.length>1&&<span>{trackColor==="plain"?<><i style={{background:colors.accent}}/> Trajectoire observée</>:<>{(trackColor==="altitude"?["<3 000 m","3 000–9 000 m","≥9 000 m"]:trackColor==="speed"?["<100 m/s","100–220 m/s","≥220 m/s"]:["Début","Milieu","Fin"]).map((label,i)=><span key={label}><i style={{background:trackPalette[i]}}/>{label} </span>)}<span><i style={{background:"#777D77"}}/> Mesure indisponible</span></>}{playedUntil!==undefined&&<span> · pointillés : observations restantes</span>}</span>}</div></>;
}
