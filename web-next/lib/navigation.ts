"use client";

import {useCallback} from "react";
import {useSearchParams} from "next/navigation";
type Row = Record<string, any>;

export type Context = Record<string,string>;
const keys=["icao24","date","source","region","observation_id","segment_id","station","observed_at","table","dataset","service","timestamp","segment_start","segment_end"] as const;
const validId=(value:string)=>/^[0-9a-f]{6}$/.test(value);
const validDate=(value:string)=>/^\d{4}-\d{2}-\d{2}$/.test(value);

export function observationContext(row:Row|undefined):Context {
 if(!row)return {};
 const id=String(row.icao24??row.observation_id?.split(":")[0]??"");
 const date=String(row.position_at??row.fin_utc??"").slice(0,10) ||
   (Number.isFinite(row.position_time)?new Date(row.position_time*1000).toISOString().slice(0,10):"");
 return Object.fromEntries(Object.entries({
  icao24:validId(id)?id:"",
  date:validDate(date)?date:"",
  source:["historique","flux"].includes(row.source)?row.source:"",
  region:row.region_id??(Number.isFinite(row.latitude)&&Number.isFinite(row.longitude)?Math.floor(row.latitude)+":"+Math.floor(row.longitude):""),
  observation_id:row.observation_id??"",
  station:row.station_id??"",
  observed_at:row.observed_at??""
 }).filter(([,value])=>typeof value==="string"&&value!==""));
}

export function segmentContext(row:Row,source:"flux"|"historique"):Context {
 const date=row.fin_utc??(Number.isFinite(row.position_time)?new Date(row.position_time*1000).toISOString():"");
 return {...observationContext({...row,position_at:date,source}),segment_id:source==="flux"?
  [row.icao24,row.debut_utc,row.fin_utc].join("|"):(row.feature_id??[row.icao24,row.position_time].join("|")),
  timestamp:source==="flux"?String(Date.parse(row.fin_utc)/1000):String(row.position_time),
  segment_start:source==="flux"?String(Date.parse(row.debut_utc)/1000):String(row.window_start??row.segment_start??row.position_time-row.duration_s),
  segment_end:source==="flux"?String(Date.parse(row.fin_utc)/1000):String(row.position_time)};
}

export function href(path:string,context:Context={}):string {
 const params=new URLSearchParams();
 for(const [key,value] of Object.entries(context))if(value)params.set(key,value);
 return path+(params.size?"?"+params.toString():"");
}

export function useContextParams() {
 const params=useSearchParams();
 const context:Context={};
 for(const key of keys){
  const value=params.get(key);
  if(value)context[key]=value;
 }
 const update=useCallback((values:Record<string,string|undefined>)=>{
  const next=new URLSearchParams(window.location.search);
  for(const [key,value] of Object.entries(values)){
   if(value)next.set(key,value);else next.delete(key);
  }
  const url=window.location.pathname+(next.size?"?"+next.toString():"");
  if(url!==window.location.pathname+window.location.search)window.history.replaceState(null,"",url);
 },[]);
 return {params,context,update};
}
