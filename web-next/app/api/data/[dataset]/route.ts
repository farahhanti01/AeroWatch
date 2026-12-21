import { NextRequest, NextResponse } from "next/server";
import { json, rows, overview, health, quality, metrics } from "@/lib/data";
import fs from "node:fs/promises";
import path from "node:path";
export const dynamic="force-dynamic";
const names: Record<string,string> = {
  gxQuality:"gx/manifest.json",positions:"operations/positions.json",alerts:"operations/alerts.json",scores:"operations/scores.json",
  windows:"operations/windows.json",catalog:"operations/catalog.json",cube:"operations/air_traffic_cube.json",
  rollup:"operations/air_traffic_rollup.json",grouping:"operations/air_traffic_grouping_sets.json",
  airports:"operations/web_index/airports.json",aircraft:"operations/web_index/aircraft.json",
  dates:"operations/web_index/dates.json",weather:"operations/web_index/metar.json",rules:"operations/web_index/rules.json",
  cdc:"operations/web_index/cdc.json",streamScores:"operations/web_index/stream_ml_scores.json",historicalScores:"operations/web_index/historical_ml_top_scores.json",historicalML:"bi/historical_ml_summary.json",weatherV2:"operations/web_index/metar_v2.json",weatherStations:"operations/web_index/weather_stations.json",pcaStream:"operations/web_index/pca_stream.json",pcaHistory:"operations/web_index/pca_history.json"
};
export async function GET(request:NextRequest,{params}:{params:Promise<{dataset:string}>}) {
  const {dataset}=await params;
  const q=request.nextUrl.searchParams;
  try {
    let data;
    if(dataset==="overview") data=await overview();
    else if(dataset==="livePositions") {
      try {
        const snapshot=JSON.parse(await fs.readFile(path.resolve(process.cwd(),"../data/delta/live/positions.json"),"utf8"));
        const now=Math.floor(Date.now()/1000), interval=Math.max(60,Math.min(600,Number(snapshot.interval_seconds)||300));
        const last=Number(snapshot.publication_time)||0;
        const recent=last>0&&last<=now&&now-last<=2*interval;
        const points=recent&&Array.isArray(snapshot.aircraft)?snapshot.aircraft.filter((p:any)=>typeof p.icao24==="string"&&/^[0-9a-f]{6}$/.test(p.icao24)&&Number.isFinite(p.latitude)&&Number.isFinite(p.longitude)&&Math.abs(p.latitude)<=90&&Math.abs(p.longitude)<=180&&Number.isFinite(p.position_time)&&p.position_time<=now&&now-p.position_time<=2*interval).map((p:any)=>({icao24:p.icao24,callsign:p.callsign,position_time:p.position_time,latitude:p.latitude,longitude:p.longitude,altitude_m:p.altitude_m,vitesse_m_s:p.vitesse_m_s,cap_deg:p.cap_deg})):[]; 
        data={available:recent&&points.length>0,publication_time:last,interval_seconds:interval,points};
      } catch {data={available:false,publication_time:null,points:[]};}
    }
    else if(dataset==="health") data=await health();
    else if(dataset==="metrics") data=await metrics();
    else if(dataset==="quality") data=await quality();
    else if(dataset==="streamML") data=JSON.parse(await fs.readFile(path.resolve(process.cwd(),"../audit/sprint2_5/evidence/streaming_ml_run2.json"),"utf8"));
    else if(dataset==="aircraftScores") {
      const id=q.get("icao24")??"";
      if(!/^[0-9a-f]{6}$/.test(id))return NextResponse.json({error:"ICAO24 invalide"},{status:400});
      const index=await json("operations/web_index/historical_score_index.json");
      data=index[id]??{count:0,mean:null,max:null,top:[]};
    }
    else if(dataset==="track") {
      const id=q.get("icao24")??"";
      if(!/^[0-9a-f]{6}$/.test(id)) return NextResponse.json({error:"ICAO24 invalide"},{status:400});
      try {data=await rows("operations/web_index/"+id+".json");} catch(error) {if((error as NodeJS.ErrnoException).code==="ENOENT")data=[];else throw error;}
      const day=q.get("date");
      if(day) {
        if(!/^\d{4}-\d{2}-\d{2}$/.test(day)) return NextResponse.json({error:"Date invalide"},{status:400});
        data=data.filter(p=>p.position_at.startsWith(day));
      }
    } else if(Object.hasOwn(names,dataset)) data=await json(names[dataset]);
    else return NextResponse.json({error:"Ressource inconnue"},{status:404});
    if(dataset==="weatherStations" && Array.isArray(data)){ const region=q.get("region")??"atlantic"; if(region==="atlantic")data=data.filter(r=>r.latitude>=20&&r.latitude<=55&&r.longitude>=-30&&r.longitude<=25); else if(region==="morocco")data=data.filter(r=>r.latitude>=21&&r.latitude<=36&&r.longitude>=-18&&r.longitude<=-1); const term=(q.get("search")??"").toUpperCase().slice(0,12);if(term)data=data.filter(r=>String(r.station_id).includes(term));data={items:data.slice(0,500),total:data.length}; }
    if(Array.isArray(data) && q.has("page")) {
      const term=(q.get("search")??"").toLowerCase().slice(0,100);
      const filtered=term?data.filter(row=>JSON.stringify(row).toLowerCase().includes(term)):data;
      const page=Math.min(100000,Math.max(1,Math.floor(Number(q.get("page")))||1));
      const size=Math.min(250,Math.max(1,Math.floor(Number(q.get("size")))||25));
      data={items:filtered.slice((page-1)*size,page*size),total:filtered.length,page,size};
    }
    return NextResponse.json(data,{headers:{"Cache-Control":"no-store"}});
  } catch {return NextResponse.json({error:"Export absent ou contrat invalide"},{status:503});}
}




