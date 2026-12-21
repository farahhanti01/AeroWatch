import { readFile, readdir } from "node:fs/promises";
import path from "node:path";
import {execFile} from "node:child_process";
import {promisify} from "node:util";
const run=promisify(execFile);
const root = path.resolve(process.cwd(), "..");
const base = path.join(root, "data", "delta", "exports");
export async function json(relative: string) {
  return JSON.parse(await readFile(path.join(base, relative), "utf8"));
}
export async function rows(relative: string) {
  const data = await json(relative);
  if (!Array.isArray(data) || data.some(row => !row || typeof row !== "object")) throw new Error("Contrat de données invalide");
  return data;
}
export async function quality() {
  const files = await readdir(path.join(base, "quality"));
  const reports = await Promise.all(files.filter(f => f.endsWith(".json")).map(f => json("quality/"+f)));
  const latest = new Map();
  for (const report of reports.sort((a,b)=>a.utc.localeCompare(b.utc))) latest.set(report.dataset,report);
  return Array.from(latest.values()).map(r=>({dataset:r.dataset,utc:r.utc,status:r.status,rows:r.rows,checks:r.checks}));
}
export async function health() {
  const services = [
    ["Kafka","kafka",""],["PostgreSQL","postgres",""],["Flink","flink-jobmanager","http://127.0.0.1:8081"],["Flink TaskManager","flink-taskmanager",""],
    ["Airflow","airflow","http://127.0.0.1:8082"],["Debezium","connect","http://127.0.0.1:8083/connectors"],["Spark brut","spark-stream",""],
    ["Spark résultats","spark-flink-results",""],["CDC archive","spark-cdc-archive",""],["Collecteur","collector",""],
    ["MLflow","mlflow","http://127.0.0.1:5000"],["Prometheus","prometheus","http://127.0.0.1:9090/-/ready"],["Grafana","grafana","http://127.0.0.1:3000/api/health"]
  ];
  const states=new Map<string,string>();
  try{
    const result=await run("docker",["compose","-p","aerowatch-recette","ps","--all","--format","json"],{cwd:root,timeout:2500,windowsHide:true,maxBuffer:1000000});
    const raw=result.stdout.trim();const list=raw.startsWith("[")?JSON.parse(raw):raw.split(/\r?\n/).filter(Boolean).map(line=>JSON.parse(line));
    for(const r of list) states.set(r.Service,r.State);
  }catch{/* Docker may be stopped; HTTP probes remain independent. */}
  return Promise.all(services.map(async ([name,key,url])=>{
    const state=states.get(key);
    if(state==="exited"||state==="created")return {name,url,status:"Arrêté",state};
    if(!url)return {name,url,status:state==="running"?"Conteneur actif":state?"Dégradé":"Indisponible",state};
    try {const result=await fetch(url,{signal:AbortSignal.timeout(2000),cache:"no-store"});return {name,url,status:result.ok?"Accessible":"Dégradé · HTTP "+result.status,state};}
    catch {return {name,url,status:state==="running"?"Dégradé":"Indisponible",state};}
  }));
}
export async function metrics(){
 const queries=[["Messages confirmés","aerowatch_messages_confirmes_total"],["Erreurs collecte","aerowatch_erreurs_collecte_total"],["Rejets Silver","aerowatch_rejets_silver"],["Dernière publication epoch","aerowatch_derniere_publication_timestamp_seconds"]];
 const prom=await Promise.all(queries.map(async ([label,q])=>{
  try{const r=await fetch("http://127.0.0.1:9090/api/v1/query?query="+encodeURIComponent(q),{signal:AbortSignal.timeout(2000),cache:"no-store"});const d=await r.json();const values=d.data?.result?.map((item:{value:[number,string]})=>Number(item.value[1])).filter(Number.isFinite)??[];return {label,value:values.length===1?values[0]:null,series:values.length};}catch{return {label,value:null,series:0};}
 }));
 let flink=null;
 try{const r=await fetch("http://127.0.0.1:8081/jobs/overview",{signal:AbortSignal.timeout(2000),cache:"no-store"});if(r.ok){const d=await r.json();flink=d.jobs?.map((j:{name:string;state:string; jid:string})=>({name:j.name,state:j.state,id:j.jid}));}}catch{}
 let archived=null;
 try{
  const [catalog,cdc,airflow]=await Promise.all([json("operations/catalog.json"),rows("operations/web_index/cdc.json"),readFile(path.join(root,"audit/sprint2_5/evidence/airflow_implementation_run2_state.json"),"utf8").then(value=>JSON.parse(value.replace(/^\uFEFF/,"")))]);
  const count=(name:string)=>catalog.tables.find((t:{table:string})=>t.table===name)?.rows??null;
  archived={cdcRecords:cdc.length,cdcLastOffset:cdc.length?Math.max(...cdc.map(r=>r.offset)):null,flinkWindows:count("bronze/flink_events/traffic_windows"),flinkAlerts:count("bronze/flink_events/alerts"),streamBronze:count("bronze/opensky_stream"),streamGold:count("gold/fact_flight_observation"),airflowRun:{id:airflow.run.run_id,state:airflow.run.state,end:airflow.run.end_date,success:airflow.tasks.filter((t:{state:string})=>t.state==="success").length,tasks:airflow.tasks.length}};
 }catch{}
 return {prom,flink,archived,checkedAt:new Date().toISOString()};
}
export async function overview() {
  const [manifest,cube,catalog,positions,alerts,checks,hourly]=await Promise.all([
    json("bi/manifest.json"),json("bi/cube_manifest.json"),json("operations/catalog.json"),
    rows("operations/positions.json"),rows("operations/alerts.json"),quality(),rows("operations/web_index/hourly.json")
  ]);
  const latest=positions.reduce((max,p)=>Math.max(max,p.position_time),0);
  return {baseline:cube.baseline,sources:cube.source_counts,airports:manifest.dim_airport.rows,
    metar:catalog.tables.find((t:{table:string})=>t.table==="silver/metar")?.rows ?? catalog.tables.find((t:{table:string})=>t.table.includes("silver/")&&t.table.includes("metar")&&!t.table.includes("quarantine"))?.rows,
    alerts:alerts.length,latest,checks,hourly,aircraft: new Set(positions.map(p=>p.icao24)).size, generatedAt:new Date().toISOString()};
}

