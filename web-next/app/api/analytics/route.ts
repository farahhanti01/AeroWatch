import {NextRequest,NextResponse} from "next/server";
import {execFile} from "node:child_process";
import {promisify} from "node:util";
import path from "node:path";
import {performance} from "node:perf_hooks";

export const dynamic="force-dynamic";
export const runtime="nodejs";
const execute=promisify(execFile);
const python=path.join(process.cwd(),".data-venv",process.platform==="win32"?"Scripts/python.exe":"bin/python");
const script=path.join(process.cwd(),"scripts/analytics_engine.py");
let active=0;
let cachedCatalog:unknown;

async function worker(argument:string){
 if(active>=2)return NextResponse.json({error:"Deux analyses sont déjà en cours. Réessayez."},{status:429});
 active++;
 const start=performance.now();
 try{
  const {stdout}=await execute(python,[script,argument],{timeout:25000,maxBuffer:4*1024*1024,windowsHide:true,encoding:"utf8"});
  const result=JSON.parse(stdout);
  if(result.error)return NextResponse.json({error:result.error},{status:result.status===400?400:503});
  if(argument==="--catalog")cachedCatalog=result;
  return NextResponse.json({...result,response_ms:Math.round(performance.now()-start)},{headers:{"Cache-Control":"no-store"}});
 }catch{
  return NextResponse.json({error:"Moteur analytique indisponible ou délai dépassé."},{status:503});
 }finally{active--;}
}
export async function GET(){
 return cachedCatalog?NextResponse.json(cachedCatalog):worker("--catalog");
}
export async function POST(request:NextRequest){
 try{
  const body=await request.text();
  if(body.length>12000)return NextResponse.json({error:"Requête trop volumineuse."},{status:413});
  const q=JSON.parse(body);
  if(!q||typeof q!=="object"||Array.isArray(q))return NextResponse.json({error:"Requête invalide."},{status:400});
  return worker(JSON.stringify(q));
 }catch{return NextResponse.json({error:"JSON invalide."},{status:400});}
}
