import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const base="http://127.0.0.1:3001",out="../audit/sprint3_6/evidence";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000},acceptDownloads:true});
const only=process.env.AEROWATCH_ML_SCENARIO,prior=only?JSON.parse(await fs.readFile(out+"/browser_ml.json","utf8")):null;
const results=(prior?.results??[]).filter(r=>r.name!==only),errors=[],responses=prior?.responses??[];
page.on("pageerror",e=>errors.push(e.message));
page.on("response",async r=>{if(r.url().endsWith("/api/ml")&&r.request().method()==="POST"){try{const d=await r.json();responses.push({status:r.status(),action:r.request().postDataJSON().action,model:r.request().postDataJSON().model,response_ms:d.response_ms,error:d.error});}catch{}}});
const assert=(value,message)=>{if(!value)throw Error(message)};
const save=()=>fs.writeFile(out+"/browser_ml.json",JSON.stringify({results,errors,responses},null,2));
async function capture(name){await page.evaluate(()=>window.scrollTo(0,0));await page.waitForTimeout(250);await page.screenshot({path:out+"/"+name+".png",fullPage:true})}
async function scenario(name,fn){if(only&&name!==only)return;try{await fn();results.push({name,status:"PASS"});}catch(e){results.push({name,status:"FAIL",error:String(e).slice(0,1500),url:page.url()});await capture(name+"_failure").catch(()=>{});}await save();console.log(JSON.stringify(results.at(-1)));}
const go=path=>page.goto(base+path,{waitUntil:"domcontentloaded"});
const ml=async q=>{const r=await page.request.post(base+"/api/ml",{data:q});assert(r.ok(),"ML API "+r.status());return r.json()};
const stream=await ml({action:"list",model:"flux",limit:1}),history=await ml({action:"list",model:"historique",limit:1});
const real=stream.items[0],hist=history.items[0];
await scenario("01_models_and_kpi",async()=>{
 await go("/ai");await page.waitForFunction(()=>document.querySelectorAll(".cluster-legend").length===2);
 const strong=await page.locator(".ml-kpis strong").allTextContents();assert(strong.some(v=>v.replace(/\s/g,"")==="144126"),"Train count missing");
 assert(await page.locator(".ml-kpis strong").evaluateAll(nodes=>nodes.every(n=>n.scrollWidth<=n.clientWidth+1)),"KPI overflow");
 await page.getByText("Silhouette test",{exact:true}).first().waitFor();await page.getByText("Localisation des segments atypiques",{exact:true}).waitFor();await page.locator(".geo-event.ml").first().waitFor({state:"attached"});await capture("models_and_clusters");
 await page.setViewportSize({width:390,height:844});await page.waitForTimeout(300);assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),"Mobile width");assert(await page.locator(".ml-kpis strong").evaluateAll(nodes=>nodes.every(n=>n.scrollWidth<=n.clientWidth+1)),"Mobile KPI overflow");await capture("ai_mobile");await page.setViewportSize({width:1600,height:1000});
});
await scenario("02_pca_filter_zoom_selection",async()=>{
 await go("/ai");await page.waitForFunction(()=>document.querySelectorAll(".cluster-legend").length===2);
 const cluster=page.locator(".cluster-legend").last().locator("button").first();await cluster.click();assert(await cluster.getAttribute("aria-pressed")==="false","Cluster hide");await cluster.click();assert(await cluster.getAttribute("aria-pressed")==="true","Cluster restore");
 await page.getByLabel("Filtre PCA historique").fill("44846f");await page.getByLabel("Zoom PCA historique").selectOption("2");
 const panel=page.locator(".panel").filter({has:page.getByRole("heading",{name:"Projection PCA · Historique · 2019"})});
 const symbol=panel.locator(".recharts-scatter-symbol").first();await symbol.waitFor();await symbol.click({force:true});
 await panel.getByRole("button",{name:"Expliquer ce segment"}).waitFor();await capture("pca_selection");await panel.getByRole("button",{name:"Expliquer ce segment"}).click();await page.getByText("Score réconcilié",{exact:true}).waitFor();await capture("pca_explanation");
});
await scenario("03_investigation_filter_csv",async()=>{
 await go("/ai?mlTab=investigation&mlModel=flux");await page.getByRole("button",{name:"Appliquer les filtres"}).waitFor();
 await page.getByLabel("Cluster investigation").selectOption(String(real.prediction));await page.getByLabel("ICAO24 investigation").fill(real.icao24);await page.getByLabel("Début investigation").fill(real.end_utc.slice(0,10));await page.getByLabel("Fin investigation").fill(real.end_utc.slice(0,10));await page.getByLabel("Score min investigation").fill(String(real.score_atypicite-0.000001));
 await page.getByRole("button",{name:"Appliquer les filtres"}).click();await page.waitForFunction(id=>document.querySelector(".ml-ranking tbody")?.textContent?.includes(id)&&document.querySelectorAll(".ml-ranking tbody tr").length===1,real.icao24);
 await page.reload();await page.locator(".ml-ranking tbody tr").first().waitFor();assert(await page.getByLabel("ICAO24 investigation").inputValue()===real.icao24,"Filter reload");
 await page.locator(".ml-ranking tbody tr").first().click();await page.getByRole("button",{name:"Expliquer ce segment"}).waitFor();await capture("investigation");
 const download=page.waitForEvent("download");await page.getByRole("button",{name:"Exporter CSV · page affichée"}).click();const file=await download;await file.saveAs(out+"/filtered_segments.csv");assert((await fs.readFile(out+"/filtered_segments.csv","utf8")).includes(real.id),"CSV identity");
 await page.getByRole("button",{name:"Expliquer",exact:true}).click();await page.getByText("Score réconcilié",{exact:true}).waitFor();await capture("stream_explain");
 await page.getByRole("button",{name:"Retour à l’investigation"}).click();await page.locator(".ml-ranking tbody tr").first().waitFor();assert(await page.getByLabel("ICAO24 investigation").inputValue()===real.icao24,"Filter after return");
});
await scenario("04_historical_explain_nav",async()=>{
 await go("/ai?mlTab=explain&mlModel=historique&mlSegment="+encodeURIComponent(hist.id));await page.getByText("Score réconcilié",{exact:true}).waitFor();await capture("historical_explain");
 const replay=page.getByRole("link",{name:"Rejouer le segment"}),target=new URL(await replay.getAttribute("href"),base);
 assert(Number(target.searchParams.get("segment_start"))===hist.segment_start&&Number(target.searchParams.get("segment_end"))===hist.segment_end,"Exact historical window");
 await replay.click();await page.waitForURL("**/replay?**");await page.locator(".replay-info").waitFor();assert(new URL(page.url()).searchParams.get("segment_id")===hist.id,"Native feature_id");
 await page.goBack();await page.getByText("Score réconcilié",{exact:true}).waitFor();
 await page.getByRole("link",{name:"Aircraft Intelligence",exact:true}).last().click();await page.waitForURL("**/aircraft?**");await page.locator(".replay-info").waitFor();
 await page.goBack();await page.getByText("Score réconcilié",{exact:true}).waitFor();
 await page.getByRole("link",{name:"Radar · positions du jour"}).click();await page.waitForURL("**/live?**");await page.waitForFunction(()=>document.querySelectorAll(".plane-marker").length>=1);assert(new URL(page.url()).searchParams.get("geoIcao")===hist.icao24,"Radar target ICAO");
});
await scenario("05_stream_simulation_and_alerts",async()=>{
 await go("/ai?mlTab=explain&mlModel=flux&mlSegment="+encodeURIComponent(real.id));await page.getByText("Score réconcilié",{exact:true}).waitFor();
 const e=await ml({action:"explain",model:"flux",id:real.id});assert(e.alerts.length>0,"Real matched alerts");
 assert(await page.getByRole("link",{name:"Investiguer",exact:true}).count()===e.alerts.length,"Alert associations UI");
 await page.getByRole("button",{name:"Calculer la simulation"}).click();await page.locator(".ml-simulation").waitFor();const baseline=await page.locator(".ml-simulation strong").allTextContents();
 assert(Number(baseline[0])===e.actual.cluster&&Math.abs(Number(baseline[1].replace(",","."))-e.actual.distance)<.001,"Simulation baseline");
 const field=e.actual.contributions[0];await page.getByLabel("Simulation "+field.key).fill(String(field.raw+2*field.std));await page.getByRole("button",{name:"Calculer la simulation"}).click();await page.locator(".ml-simulation").waitFor();await capture("what_if_simulation");
 assert((await page.locator(".ml-simulation strong").allTextContents())[1]!==baseline[1],"Simulation changed");
 await page.getByRole("button",{name:"Réinitialiser les valeurs réelles"}).click();assert(!await page.locator(".ml-simulation").count(),"Reset simulation");await page.getByText("Score réconcilié",{exact:true}).waitFor();
});
await scenario("06_unknown_segment_and_empty",async()=>{
 await go("/ai?mlTab=investigation&mlModel=historique&mlIcao=ffffff");await page.getByText("Aucun segment correspondant aux filtres.",{exact:true}).waitFor();await capture("no_segments");
 await go("/ai?mlTab=explain&mlModel=historique&mlSegment=missing");await page.getByText("Segment absent ou identifiant ambigu",{exact:true}).waitFor();await capture("unknown_segment");
});
await browser.close();await save();if(results.some(r=>r.status!=="PASS")||errors.length)process.exitCode=1;
