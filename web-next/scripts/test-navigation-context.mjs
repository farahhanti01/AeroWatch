import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const base="http://127.0.0.1:3001",out="../audit/sprint3_3/evidence";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000}});
const only=process.env.AEROWATCH_CONTEXT_SCENARIO;const previous=only?JSON.parse(await fs.readFile(out+"/context_tests.json","utf8")):null;const results=(previous?.results??[]).filter(r=>r.name!==only),errors=[],requests=[];
page.on("pageerror",e=>errors.push(e.message));
page.on("response",r=>{if(r.url().includes("/api/data/")&&r.status()>=400)requests.push({url:r.url(),status:r.status()})});
const api=async name=>(await page.request.get(base+"/api/data/"+name)).json();
const url=(path,query)=>base+path+"?"+new URLSearchParams(query);
const value=key=>new URL(page.url()).searchParams.get(key);
const assert=(ok,message)=>{if(!ok)throw Error(message)};
const ready=async(selector)=>page.locator(selector).first().waitFor({timeout:15000});
const go=async(path)=>page.goto(path,{waitUntil:"domcontentloaded"});
const capture=async name=>{await page.evaluate(()=>window.scrollTo(0,0));await page.screenshot({path:out+"/"+name+".png",fullPage:true});};
const save=()=>fs.writeFile(out+"/context_tests.json",JSON.stringify({results,errors,requests},null,2));
async function scenario(name,fn){if(only&&name!==only)return;try{await fn();results.push({name,status:"PASS"});}catch(e){results.push({name,status:"FAIL",error:String(e).slice(0,1000),url:page.url()});await capture(name+"_failure").catch(()=>{});}await save();console.log(JSON.stringify(results.at(-1)));}
const [positions,alerts,dates,streamScores,historyScores,cube]=await Promise.all(["positions","alerts","dates","streamScores","historicalScores","cube"].map(api));
const byId=new Map();for(const p of positions){if(!byId.has(p.icao24)||byId.get(p.icao24).position_time<p.position_time)byId.set(p.icao24,p)}
const weather=[...byId.values()].find(r=>r.station_id&&r.observed_at);
await scenario("01_command_alert_replay_aircraft",async()=>{
 await go(base);await ready(".event");const event=page.locator(".event").first();const expected=new URL(await event.getAttribute("href"),base).searchParams.get("observation_id");
 assert(expected&&alerts.some(r=>r.observation_id===expected),"Command alert id");
 await event.click();await page.waitForURL("**/alerts?**");await ready(".event.selected");
 assert(value("observation_id")===expected,"Selected alert ID");
 await capture("alert_context");await page.getByRole("link",{name:"Flight Replay",exact:true}).click();await page.waitForURL("**/replay?**");await ready(".replay-info");
 assert(value("observation_id")===expected,"Replay observation URL");
 const track=await api("track?icao24="+value("icao24")+"&date="+value("date"));
 const index=track.findIndex(r=>r.observation_id===expected);assert(index>=0,"Observation in actual track");
 await page.waitForFunction(i=>Number(document.querySelector("input[aria-label=Timeline]")?.value)===i,index);
 await page.reload();await ready(".replay-info");await page.waitForFunction(i=>Number(document.querySelector("input[aria-label=Timeline]")?.value)===i,index);
 await capture("replay_context");
 await page.getByRole("link",{name:"Aircraft Intelligence",exact:true}).last().click();await page.waitForURL("**/aircraft?**");await ready(".replay-info");assert(value("observation_id")===expected,"Aircraft exact observation");
 await page.goBack();await page.waitForURL("**/replay?**");assert(value("observation_id")===expected,"Browser back");
});
await scenario("02_radar_weather_analytics",async()=>{
 assert(weather,"Real matched weather position missing");
 await go(url("/live",{icao24:weather.icao24}));await ready(".aircraft-list button.selected");await page.getByRole("link",{name:"METAR associé"}).waitFor();
 await page.getByLabel("Aéroports",{exact:true}).click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("airports")==="1");await page.reload();await ready(".aircraft-list button.selected");assert(await page.getByLabel("Aéroports",{exact:true}).isChecked(),"Radar layer not retained");
 await capture("radar_context");await page.getByRole("link",{name:"METAR associé"}).click();await page.waitForURL("**/weather?**");
 assert(value("station")===weather.station_id&&Date.parse(value("observed_at"))===Date.parse(weather.observed_at),"METAR association URL");
 await page.getByText("Rapport associé à l’observation sélectionnée (Snapshot).",{exact:true}).waitFor();await page.reload();await page.getByText("Rapport associé à l’observation sélectionnée (Snapshot).",{exact:true}).waitFor();
 await capture("weather_context");
 await page.getByRole("link",{name:"Traffic Analytics",exact:true}).click();await page.waitForURL("**/analytics?**");
 assert(value("source")===weather.source&&value("region")===weather.region_id&&value("date")===weather.position_at.slice(0,10),"OLAP context");
 await ready(".kpis");const expectedPositions=cube.filter(r=>r.grouping_mask===0&&r.source===weather.source&&r.region_id===weather.region_id&&r.jour_utc===weather.position_at.slice(0,10)).reduce((n,r)=>n+r.position_count,0);assert(expectedPositions>0,"Gold cell absent");await page.waitForFunction(n=>Number(document.querySelector(".kpi strong")?.textContent?.replace(/[^0-9]/g,""))===n,expectedPositions);await capture("analytics_context");
 await page.reload();await ready(".kpis");assert(await page.locator(".filters select").nth(2).inputValue()===weather.source,"OLAP source reload");
 const expectedCount=new Set(positions.filter(r=>r.source===weather.source&&r.region_id===weather.region_id&&r.position_at.slice(0,10)===weather.position_at.slice(0,10)).map(r=>r.icao24)).size;
 await page.getByRole("link",{name:"Radar du périmètre"}).click();await page.waitForURL("**/live?**");await ready(".plane-marker");await page.waitForFunction(n=>document.querySelectorAll(".plane-marker").length===n,expectedCount);assert(value("radarScope")==="1","Radar scope");await capture("radar_scope");
});
await scenario("03_ai_streaming_segment",async()=>{
 const score=streamScores[0];await go(url("/ai",{icao24:score.icao24}));await ready(".cluster-legend");await page.getByRole("link",{name:"Rejouer le segment"}).first().click();await page.waitForURL("**/replay?**");await ready(".replay-info");
 assert(value("segment_id")?.includes(score.icao24)&&value("source")==="flux","Segment identity/source");assert(Number(value("segment_end"))===Date.parse(score.fin_utc)/1000,"Segment end");
 const track=await api("track?icao24="+score.icao24);
 const count=track.filter(r=>r.source==="flux"&&r.position_time>=Date.parse(score.debut_utc)/1000&&r.position_time<=Date.parse(score.fin_utc)/1000).length;
 assert(count>0,"No real segment observations");await page.waitForFunction(n=>Number(document.querySelector("input[aria-label=Timeline]")?.max)===n-1,count);await capture("segment_context");
 await page.getByRole("button",{name:"Afficher la journée entière"}).click();assert(!value("segment_id"),"Clear segment");
});
await scenario("04_historical_segment_and_available_date",async()=>{
 const score=historyScores[0];await go(url("/ai",{icao24:score.icao24}));await ready(".cluster-legend");await page.getByRole("link",{name:"Rejouer le segment"}).first().click();await page.waitForURL("**/replay?**");await ready(".replay-info");assert(value("source")==="historique"&&Number(value("segment_end"))===score.position_time,"Historical segment ID");await capture("historical_context");
 const other=Object.entries(dates).find(([,ids],i)=>i>0&&ids.some(id=>!Object.values(dates)[0].includes(id)));const id=other[1].find(id=>!Object.values(dates)[0].includes(id));
 await go(url("/replay",{icao24:id}));await ready(".replay-info");assert((await page.getByLabel("Date UTC").inputValue())!==Object.keys(dates)[0],"Available date fallback");
});
await scenario("05_unavailable_and_live",async()=>{
 const id="ffffff";assert(!Object.values(dates).some(ids=>ids.includes(id)),"Test ID exists");
 await go(url("/replay",{icao24:id,date:Object.keys(dates)[0]}));await page.getByText("Aucune trajectoire disponible pour cet appareil et cette sélection.",{exact:true}).waitFor();assert(await page.getByRole("button",{name:"Lecture"}).isDisabled(),"Play enabled empty");
 await capture("unavailable_context");
 await go(url("/ai",{icao24:id}));await page.getByText("Aucun score ML disponible pour cet appareil.",{exact:true}).waitFor();
 await go(base+"/live");await ready(".plane-marker");await page.getByLabel("Mode radar").selectOption("live");await page.getByText("LIVE INDISPONIBLE",{exact:true}).waitFor();await page.reload();await page.getByText("LIVE INDISPONIBLE",{exact:true}).waitFor();assert(await page.locator(".plane-marker").count()===0,"Snapshot masquerading as live");
});
await scenario("06_lakehouse_quality_pipeline",async()=>{
 await go(url("/lakehouse",{table:"silver/metar"}));await ready(".lineage-node.active");assert((await page.locator(".lineage-node.active").innerText()).includes("silver/metar"),"Wrong table");
 await page.getByRole("link",{name:"Data Quality & Governance",exact:true}).last().click();await page.waitForURL("**/governance?**");assert(value("dataset")==="metar","Dataset context");
 await ready(".gx-check");assert(await page.getByLabel("Dataset qualité").inputValue()==="metar","Quality filter");await capture("quality_context");
 await page.getByRole("link",{name:"Pipeline Observatory",exact:true}).last().click();await page.waitForURL("**/health?**");assert(value("service")==="Airflow","Service context");await ready(".pipeline button.selected");assert((await page.locator(".pipeline button.selected").innerText()).includes("Airflow"),"Wrong service");await page.reload();await ready(".pipeline button.selected");await capture("pipeline_context");
});
await scenario("07_mobile_context_navigation",async()=>{
 await page.setViewportSize({width:390,height:844});await go(url("/live",{icao24:weather.icao24}));await ready(".aircraft-list button.selected");
 assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),"Radar mobile overflow");
 await page.getByRole("link",{name:"METAR associé"}).click();await page.waitForURL("**/weather?**");await ready(".metar-code");
 assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),"Weather mobile overflow");
 await capture("mobile_context");await page.setViewportSize({width:1600,height:1000});
});
await browser.close();await save();if(results.some(r=>r.status==="FAIL")||errors.length||requests.length)process.exitCode=1;
