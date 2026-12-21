import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const base="http://127.0.0.1:3001",out="../audit/sprint3_5/evidence";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000},acceptDownloads:true});
const only=process.env.AEROWATCH_GEO_SCENARIO,previous=only?JSON.parse(await fs.readFile(out+"/browser_geo.json","utf8")):null;
const results=(previous?.results??[]).filter(r=>r.name!==only),errors=[],external=[],responses=previous?.responses??[];
const assert=(x,m)=>{if(!x)throw Error(m)};
let geoResponses=[];
page.on("pageerror",e=>errors.push(e.message));
await page.route("**/*",r=>r.request().url().startsWith(base)||r.request().url().startsWith("blob:")||r.request().url().startsWith("data:")?r.continue():(external.push(r.request().url()),r.abort()));
page.on("response",async r=>{if(r.url().endsWith("/api/geospatial")&&r.request().method()==="POST"){try{const data=await r.json(),q=r.request().postDataJSON();const item={status:r.status(),kind:q.kind,query_ms:data.query_ms,response_ms:data.response_ms,returned:data.returned,total:data.total,error:data.error};responses.push(item);geoResponses.push({q,data,status:r.status()});}catch{}}});
const api=async name=>(await page.request.get(base+"/api/data/"+name)).json();
const geo=async q=>{const r=await page.request.post(base+"/api/geospatial",{data:q});return {status:r.status(),data:await r.json()}};
const capture=async name=>{await page.evaluate(()=>window.scrollTo(0,0));await page.waitForTimeout(400);await page.screenshot({path:out+"/"+name+".png",fullPage:true})};
const save=()=>fs.writeFile(out+"/browser_geo.json",JSON.stringify({results,errors,external,responses},null,2));
async function scenario(name,fn){if(only&&name!==only)return;try{await fn();results.push({name,status:"PASS"});}catch(e){results.push({name,status:"FAIL",error:String(e).slice(0,1000),url:page.url()});await capture(name+"_failure").catch(()=>{});}await save();console.log(JSON.stringify(results.at(-1)));}
const ready=async selector=>page.locator(selector).first().waitFor({timeout:22000});
const go=async path=>page.goto(base+path,{waitUntil:"domcontentloaded"});
const positions=await api("positions");
await scenario("01_radar_local_layers_export",async()=>{
 await go("/live");await ready(".plane-marker");
 assert(await page.locator(".plane-marker").count()===33,"33 actual Snapshot aircraft");
 await page.getByText("Natural Earth 1:50m",{exact:true}).waitFor();await page.getByRole("button",{name:"Plein écran",exact:true}).click();await page.waitForFunction(()=>!!document.fullscreenElement);await page.getByRole("button",{name:"Quitter le plein écran",exact:true}).click();
 await page.getByLabel("Aéroports",{exact:true}).click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("airports")==="1");await ready(".geo-airport");
 await page.getByLabel("METAR Maroc").click();await ready(".geo-weather");
 await page.getByLabel("Alertes Flink",{exact:true}).click();await ready(".geo-event.alert");
 await page.getByLabel("Scores ML",{exact:true}).click();await ready(".geo-event.ml:visible");await capture("radar_layers");
 const download=page.waitForEvent("download");await page.getByRole("button",{name:"Exporter carte GeoJSON"}).click();const file=await download;await file.saveAs(out+"/filtered_map.geojson");const d=JSON.parse(await fs.readFile(out+"/filtered_map.geojson","utf8"));assert(d.type==="FeatureCollection"&&d.features.filter(f=>f.properties.kind==="observation").length===33,"GeoJSON observations");
});
await scenario("02_historical_viewport_cluster_filter",async()=>{
 await go("/live?geoSource=historique");await ready(".geo-metrics");await page.locator(".geo-cluster").first().waitFor({timeout:22000});const result=geoResponses.findLast(x=>x.q.kind==="points"&&x.status===200);
 assert(result&&result.data.returned<=350&&result.data.total.aircraft>=result.data.returned,"Bounded latest points");
 await capture("historical_radar");
 const count=geoResponses.length;await page.locator(".leaflet-control-zoom-in").click();await page.waitForTimeout(1600);assert(geoResponses.length>count,"Viewport query after zoom");
 await page.getByLabel("Altitude min (m) radar",{exact:true}).fill("1000");await page.getByText("Aucune position Snapshot ne correspond à la sélection.",{exact:true}).waitFor();await page.waitForFunction(()=>document.querySelector(".geo-metrics")?.textContent?.includes("0 observations"));assert(!await page.locator(".plane-marker").count(),"Historical altitude invented");await capture("history_missing_altitude");
});
await scenario("03_hex_heatmap_and_exact_drill",async()=>{
 await go("/analytics?tab=geo");await ready(".geo-cell");await capture("hex_density");
 await page.getByLabel("Forme de densité").selectOption("square");await page.waitForFunction(()=>document.querySelector(".geo-metrics")?.textContent?.includes("cellules"));await ready(".geo-cell");await page.waitForTimeout(600);await capture("heatmap_density");
 await page.getByLabel("Forme de densité").selectOption("hex");await page.waitForTimeout(1200);await ready(".geo-cell");
 await page.locator(".geo-cell").first().click({force:true});const link=page.getByRole("link",{name:"Explorer la cellule dans Analytics Studio"});await link.waitFor();const target=new URL(await link.getAttribute("href"),base);const cell=target.searchParams.get("geo_cell");
 const last=geoResponses.findLast(x=>x.status===200&&x.q.kind==="density"&&x.data.items.some(v=>v.cell===cell));const expected=last.data.items.find(v=>v.cell===cell);
 await link.click();await page.waitForURL(u=>u.searchParams.get("tab")==="studio"&&u.searchParams.has("geo_cell"));await page.getByRole("heading",{name:"Résultats analytiques"}).waitFor({timeout:30000});
 const values=await page.locator(".studio-kpis strong").allTextContents();assert(Number(values[0].replace(/[^0-9]/g,""))===expected.observations&&Number(values[1].replace(/[^0-9]/g,""))===expected.aircraft,"Exact geographic drill counts");await capture("cell_drilldown");
});
await scenario("04_replay_full_track_follow",async()=>{
 const groups=new Map();for(const p of positions)groups.set(p.icao24,(groups.get(p.icao24)??0)+1);const id=[...groups].sort((a,b)=>b[1]-a[1])[0][0];const track=await api("track?icao24="+id+"&date=2026-12-17");assert(track.length>2,"Replay test track too short");
 await go("/replay?icao24="+id+"&date=2026-12-17");await ready(".replay-info");await page.getByLabel("Couleur trajectoire replay").selectOption("speed");await page.getByLabel("Suivi automatique").click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("follow")==="0");await page.locator("input[aria-label=Timeline]").fill("1");await page.waitForTimeout(250);
 assert(await page.locator('path[stroke-dasharray="5 7"]').count()>0,"Remaining observed track not dashed");
 await page.getByRole("button",{name:"Observation suivante"}).click();await page.getByLabel("Suivi automatique").click();await page.waitForFunction(()=>!new URL(location.href).searchParams.has("follow"));await capture("replay_trajectory");
});
await scenario("05_weather_alerts_and_ml_locations",async()=>{
 await go("/weather");await ready(".geo-weather");await page.getByLabel("Région",{exact:true}).selectOption("morocco");await page.waitForTimeout(600);await page.getByLabel("Code station").selectOption("GMMN");await ready(".metar-code");await capture("weather_categories");
 await go("/alerts");await ready(".geo-event.alert");const alerts=await api("alerts");assert(await page.locator(".geo-event.alert").count()===alerts.filter(a=>positions.some(p=>p.observation_id===a.observation_id)).length,"Exact alert map count");await capture("alerts_map");
 await go("/ai");await ready(".geo-event.ml");assert(await page.locator(".geo-event.ml").count()===32,"32 located score endpoints");await page.getByLabel("Modèle cartographique").selectOption("flux");await page.waitForFunction(()=>document.querySelectorAll(".geo-event.ml").length===7);await capture("ml_map");
});
await scenario("06_offline_fallback_and_mobile",async()=>{
 const fallback=await browser.newPage({viewport:{width:1280,height:800}});
 await fallback.route("**/*",r=>r.request().url().includes("world-50m.geojson")||!r.request().url().startsWith(base)?r.abort():r.continue());
 await fallback.goto(base+"/live");await fallback.locator(".plane-marker").first().waitFor();await fallback.getByText("Natural Earth 1:110m",{exact:true}).waitFor();await fallback.screenshot({path:out+"/fallback.png",fullPage:true});await fallback.close();
 await page.setViewportSize({width:390,height:844});await go("/analytics?tab=geo");await ready(".geo-cell");assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),"Mobile overflow");await capture("geo_mobile");await page.setViewportSize({width:1600,height:1000});
});
await scenario("07_api_and_analytics_preserved",async()=>{
 const bad=await geo({kind:"density",sql:"DROP TABLE x"});assert(bad.status===400,"Unsafe SQL accepted");
 await go("/analytics?tab=studio&preset=8");await page.getByRole("heading",{name:"Résultats analytiques"}).waitFor({timeout:30000});assert((await page.locator(".studio-meta").innerText()).includes("fact_flight_observation v4"),"Analytics SQL snapshot missing");
 const baseline=await page.request.post(base+"/api/analytics",{data:{dataset:"observations",dimensions:[],measures:[{field:"positions",agg:"count"},{field:"aircraft",agg:"distinct"}]}});const b=await baseline.json();assert(b.rows[0].m0===267368&&b.rows[0].m1===2349,"Gold totals regression");
});
await browser.close();await save();if(results.some(r=>r.status!=="PASS")||errors.length||external.length)process.exitCode=1;
