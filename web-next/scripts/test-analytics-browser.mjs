import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const base="http://127.0.0.1:3001",out="../audit/sprint3_4/evidence";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000},acceptDownloads:true});
const only=process.env.AEROWATCH_ANALYTICS_SCENARIO;const previous=only?JSON.parse(await fs.readFile(out+"/browser_analytics.json","utf8")):null;const results=(previous?.results??[]).filter(r=>r.name!==only),errors=[],responses=previous?.responses??[];
page.on("pageerror",e=>errors.push(e.message));
page.on("response",async r=>{if(r.url().endsWith("/api/analytics")&&r.request().method()==="POST"){try{const d=await r.json();responses.push({status:r.status(),duration_ms:d.duration_ms,response_ms:d.response_ms,count:d.count,error:d.error});}catch{}}});
const assert=(x,msg)=>{if(!x)throw Error(msg)};
const save=()=>fs.writeFile(out+"/browser_analytics.json",JSON.stringify({results,errors,responses},null,2));
async function scenario(name,fn){if(only&&name!==only)return;try{await fn();results.push({name,status:"PASS"});}catch(e){results.push({name,status:"FAIL",error:String(e).slice(0,1500),url:page.url()});await page.screenshot({path:out+"/"+name+"_failure.png",fullPage:true}).catch(()=>{});}await save();console.log(JSON.stringify(results.at(-1)));}
async function capture(name){await page.evaluate(()=>window.scrollTo(0,0));await page.waitForTimeout(350);await page.screenshot({path:out+"/"+name+".png",fullPage:true})}
async function studio(){await page.goto(base+"/analytics?tab=studio",{waitUntil:"domcontentloaded"});await page.getByLabel("Dataset Gold").waitFor()}
async function result(){await page.getByRole("heading",{name:"Résultats analytiques"}).waitFor({timeout:30000});await page.locator(".studio-meta").waitFor()}
async function preset(i){await page.goto(base+"/analytics?tab=studio&preset="+i,{waitUntil:"domcontentloaded"});await result()}
await scenario("01_catalog_builder_and_sql",async()=>{
 await studio();await page.getByRole("button",{name:"Run Analysis"}).click();await result();
 const rows=await page.locator(".panel").filter({has:page.getByRole("heading",{name:"Résultats analytiques"})}).locator("tbody").innerText();
 assert(rows.replace(/\s/g,"").includes("267280")&&rows.includes("88"),"Counts by source");
 await page.getByRole("button",{name:"View SQL"}).click();assert((await page.locator(".studio-sql").innerText()).includes("COUNT(DISTINCT icao24)"),"Executed SQL missing DISTINCT");
 await capture("studio_query");
});
await scenario("02_export_csv_saved",async()=>{
 const download=page.waitForEvent("download");await page.getByRole("button",{name:"Export CSV"}).click();const file=await download;await file.saveAs(out+"/analysis.csv");
 const content=await fs.readFile(out+"/analysis.csv","utf8");assert(content.includes('"267280"')&&content.includes('"88"'),"CSV counts");
 await page.getByLabel("Nom de l’analyse").fill("Recette trafic réel");await page.getByRole("button",{name:"Save Analysis"}).click();
 await page.getByRole("tab",{name:"Saved Analyses"}).click();await page.getByRole("heading",{name:"Recette trafic réel"}).waitFor();
 await page.reload();await page.getByRole("heading",{name:"Recette trafic réel"}).waitFor();await capture("saved_analyses");
 await page.getByRole("button",{name:"Recharger"}).click();await result();assert((await page.locator(".studio-meta").innerText()).includes("DuckDB")||await page.getByText("DuckDB",{exact:false}).count(),"Reload query");
});
await scenario("03_timeline_rolling_and_stacked",async()=>{
 await preset(0);await page.locator(".recharts-line").last().waitFor();await capture("traffic_timeseries");
 await page.getByLabel("Type de graphique").selectOption("stacked");await page.locator(".recharts-bar").first().waitFor();await capture("traffic_stacked");
 await preset(3);await page.locator(".recharts-line").last().waitFor();await page.getByRole("button",{name:"View SQL"}).click();assert((await page.locator(".studio-sql").innerText()).includes("LAG("),"LAG missing");await capture("rolling");
});
await scenario("04_coverage_and_histogram",async()=>{
 await preset(8);await page.locator(".recharts-bar").first().waitFor();await capture("coverage");
 await preset(5);await page.locator(".recharts-bar").first().waitFor();await capture("speed_histogram");
});
await scenario("05_heatmap_pivot",async()=>{
 await preset(12);await page.locator(".analytics-matrix button").first().waitFor();await page.locator(".analytics-matrix button").first().click();await capture("heatmap");
 await page.getByLabel("Type de graphique").selectOption("pivot");await page.locator(".analytics-matrix").waitFor();await capture("pivot");
});
await scenario("06_box_and_scatter",async()=>{
 await preset(10);await page.locator(".box-scroll svg").waitFor();await capture("cluster_boxplot");
 await preset(13);await page.locator(".recharts-scatter").first().waitFor();await capture("scatter");
});
await scenario("07_olap_and_drilldown",async()=>{
 await studio();await page.getByRole("tab",{name:"OLAP Explorer"}).click();await page.locator(".heat-grid button:not(:disabled)").first().waitFor();await page.locator(".heat-grid button:not(:disabled)").first().click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("mask")==="0");await capture("olap_explorer");
 await preset(12);await page.locator(".analytics-matrix button").first().waitFor();await page.locator(".analytics-matrix button").first().click();await page.getByRole("link",{name:"Explore Details"}).click();await page.waitForURL(u=>u.searchParams.get("tab")==="olap");await page.locator(".heat-grid").waitFor();
});
await scenario("08_invalid_and_empty",async()=>{
 const post=async body=>page.request.post(base+"/api/analytics",{data:body});
 const invalid=await post({dataset:"observations",dimensions:["source;DROP TABLE x"],measures:[{field:"positions",agg:"count"}]});assert(invalid.status()===400,"Invalid SQL dimensions");
 const bad=await post({dataset:"observations",dimensions:[],measures:[{field:"aircraft",agg:"sum"}]});assert(bad.status()===400,"Nonadditive sum allowed");
 const empty=await post({dataset:"observations",dimensions:["region"],measures:[{field:"positions",agg:"count"}],filters:{region:"' OR 1=1 --"}});assert(empty.status()===200&&(await empty.json()).count===0,"Bound injection not empty");
 await studio();await page.getByLabel("Région (ex. 33:-8)").fill("99:99");await page.getByRole("button",{name:"Run Analysis"}).click();await result();await page.getByText("Aucun groupe correspondant aux filtres.",{exact:true}).waitFor();await capture("empty");
});
await scenario("09_advanced_and_dynamic_builder",async()=>{
 await studio();await page.getByRole("tab",{name:"Advanced Analytics"}).click();
 const card=page.locator(".preset-grid article").filter({hasText:"Comparaison de périodes"});
 await card.getByRole("button",{name:"Configurer"}).click();await page.getByRole("button",{name:"Run Analysis"}).click();await result();
 const comparison=await page.locator(".panel").filter({has:page.getByRole("heading",{name:"Résultats analytiques"})}).innerText();
 assert(comparison.includes("Période A")&&comparison.includes("Période B")&&comparison.toLowerCase().includes("jours effectivement observés"),"Period comparison");
 await capture("period_comparison");
 await studio();await page.getByLabel("Dataset Gold").selectOption("windows");
 assert(await page.getByRole("combobox",{name:"Durée fenêtre (min)",exact:true}).inputValue()==="5","Window grain");
 assert(await page.getByLabel("Source",{exact:true}).count()===0,"Incompatible source filter exposed");
 await page.getByRole("button",{name:"Run Analysis"}).click();await result();await capture("window_dataset");
});
await scenario("10_mobile",async()=>{
 await page.setViewportSize({width:390,height:844});await preset(8);assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+2),"Mobile overflow");await capture("analytics_mobile");await page.setViewportSize({width:1600,height:1000});
});
await browser.close();await save();if(results.some(r=>r.status!=="PASS")||errors.length)process.exitCode=1;
