import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000},acceptDownloads:true});
const base="http://127.0.0.1:3001",out="../audit/sprint3_6/evidence";
const only=process.env.AEROWATCH_REGRESSION_SCENARIO,previous=only?JSON.parse(await fs.readFile(out+"/browser_regression.json","utf8")):null;
const results=(previous?.results??[]).filter(r=>r.name!==only),errors=[...(previous?.errors??[])],requests=[...(previous?.requests??[])];
const save=()=>fs.writeFile(out+"/browser_regression.json",JSON.stringify({results,errors,requests},null,2));
page.on("pageerror",e=>errors.push({page:page.url(),message:e.message}));
page.on("console",m=>{if(m.type()==="error")errors.push({page:page.url(),message:m.text()});});
page.on("response",r=>{if(r.url().includes("/api/data/")&&r.status()>=400)requests.push({url:r.url(),status:r.status()});});
async function test(name,path,selector,interact){
 if(only&&name!==only)return;
 try{
  await page.goto(base+path,{waitUntil:"domcontentloaded"});if(path==="/analytics")await page.getByRole("tab",{name:"OLAP Explorer"}).click();await page.locator(selector).first().waitFor({timeout:18000});
  await page.waitForTimeout(750);await interact();
  const palette=await page.evaluate(()=>({bg:getComputedStyle(document.body).backgroundColor,text:getComputedStyle(document.body).color}));if(palette.bg!=="rgb(244, 241, 232)"||palette.text!=="rgb(32, 43, 39)")throw Error("Palette "+JSON.stringify(palette));
  const displayedErrors=await page.locator(".error").allTextContents();if(displayedErrors.length)throw Error(displayedErrors.join(","));
  await page.evaluate(()=>window.scrollTo(0,0));await page.waitForTimeout(150);await page.screenshot({path:out+"/"+name+".png",fullPage:true});
  await page.setViewportSize({width:390,height:844});await page.waitForTimeout(400);
  if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+2))throw Error("Mobile overflow");
  
  await page.setViewportSize({width:1600,height:1000});
  results.push({name,status:"PASS"});
 }catch(e){results.push({name,status:"FAIL",error:String(e).slice(0,1000)});await page.setViewportSize({width:1600,height:1000});await page.screenshot({path:out+"/"+name+"_failure.png",fullPage:true}).catch(()=>{});}
 await save();console.log(JSON.stringify(results.at(-1)));
}
await test("01_command","/",".plane-marker",async()=>{if(await page.locator(".plane-marker").count()!==33)throw Error("33 appareils attendus");await page.locator(".event").first().waitFor();if(!(await page.locator(".kpis").first().innerText()).includes("267"))throw Error("KPI absent");});
await test("02_radar","/live",".plane-marker",async()=>{await page.getByRole("button",{name:"Rétracter le panneau"}).click();await page.getByRole("button",{name:"Afficher les appareils"}).click();await page.getByPlaceholder("ICAO24 ou callsign").fill("495150");await page.waitForTimeout(200);if(await page.locator(".plane-marker").count()!==1)throw Error("Recherche");await page.getByPlaceholder("ICAO24 ou callsign").clear();await page.getByLabel("Mode radar").selectOption("live");await page.getByText("LIVE INDISPONIBLE",{exact:true}).waitFor();if(await page.locator(".plane-marker").count())throw Error("Snapshot présenté en live");await page.getByLabel("Mode radar").selectOption("snapshot");await page.locator(".plane-marker").first().waitFor();await page.getByLabel("Aéroports",{exact:true}).click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("airports")==="1");await page.getByLabel("METAR Maroc").click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("metar")==="1");await page.getByLabel("Densité",{exact:false}).click();await page.waitForFunction(()=>new URL(location.href).searchParams.get("density")==="1");await page.locator(".plane-marker").first().click({force:true});await page.locator(".aircraft-list button.selected").waitFor();await page.getByRole("button",{name:"Plein écran",exact:true}).click();await page.waitForFunction(()=>!!document.fullscreenElement);await page.getByRole("button",{name:"Quitter le plein écran",exact:true}).click();await page.waitForFunction(()=>!document.fullscreenElement);});
await test("03_replay","/replay","input[type=range]",async()=>{await page.getByRole("button",{name:"Lecture"}).click();await page.getByRole("button",{name:"Pause"}).click();await page.locator("input[type=range]").fill("1");const download=page.waitForEvent("download");await page.getByRole("button",{name:"GeoJSON",exact:true}).click();const file=await download;await file.saveAs(out+"/replay.geojson");const d=JSON.parse(await fs.readFile(out+"/replay.geojson","utf8"));if(d.type!=="FeatureCollection"||!d.features.length)throw Error("GeoJSON invalide");});
await test("04_aircraft","/aircraft?icao24=495150","input[type=range]",async()=>{await page.getByText("Profil de vitesse",{exact:false}).first().waitFor();await page.getByText("Dernière météo associée").waitFor();});
await test("05_alerts","/alerts",".event",async()=>{await page.locator(".event").first().click();await page.getByText("Détail de l’événement").waitFor();if(!await page.locator(".timeline-event").count())throw Error("CDC absent");});
await test("06_weather","/weather",".leaflet-container",async()=>{await page.getByLabel("Région",{exact:true}).selectOption("morocco");await page.waitForTimeout(450);await page.getByLabel("Code station").selectOption("GMMN");await page.locator(".metar-code").waitFor();await page.getByPlaceholder("Rechercher…").fill("GMMN");await page.waitForTimeout(350);if(!await page.locator("tbody tr").count())throw Error("METAR GMMN");});
await test("07_analytics","/analytics",".heat-grid",async()=>{await page.getByLabel("Niveau grouping_mask").selectOption("0");await page.waitForTimeout(350);if(!(await page.locator(".kpis").first().innerText()).includes("—"))throw Error("Distincts cumulés");await page.locator(".heat-grid button:not(:disabled)").first().click();await page.waitForTimeout(200);});
await test("08_ai","/ai",".cluster-legend",async()=>{await page.waitForFunction(()=>document.querySelectorAll(".cluster-legend").length===2);await page.locator(".cluster-profiles").first().waitFor();const cluster=page.locator(".cluster-legend button").first();await cluster.click();if(await cluster.getAttribute("aria-pressed")!=="false")throw Error("PCA filtre");await cluster.click();});
await test("09_lakehouse","/lakehouse",".catalog-card",async()=>{if(await page.locator(".catalog-card").count()!==36)throw Error("Catalogue incomplet");await page.getByLabel("Couche").selectOption("gold");await page.locator(".catalog-card").first().click();await page.locator(".lineage-node.active").waitFor();});
await test("10_governance","/governance",".quality-grid article",async()=>{await page.getByLabel("Échecs uniquement").click();await page.getByText("Aucun contrôle en échec",{exact:false}).waitFor();await page.getByLabel("Échecs uniquement").click();const links=await page.getByRole("link",{name:/^(Rapport GX|Open Great Expectations Data Docs)$/}).evaluateAll(nodes=>nodes.map(a=>a.href));if(links.length!==7)throw Error("GX liens");for(const link of links){if((await page.request.get(link)).status()!==200)throw Error("GX HTTP");}});
await test("11_pipeline","/health",".health-cards article",async()=>{await page.locator(".pipeline button").first().click();await page.getByText("Métriques Prometheus",{exact:true}).waitFor();});
if(!only){
const api={};for(const resource of ["overview","positions","alerts","catalog","weatherStations?region=morocco","weatherV2?page=1&size=12","pcaStream","pcaHistory","cube","health","metrics","livePositions","aircraftScores?icao24=495150"]){const r=await page.request.get(base+"/api/data/"+resource);const d=await r.json();api[resource]={status:r.status(),rows:Array.isArray(d)?d.length:d.rows??d.total??null};if(resource==="overview")api.overview.data={baseline:d.baseline,sources:d.sources,metar:d.metar,airports:d.airports,latest:d.latest};}
await fs.writeFile(out+"/api_regression.json",JSON.stringify(api,null,2));
for(const [resource,value] of Object.entries(api))if(value.status!==200)requests.push({resource,status:value.status});
// Navigation and tooltip target real controls.
await page.setViewportSize({width:390,height:844});
await page.goto(base);await page.locator(".mobile-menu").click();
await page.getByRole("link",{name:"Global Flight Radar"}).click();
await page.waitForURL("**/live");await page.locator(".plane-marker").first().waitFor();
if(await page.locator(".sidebar.open").count())throw Error("Mobile navigation");
await page.setViewportSize({width:1600,height:1000});
await page.getByRole("link",{name:"Aviation Command Center"}).click();
await page.waitForURL(u=>u.pathname==="/");await page.locator(".recharts-bar-rectangle").first().waitFor();
await page.locator(".recharts-bar-rectangle").first().hover();
await page.locator(".recharts-tooltip-wrapper").first().waitFor();
await fs.writeFile(out+"/navigation_regression.json",JSON.stringify({mobile:"PASS",desktop:"PASS",tooltip:"PASS"},null,2));
}
await browser.close();await save();
if(results.some(r=>r.status!=="PASS")||errors.length||requests.length)process.exitCode=1;
