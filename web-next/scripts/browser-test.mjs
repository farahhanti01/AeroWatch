import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1024}});
const results=[];
const failures=[];
page.on("pageerror",e=>failures.push(e.message));
for(const [name,url,selector] of [
 ["overview","/","text=Observations historiques"],["live","/live",".plane-marker"],["replay","/replay","input[type=range]"],["aircraft","/aircraft","input[type=range]"],["alerts","/alerts","text=Journal CDC"],["weather","/weather","text=Observations METAR"],["analytics","/analytics","text=Cube analytique Spark SQL"],["ai","/ai","text=Scores d’atypicité"],["governance","/governance","text=Catalogue Delta"],["health","/health","text=Disponibilité HTTP"]
].filter(([name])=>!process.env.ONLY_MAP || ["overview","live","replay","aircraft"].includes(name))){
 try{
  await page.goto("http://127.0.0.1:3001"+url,{waitUntil:"domcontentloaded"});
  await page.locator(selector).first().waitFor({timeout:15000});
  await page.waitForTimeout(1200); if(["overview","live","replay","aircraft"].includes(name))await page.locator('.leaflet-overlay-pane path:not([d="M0 0"])').first().waitFor({timeout:10000});
  if(name==="live"){await page.locator(".plane-marker").first().click({force:true});await page.waitForTimeout(700); if(await page.locator(".aircraft-list button.selected").count()!==1)throw Error("Sélection marqueur échouée");}
  if(name==="replay" || name==="aircraft"){await page.getByRole("button",{name:"Lecture"}).click();await page.getByRole("button",{name:"Pause"}).click();await page.locator("input[type=range]").fill("1");} if(name==="analytics"){await page.getByLabel("Niveau grouping_mask").selectOption("0");await page.waitForTimeout(300);}
  if(name==="governance"){await page.getByLabel("Couche").selectOption("gold");}
  await page.screenshot({path:"../audit/sprint3/evidence/"+name+".png",fullPage:true});
  results.push({name,status:"PASS",title:await page.title(),errorText:await page.locator(".error").allTextContents()});
 }catch(error){results.push({name,status:"FAIL",error:String(error)});}
}
const api={};
for(const name of ["overview","positions","alerts","weather?page=1&size=25","catalog","cube","rollup","grouping","rules","cdc","streamML","historicalML","streamScores","historicalScores","health","track?icao24=invalid","unknown"]){
 const response=await page.request.get("http://127.0.0.1:3001/api/data/"+name);api[name]={status:response.status(),data:await response.json()};
 if(Array.isArray(api[name].data))api[name].data={rows:api[name].data.length};
 if(name==="catalog")api[name].data={tables:api[name].data.tables?.length};
}
await fs.writeFile("../audit/sprint3/evidence/browser_tests.json",JSON.stringify({results,failures,api},null,2));
await page.setViewportSize({width:390,height:844}); await page.goto("http://127.0.0.1:3001");await page.locator(".kpi").first().waitFor();await page.screenshot({path:"../audit/sprint3/evidence/mobile.png",fullPage:true}); await browser.close();
console.log(JSON.stringify({results,failures},null,2));



