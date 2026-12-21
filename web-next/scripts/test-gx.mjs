import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const base="http://127.0.0.1:3001",out="../audit/sprint3_2a/evidence",results=[],errors=[],bad=[],external=[],assetResponses=new Set();
const browser=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]});
const page=await browser.newPage({viewport:{width:1600,height:1000}});
await page.route("**/*",route=>{const u=route.request().url();if(u.startsWith(base)||u.startsWith("data:")||u.startsWith("blob:"))return route.continue();external.push(u);return route.abort();});
page.on("pageerror",e=>errors.push({url:page.url(),message:e.message}));
page.on("console",m=>{if(m.type()==="error")errors.push({url:page.url(),message:m.text()})});
page.on("response",r=>{if(r.status()>=400)bad.push({url:r.url(),status:r.status()});if(r.url().includes("/gx/vendor/")||r.url().includes("/gx/static/"))assetResponses.add(r.url().split("?")[0]);});
const manifest=await (await page.request.get(base+"/api/data/gxQuality")).json();
const save=()=>fs.writeFile(out+"/browser_gx.json",JSON.stringify({results,errors,bad,external,assets:[...assetResponses]},null,2));
async function closeWalkthrough(){
 const modal=page.locator(".ge-walkthrough-modal.show");
 if(await modal.count()){await modal.locator("button.close").first().click();await modal.waitFor({state:"hidden"});}
 await page.locator("img").first().waitFor({state:"attached"});
 if(await page.locator("img").evaluateAll(images=>images.some(img=>img.complete&&!img.naturalWidth)))throw Error("Broken image");
}
async function scenario(name,fn){try{await fn();results.push({name,status:"PASS"});}catch(e){results.push({name,status:"FAIL",message:String(e).slice(0,1500)});}await save();console.log(JSON.stringify(results.at(-1)));}
await scenario("GX index native",async()=>{
 await page.goto(base+manifest.index,{waitUntil:"networkidle"});
 await closeWalkthrough();
 await page.getByText("Validation Results",{exact:true}).first().waitFor();
 await page.locator("table tbody tr").first().waitFor();
 if(await page.locator("table tbody tr").count()<6)throw Error("Index contains fewer than six rows");
 await page.screenshot({path:out+"/gx_index.png",fullPage:true});
});
for(const r of manifest.native){
 await scenario(r.dataset,async()=>{
  const res=await page.goto(base+r.url,{waitUntil:"networkidle"});
  await closeWalkthrough();
  if(res.status()!==200)throw Error("HTTP "+res.status());
  await page.getByText("Evaluated Expectations",{exact:true}).waitFor();
  const value=await page.getByText("Successful Expectations",{exact:true}).locator("xpath=ancestor::tr").locator("td").last().innerText();
  const fails=await page.getByText("Unsuccessful Expectations",{exact:true}).locator("xpath=ancestor::tr").locator("td").last().innerText();
  if(Number(value)!==r.statistics.successful_expectations||Number(fails)!==r.statistics.unsuccessful_expectations)throw Error("Native rendered statistics inconsistent");
  await page.screenshot({path:out+"/gx_"+r.dataset+".png",fullPage:true});
  const suite=page.locator("a[href*='expectations']").filter({hasText:r.identifier[0]}).first();
  if(await suite.count()){await suite.click();await page.waitForURL(/\/gx\/expectations\//);await page.locator("body").waitFor();}
 });
}
await scenario("Next quality dashboard",async()=>{
 await page.goto(base+"/governance");await page.locator(".quality-grid article").first().waitFor();
 if(await page.locator(".quality-grid article").count()!==6)throw Error("Six cards expected");
 await page.getByRole("link",{name:"Open Great Expectations Data Docs"}).waitFor();
 const totals=await page.locator(".kpis").first().innerText();if(!totals.includes("36")||!totals.includes("19"))throw Error("KPI mismatch");
 const links=await page.getByRole("link",{name:"Rapport GX"}).count();if(links!==6)throw Error("Six native links expected");
 await page.getByRole("button",{name:"metar Validité"}).click();
 if(await page.locator(".gx-check").count()!==2)throw Error("Matrix filter count");
 await page.getByLabel("Échecs uniquement").check();await page.getByText("Aucun contrôle en échec",{exact:false}).waitFor();
 await page.getByLabel("Échecs uniquement").uncheck();await page.getByLabel("Dataset qualité").selectOption("");await page.getByLabel("Catégorie qualité").selectOption("");
 if(await page.locator(".gx-history tbody tr").count()!==18)throw Error("18 retained runs expected");
 await page.getByText("latitude hors bornes [-90, 90] ou absente",{exact:true}).first().waitFor();
 await page.screenshot({path:out+"/quality_dashboard.png",fullPage:true});
 await page.setViewportSize({width:390,height:844});await page.waitForTimeout(400);
 if(await page.evaluate(()=>document.documentElement.scrollWidth>innerWidth+2))throw Error("Mobile overflow");
 await page.screenshot({path:out+"/quality_mobile.png",fullPage:true});await page.setViewportSize({width:1600,height:1000});
});
await browser.close();await save();
if(results.some(r=>r.status==="FAIL")||errors.length||bad.length||external.length)process.exitCode=1;
