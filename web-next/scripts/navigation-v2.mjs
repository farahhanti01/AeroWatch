import {chromium} from "@playwright/test";
import fs from "node:fs/promises";
const b=await chromium.launch({channel:"msedge",headless:true,args:["--disable-gpu"]}),p=await b.newPage({viewport:{width:390,height:844}});
const errors=[];p.on("pageerror",e=>errors.push(e.message));const base="http://127.0.0.1:3001";
await p.goto(base);await p.locator(".mobile-menu").click();await p.getByRole("link",{name:"Global Flight Radar"}).click();await p.waitForURL("**/live");await p.locator(".sidebar.open").waitFor({state:"detached"});await p.locator(".plane-marker").first().waitFor();if(!p.url().endsWith("/live")||await p.locator(".sidebar.open").count())throw Error("Mobile navigation");
await p.setViewportSize({width:1440,height:900});await p.getByRole("link",{name:"Aviation Command Center"}).click();await p.waitForURL(base+"/");await p.locator(".kpi").first().waitFor();
await p.locator(".recharts-surface").first().hover({position:{x:125,y:80}});if(!await p.locator(".recharts-tooltip-wrapper").count())throw Error("Tooltip absent");
await p.getByRole("link",{name:"Data Lakehouse Explorer"}).click();await p.waitForURL("**/lakehouse");await p.locator(".catalog-card").first().waitFor();
await fs.writeFile("../audit/sprint3_1/evidence/navigation_v2.json",JSON.stringify({mobile:"PASS",desktop:"PASS",tooltip:"PASS",errors},null,2));await b.close();if(errors.length)process.exitCode=1;

