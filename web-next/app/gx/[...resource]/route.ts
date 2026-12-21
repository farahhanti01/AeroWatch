import {NextRequest, NextResponse} from "next/server";
import {readFile, realpath} from "node:fs/promises";
import path from "node:path";

const gxRoot=path.resolve(process.cwd(),"../data/delta/exports/gx");
const site=path.join(gxRoot,"gx","uncommitted","data_docs","local_site");
const vendor=path.join(gxRoot,"vendor");
const types:Record<string,string>={
 ".html":"text/html; charset=utf-8",".css":"text/css; charset=utf-8",".js":"text/javascript; charset=utf-8",
 ".png":"image/png",".gif":"image/gif",".svg":"image/svg+xml",".ico":"image/x-icon",
 ".woff":"font/woff",".woff2":"font/woff2",".otf":"font/otf",".ttf":"font/ttf",".eot":"application/vnd.ms-fontobject"
};
export const dynamic="force-dynamic";
function notFound(){return new NextResponse("GX resource unavailable",{status:404});}
export async function GET(_request:NextRequest,{params}:{params:Promise<{resource:string[]}>}){
 const {resource}=await params;
 if(!resource.length||resource.some(segment=>!segment||segment==="."||segment===".."||segment.startsWith(".")||/[\\/:\x00]/.test(segment)))return notFound();
 const external=resource[0]==="vendor";
 if(!external&&resource[0]!=="index.html"&&!["validations","expectations","static"].includes(resource[0]))return notFound();
 const parts=external?resource.slice(1):resource;
 const mime=types[path.extname(parts.at(-1)??"").toLowerCase()];
 if(!mime)return notFound();
 try{
  const root=await realpath(external?vendor:site);
  const file=await realpath(path.resolve(root,...parts));
  const relative=path.relative(root,file);
  if(relative.startsWith("..")||path.isAbsolute(relative))return notFound();
  const content=await readFile(file);
  if(mime.startsWith("text/html")){
   // GX generated this page. Only its network asset references are localized.
   const assets=JSON.parse(await readFile(path.join(vendor,"manifest.json"),"utf8")) as Record<string,{file:string}>;
   let html=content.toString("utf8");
   for(const [url,entry] of Object.entries(assets))html=html.split(url).join("/gx/vendor/"+entry.file);
   html=html.replace(/<script\s+src="https:\/\/kit\.fontawesome\.com\/8217dffd95\.js"><\/script>/g,
     '<link rel="stylesheet" href="/gx/vendor/fontawesome/css/all.min.css">');
   html=html.replace(/(\/gx\/vendor\/gx-logo\.png)\?[^"']*/g,"$1");
   const headers={"Content-Type":mime,"Cache-Control":"no-store","X-Content-Type-Options":"nosniff","Referrer-Policy":"no-referrer",
     "Content-Security-Policy":"default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; connect-src 'self'; object-src 'none'; frame-ancestors 'self'"};
   return new NextResponse(html,{headers});
  }
  return new NextResponse(new Uint8Array(content),{headers:{"Content-Type":mime,"X-Content-Type-Options":"nosniff","Cache-Control":"public, max-age=3600"}});
 }catch{return notFound();}
}
