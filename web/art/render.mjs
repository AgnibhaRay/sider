/* Renders strata.html, the loop at the top of the landing page, to PNG frames.
   Needs Chrome on macOS. From this directory:

     mkdir -p /tmp/art/f && cp strata.html /tmp/art/art.html
     node render.mjs /tmp/art all        # or a list of frames: 0,150,300
     ffmpeg -framerate 30 -i /tmp/art/f/%04d.png \
       -vf "scale=1600:-2:flags=lanczos:out_color_matrix=bt709:out_range=tv,format=yuv420p" \
       -c:v libx264 -preset veryslow -crf 30 -movflags +faststart ../public/art/strata.mp4 */
import {spawn} from "node:child_process"; import {writeFileSync} from "node:fs";
const [,,D,list]=process.argv; const N=600; const frames=list==="all"?[...Array(N).keys()]:list.split(",").map(Number);
const c=spawn("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",["--headless=new","--use-angle=metal","--enable-gpu","--remote-debugging-port=9334","--user-data-dir="+D+"/chrome","file://"+D+"/art.html"],{stdio:"ignore"});
await new Promise(r=>setTimeout(r,3000));
const t=(await (await fetch("http://127.0.0.1:9334/json")).json()).find(x=>x.type==="page");
const ws=new WebSocket(t.webSocketDebuggerUrl); await new Promise(r=>ws.onopen=r);
let id=0; const pend={}; ws.onmessage=e=>{const m=JSON.parse(e.data); pend[m.id]?.(m.result)};
const ev=x=>new Promise(r=>{pend[++id]=r; ws.send(JSON.stringify({id,method:"Runtime.evaluate",params:{expression:x}}))});
const t0=Date.now();
for(const f of frames){const r=await ev(`window.frame?frame(${f/N}):"ERR "+window.err`); if(!r.result.value){console.log(JSON.stringify(r).slice(0,600));break;} writeFileSync(`${D}/f/${String(f).padStart(4,"0")}.png`,Buffer.from(r.result.value,"base64"));}
console.log("frames",frames.length,"ms",Date.now()-t0); ws.close(); c.kill();
