// mem.cjs TAG SECS PORT GID [K=V settings...] : desktop replay, each heap of the tab every 5 s
const L=require('./lib.cjs'),fs=require('fs');const {chromium}=require('playwright');const wait=ms=>new Promise(r=>setTimeout(r,ms));
const [,,TAG,SECS,PORT='3000',GID='0',...KV]=process.argv;const DBG=9300+(process.pid%500);
(async()=>{
 const dir='/tmp/e2e/run-'+TAG;fs.rmSync(dir,{recursive:true,force:true});fs.cpSync(process.env.FROM||'/tmp/e2e/profile-kp',dir,{recursive:true});
 const W=+(process.env.W||1280),H=+(process.env.H||800);
 const ctx=await chromium.launchPersistentContext(dir,{channel:'chrome',headless:false,viewport:{width:W,height:H},deviceScaleFactor:+(process.env.DSF||1),serviceWorkers:'block',args:['--enable-logging=stderr','--no-first-run','--remote-debugging-port='+DBG,...(process.env.ARGS?JSON.parse(process.env.ARGS):[])]});
 const set=Object.fromEntries(KV.map(s=>[s.split('=')[0],s.slice(s.indexOf('=')+1)]));
 await ctx.addInitScript(s=>{delete window.SharedWorker;for(const[k,v]of Object.entries(s))localStorage.setItem(k,v)},set);
 if(process.env.NODRAW)await ctx.addInitScript(()=>{for(const C of [self.WebGL2RenderingContext,self.WebGLRenderingContext]){if(!C)continue;const P=C.prototype;for(const n of ['drawElements','drawArrays','drawElementsInstanced','drawArraysInstanced','drawRangeElements'])if(P[n])P[n]=function(){};const ge=P.getExtension;P.getExtension=function(n){const e=ge.call(this,n);if(n==='WEBGL_multi_draw'&&e){const p=Object.getPrototypeOf(e);for(const k of Object.getOwnPropertyNames(p))if(/^multiDraw/.test(k))p[k]=function(){}}return e}}self.__f=0;const c=()=>{self.__f++;requestAnimationFrame(c)};requestAnimationFrame(c)});
 if(process.env.CORES)await ctx.addInitScript(n=>Object.defineProperty(Navigator.prototype,'hardwareConcurrency',{get:()=>n}),+process.env.CORES);
 const page=ctx.pages()[0];let t0=Date.now();const say=(...a)=>console.log(((Date.now()-t0)/1000).toFixed(0).padStart(4),...a);
 page.on('crash',()=>{say('*** CRASHED');console.log(globalThis.__last);setTimeout(()=>process.exit(3),500)});page.on('pageerror',e=>say('pageerror',e.message.slice(0,300)));
 await page.goto(`http://localhost:${PORT}/l/1/standings`);await page.waitForSelector('.navbar');await wait(2000);
 const w=page.workers()[0];
 await w.evaluate(async()=>{for(let i=0;i<50&&!self.bbgm?.idb?.league;i++)await new Promise(r=>setTimeout(r,200))});const url=await w.evaluate(async i=>{const b=self.bbgm;const t=await b.idb.league.getAllKeys('liveGamePlayByPlay');const g=t[i];const game=await b.idb.league.get('games',g);const k=game.teams[0].tid,tm=b.g.get('teamInfoCache')[k];return `/l/1/game_log/${tm.abbrev}_${k}/${game.season}/${g}`},+GID);
 say(url);await page.goto(`http://localhost:${PORT}${url}`);
 if(process.env.LOG)await page.evaluate(()=>0);const btn=page.locator('button:has-text("View Replay"):visible, button[title="View Replay"]:visible').first();await btn.waitFor({timeout:20000});await btn.click();t0=Date.now();
 // raw CDP
 const v=await (await fetch(`http://127.0.0.1:${DBG}/json/list`)).json();const pt=v.find(x=>x.type==='page');
 const ws=new WebSocket(pt.webSocketDebuggerUrl);await new Promise(r=>ws.onopen=r);let id=0;const wait4=new Map();const kids=new Map();
 const send=(method,params={},sessionId)=>new Promise(r=>{const i=++id;wait4.set(i,r);ws.send(JSON.stringify({id:i,method,params,sessionId}));setTimeout(()=>{if(wait4.delete(i))r(undefined)},3000)});
 ws.onmessage=e=>{const m=JSON.parse(e.data);if(m.id){wait4.get(m.id)?.(m.result);wait4.delete(m.id)}else if(m.method==='Target.attachedToTarget'){kids.set(m.params.sessionId,m.params.targetInfo);send('Runtime.enable',{},m.params.sessionId)}else if(m.method==='Target.detachedFromTarget')kids.delete(m.params.sessionId)};
 await send('Target.setAutoAttach',{autoAttach:true,waitForDebuggerOnStart:false,flatten:true});
 const rss=()=>{try{return +require('child_process').execSync("ps -axo rss,command | grep -i 'type=renderer' | grep -v grep | sort -rn | head -1 | awk '{print $1}'").toString()/1024|0}catch{return 0}
let best=0;for(const p of fs.readdirSync('/proc')){if(!/^\d+$/.test(p))continue;try{const c=fs.readFileSync(`/proc/${p}/cmdline`,'utf8');if(c.includes('--type=renderer')&&fs.readFileSync(`/proc/${p}/environ`,'utf8')!==undefined&&c.includes(String(''))){const s=fs.readFileSync(`/proc/${p}/status`,'utf8');const r=+(/VmRSS:\s+(\d+)/.exec(s)||[])[1]/1024;const a=c.includes(dir)||true;if(a&&r>best)best=r}}catch{}}return best|0};
 const mb=x=>(x/1048576).toFixed(0);const rows=[];let shot=0;
 while(Date.now()-t0<+SECS*1000){await wait(5000);
  await page.evaluate(()=>{for(const b of document.querySelectorAll('button'))if(/^Skip/.test(b.innerText.trim()))b.click()}).catch(()=>{});
  if(process.env.GC){await send('HeapProfiler.collectGarbage')}
  const one=async(n,s)=>{const h=await send('Runtime.getHeapUsage',{},s);return h?`${n}:${mb(h.usedSize)}/${mb(h.totalSize)}+${mb(h.backingStorageSize||0)}`:n+':busy'};
  const all=await Promise.all([one('PAGE'),...[...kids].map(([s,t])=>one((t.title||t.url).split('/').pop().slice(0,22),s))]);
  const tail=await page.evaluate(()=>{const l=JSON.parse(localStorage.getItem('court3dLogNow')||'null')?.lines;return [l?.length,self.__f,Math.round(performance.memory.usedJSHeapSize/1e6)]}).catch(()=>0);
  say('rss',rss(),all.join('  '),JSON.stringify(tail));globalThis.__last=await page.evaluate(()=>{const l=JSON.parse(localStorage.getItem('court3dLogNow')||'null');return l?[l.head,...l.lines.slice(-12)].join('\n'):''}).catch(()=>globalThis.__last);
  if(process.env.SHOT&&Date.now()-t0>+process.env.SHOT*1000&&!shot){shot=1;await page.screenshot({path:`/tmp/w/${TAG}.png`}).catch(()=>{})}
 }
 const run=await page.evaluate(()=>localStorage.getItem('court3dLogNow'));const r=JSON.parse(run||'null');fs.writeFileSync(`/tmp/w/log-${TAG}.txt`,(r?.head||'')+'\n'+(r?.lines||[]).join('\n'));
 process.exit(0)})().catch(e=>{console.error(e);process.exit(1)});
