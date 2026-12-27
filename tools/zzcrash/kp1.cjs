const fs=require('fs'); fs.rmSync('/tmp/e2e/profile-kp',{recursive:true,force:true}); fs.cpSync('/tmp/e2e/profile','/tmp/e2e/profile-kp',{recursive:true});
const { open } = require('./lib.cjs'); const wait=(ms)=>new Promise(r=>setTimeout(r,ms));
(async()=>{ const { page, worker, done } = await open({ from:'/tmp/e2e/profile-kp', keep:true, width:1280, height:900 });
 await page.goto('http://localhost:3000/l/1/standings'); await page.waitForSelector('.navbar'); await wait(1500);
 console.log(await worker().evaluate(async()=>{const b=self.bbgm; await b.league.setGameAttributes({saveReplaysTids:[...Array(30).keys()]}); for(let i=0;i<2;i++){ await b.game.play(1,{}); for(let k=0;k<100;k++){await new Promise(r=>setTimeout(r,300)); if(!b.lock||!(await b.lock.get?.('gameSim')))break;} } await b.idb.cache.flush(); const t=await b.idb.league.getAll('liveGamePlayByPlay'); return JSON.stringify(t.map(x=>[x.gid,x.playByPlay.length]))}));
 await wait(3000); await done(); process.exit(0)})().catch(e=>{console.error(e);process.exit(1)});
