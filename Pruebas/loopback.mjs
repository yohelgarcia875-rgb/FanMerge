// Integration benchmark. Only the authenticated loopback socket is used.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { mkdtemp,readFile,rm } from "node:fs/promises";
import { join,resolve } from "node:path";
import { pathToFileURL,fileURLToPath } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";
const root=process.env.FM_APP?resolve(process.env.FM_APP):fileURLToPath(new URL("../FanMerge-PC/",import.meta.url));
const dir=await mkdtemp(join(tmpdir(),"fanmerge-loopback-"));
const {requestPage}=await import(pathToFileURL(join(root,"webnovel-tab.mjs")));
const server=join(root,"server.mjs");
process.argv=[process.execPath,server,"--data-dir",dir];
await import(pathToFileURL(server));
let state;
for(let i=0;i<130;i++){
  try{state=JSON.parse(await readFile(join(dir,"engine-state.json"),"utf8"));if(state.port)break;}catch{}
  await sleep(50);
}
const client=randomUUID();
const origin="http://127.0.0.1:"+state.port;
const headers={Authorization:"Bearer "+state.launchToken,"X-FanMerge-Client":client};
const post=async(route,data)=>await(await fetch(origin+"/api/"+route,{method:"POST",headers:{...headers,"Content-Type":"application/json"},body:JSON.stringify(data)})).json();
try{
  assert.ok((await post("webnovel-tab/connect",{client,protocol:2})).ok);
  const times=[],signal=new AbortController().signal;
  for(let n=0;n<510;n++){
    const target="https://example.invalid/"+n;
    const pending=requestPage({client,signal,target,fail:m=>Error(m)});
    const start=performance.now();
    const job=await(await fetch(origin+"/api/extension/next-job?wait=20000",{headers})).json();
    if(n>=10)times.push(performance.now()-start);
    assert.equal(job.url,target);
    assert.ok((await post("extension/job-result",{client,id:job.id,result:{status:"ready"}})).ok);
    assert.equal((await pending).status,"ready");
  }
  times.sort((a,b)=>a-b);
  console.log(JSON.stringify({n:times.length,p50:times[249],p95:times[474],max:times.at(-1),over2:times.filter(t=>t>=2).length}));
}finally{
  await post("desktop/shutdown",{});
  await sleep(700);
  await rm(dir,{recursive:true,force:true,maxRetries:5});
}

