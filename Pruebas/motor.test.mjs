import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {spawn} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {tmpdir} from 'node:os';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {setTimeout as wait} from 'node:timers/promises';
import {join,resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {once} from 'node:events';
const root=process.env.FM_APP ? resolve(process.env.FM_APP) : fileURLToPath(new URL("../FanMerge-PC/",import.meta.url));
const fromApp=name=>import(pathToFileURL(join(root,name)));
const {LatencyControl,RemoteQueue}=await fromApp("flow-control.mjs");
const {requestPage,panelCommand,closeTabs,tabDocument}=await fromApp("webnovel-tab.mjs");
const signal=new AbortController().signal;
const percentile=(times,n)=>times.toSorted((a,b)=>a-b)[Math.ceil(times.length*n)-1];
test('Solo una lectura simultánea y cola FIFO',async()=>{
  const queue=new RemoteQueue(),sequence=[];
  let active=0;
  await Promise.all(Array.from({length:30},async(_,i)=>{
    const release=await queue.acquire();
    assert.equal(++active,1);sequence.push(i);await wait(1);active--;release();
  }));
  assert.deepEqual(sequence,Array.from({length:30},(_,i)=>i));
});
test('Media, subida, recuperación y límite de la fuente',()=>{
  const c=new LatencyControl();
  for(const n of [100,100,100])c.observe(n,200);
  assert.equal(c.interval(200),300);
  c.observe(221,200);
  assert.equal(c.hold,15);assert.equal(c.delay,750);
  for(let i=0;i<15;i++)c.observe(100,200);
  assert.equal(c.interval(200),750);
  c.observe(100,200);assert.equal(c.interval(200),700);
  assert.equal(c.interval(4000),4000);
  c.observe(0,200,true);assert.equal(c.interval(200),1750);
});
test('Deduplicación, Unicode, capítulo corto y acceso privado',()=>{
  const route={bookId:'1',chapterId:'2',url:new URL('https://example.invalid/')};
  const opts={route,chapterId:'2',parse:()=>route,escape:v=>v,fail:m=>Error(m)};
  const response={book:'1',chapter:'2',name:'Árbol',flags:{isAuth:true},paragraphs:['  A\u0301RBOL  ','Texto','Árbol']};
  tabDocument(response,opts);assert.deepEqual(response.paragraphs,['Texto','Árbol']);
  response.paragraphs=['Árbol'];tabDocument(response,opts);assert.equal(response.paragraphs.length,1);
  response.flags.price=1;assert.throws(()=>tabDocument(response,opts),/restringido/);
});
test('Entrega en memoria, duplicados, cancelación y caducidad',async()=>{
  const client=randomUUID(),other=randomUUID();
  const command=(op,extra={})=>panelCommand(op,{client,...extra},signal);
  await command("connect",{protocol:2});
  await command("connect",{client:other,protocol:2});
  const target="https://example.invalid/",times=[];
  for(let i=0;i<1200;i++){
    const pending=requestPage({client,target,signal,fail:m=>Error(m)});
    const at=performance.now();
    const {id}=await command("next",{wait:20000});
    times.push(performance.now()-at);
    const data={id,result:{status:"ready"}};
    assert.equal((await command("result",{...data,client:other})).ok,false);
    assert.equal((await command("result",data)).ok,true);
    assert.equal((await command("result",data)).duplicate,true);
    assert.equal((await pending).status,"ready");
  }
  console.log("1200 entregas en memoria (ms)",{p50:percentile(times,.5),p95:percentile(times,.95),max:Math.max(...times)});
  const c=new AbortController();
  const pending=requestPage({client,target,signal:c.signal,fail:m=>Error(m)});
  c.abort();
  await assert.rejects(pending);
  assert.ok((await command("next")).cancel);
  const onVerification=()=>{};
  onVerification.entry={index:0,plan:{id:randomUUID(),urls:[target],until:Date.now()+30}};
  const job=requestPage({client,target,signal,fail:m=>Error(m),background:true,onVerification});
  const {id}=await command("next");
  await assert.rejects(job);
  assert.equal((await command("result",{id,result:{status:"ready"}})).ok,false);
  closeTabs();
});
test('Servidor local, origen, sesión, token, cierre y endpoint de espera',async()=>{
  const dir=await mkdtemp(join(tmpdir(),"fanmerge-test-"));
  const p=spawn(process.execPath,["--import",new URL("./local.mjs",import.meta.url).href,join(root,"server.mjs"),"--data-dir",dir],{stdio:"ignore"});
  const exit=once(p,"exit");
  try{
    let state;
    for(let i=0;i<150;i++){
      try{state=JSON.parse(await readFile(join(dir,'engine-state.json'),'utf8'));if(state.port)break;}catch{}
      await wait(50);
    }
    const origin='http://127.0.0.1:'+state.port;
    const launch=await fetch(origin+'/launch?token='+state.launchToken,{redirect:"manual"});
    assert.equal(launch.status,303);
    const cookie=launch.headers.get('set-cookie').split(';')[0];
    const put=(headers,route="desktop/settings",data={webnovelIntervalMs:70},method="POST")=>
      fetch(origin+"/api/"+route,{method,headers:{...headers,"Content-Type":"application/json"},body:JSON.stringify(data)});
    for(const m of ["POST","DELETE","PUT"]){
      assert.equal((await put({origin},undefined,{},m)).status,401);
      assert.equal((await put({cookie},undefined,{},m)).status,403);
      for(const bad of ["null","https://example.invalid","chrome-extension://not-trusted",origin+"0"])
        assert.equal((await put({cookie,origin:bad},undefined,{},m)).status,403);
    }
    assert.equal((await put({origin,cookie})).status,200);
    const headers={Authorization:"Bearer "+state.launchToken};
    const r=await (await fetch(origin+"/api/desktop/status",{headers})).json();
    assert.equal(r.settings.webnovelIntervalMs,200);
    assert.equal((await put({Authorization:state.launchToken})).status,403);
    const client=randomUUID();
    assert.ok((await (await put(headers,"webnovel-tab/connect",{client,protocol:2})).json()).ok);
    const start=performance.now();
    const response=await fetch(origin+"/api/extension/next-job?wait=55",{headers:{...headers,"X-FanMerge-Client":client}});
    assert.deepEqual(await response.json(),{});
    assert.ok(performance.now()-start>=50);
    assert.equal((await put(headers,"desktop/shutdown",{})).status,200);
  }finally{
    if(p.exitCode===null)p.kill();
    await exit;
    await rm(dir,{recursive:true,force:true,maxRetries:5});
  }
});

