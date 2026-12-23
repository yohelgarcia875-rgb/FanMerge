// Isolated content script in the local FanMerge panel. No externally accessible
// extension messaging, no arbitrary fetch endpoint and no browser credential API.
(()=>{
  if(location.pathname!=="/" || !document.querySelector('meta[name="fanmerge-webnovel"][content="1"]'))return;
  const client=crypto.randomUUID();
  const accepted=new Map();
  const ongoing=new Map();
  let connected=false;
  const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
  function allow(e){
    if(!e.isTrusted || (e.type==="keydown" && e.key!=="Enter"))return;
    const button=e.type==="click" && e.target.closest("button[data-fm-resume]");
    if(button){
      const book=fmAddress(button.dataset.fmResume);
      if(book && !button.disabled)accepted.set(book.scope,Date.now());
      return;
    }
    const form=e.target.closest(".link-import-form");
    if(!form || !form.querySelector("input[type=checkbox]:checked"))return;
    if(e.type==="click" && !e.target.closest('button[type="submit"]'))return;
    const target=fmAddress(form.querySelector("#story-url")?.value);
    if(target){
      for(const [key,at] of accepted)if(Date.now()-at>900000)accepted.delete(key);
      accepted.set(target.scope,Date.now());
    }
  }
  document.addEventListener("click",allow,true);
  document.addEventListener("keydown",allow,true);
  function mark(value){
    if(connected===value)return;
    connected=value;
    if(value){
      document.documentElement.dataset.fmWebnovel=client;
      document.documentElement.dataset.fmReaderVersion=chrome.runtime.getManifest().version;
      void chrome.runtime.sendMessage({op:"rememberPanel"}).catch(()=>{});
    }else{
      delete document.documentElement.dataset.fmWebnovel;
      delete document.documentElement.dataset.fmReaderVersion;
    }
    document.dispatchEvent(new Event("fm-webnovel-connection"));
  }
  chrome.runtime.onMessage.addListener((msg,sender,reply)=>{
    if(sender.id!==chrome.runtime.id || sender.tab || sender.url!==chrome.runtime.getURL("popup.html") ||
       msg?.op!=="fillStory" || !connected)return;
    const book=fmAddress(msg.url);
    if(!book || !document.documentElement.dataset.fmWebnovel)return;
    if(document.querySelector('[role="dialog"],.link-import-form')){
      reply({error:"Cierra el cuadro abierto en FanMerge para enviar otra historia."});return;
    }
    const trigger=[...document.querySelectorAll("button")].find(el=>el.textContent.trim()==="Añadir historia" && !el.disabled);
    if(!trigger){reply({error:"Abre la biblioteca de FanMerge."});return;}
    trigger.click();
    // Fill the local input only. Permission and start are left to the user.
    let tries=0;
    const fill=()=>{
      const input=document.getElementById("story-url");
      if(!input){
        if(++tries<25){setTimeout(fill,60);return;}
        reply({error:"Abre Añadir historia y pega el enlace."});return;
      }
      if(input.value.trim()){reply({error:"Ya hay un enlace en el panel."});return;}
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype,"value").set.call(input,book.href);
      input.dispatchEvent(new Event("input",{bubbles:true}));
      reply({ok:true});
    };
    setTimeout(fill,0);
    return true;
  });
  // Content scripts own loopback I/O. The remote document has no access to
  // the local session cookie. Never forward a local token to the source.
  const outbox=new Set();
  async function post(endpoint,body={}){
    const poll=endpoint==="next";
    const path=poll?"/api/extension/next-job?wait=20000":endpoint==="connect"?
      "/api/webnovel-tab/connect":"/api/extension/"+(endpoint==="result"?"job-result":endpoint);
    const r=await fetch(path,{method:poll?"GET":"POST",redirect:"error",cache:"no-store",credentials:"same-origin",
      signal:AbortSignal.timeout(poll?26000:5500),
      headers:poll?{"X-FanMerge-Client":client}:{"Content-Type":"application/json"},
      body:poll?undefined:JSON.stringify({client,...body})});
    if(!r.ok)throw Object.assign(Error("Panel no disponible"),{stop:r.status<500});
    const reply=await r.json();
    if(reply.ok===false)throw Object.assign(Error("Conexión cerrada"),{stop:true});
    return reply;
  }
  async function transmit(id,result){
    for(let attempt=0;attempt<3;attempt++){
      try {return await post("result",{id,result});}
      catch(error){
        if(error.stop || attempt===2)throw error;
        await sleep(150*(attempt+1));
      }
    }
  }
  function enqueue(job,result){
    // Release the network slot only for a complete, validated public read.
    // This small notification is optional. Final POST also releases the slot.
    if(job.lease && result?.status==="ready" && result.background)
      void post("read-ended",{id:job.id,timing:result.timing}).catch(()=>{});
    const sent=transmit(job.id,result).catch(()=>{mark(false);})
      .finally(()=>outbox.delete(sent));
    outbox.add(sent);
  }
  function grant(job){
    if(!job.lease)return true;
    const {urls,until,id}=job.lease;
    if(!Array.isArray(urls) || !urls.length || urls.length>5 || !id || !Number.isSafeInteger(until) ||
       until<=Date.now() || !Number.isInteger(job.index) || !urls[job.index])return false;
    const scope=fmAddress(urls[0])?.scope;
    if(!scope || !urls.every(url=>{const p=fmAddress(url);return p?.chapter && p.scope===scope && p.href===url;}))return false;
    // Only this index has a permit. Each subsequent start needs its own
    // permission from Node so pause, robots and Retry-After remain effective.
    job.url=urls[job.index];
    return true;
  }
  async function read(job){
    const target=fmAddress(job.url);
    const active={stop:false};
    ongoing.set(job.id,active);
    const finish=async result=>{
      if(!active.stop)enqueue(job,result);
    };
    try{
      const allowed=target && accepted.get(target.scope);
      if(!target || target.href!==job.url || !(target.catalog||target.chapter) || !allowed ||
         Date.now()-allowed>(target.catalog?240000:900000)) return await finish({status:"consent"});
      const cmd={id:job.id,url:target.href,client};
      if(target.chapter && job.background===true){
        active.cancel=()=>chrome.runtime.sendMessage({...cmd,op:"cancelStatic"}).catch(()=>{});
        const data=await chrome.runtime.sendMessage({...cmd,op:"static",work:job.lease?.work});
        if(data?.status==="ready")accepted.set(target.scope,Date.now());
        // Never navigate or retry automatically after an access response.
        return await finish(data||{status:"closed"});
      }
      const start=await chrome.runtime.sendMessage({...cmd,op:"open"});
      if(!start?.ok)return await finish({status:start?.status||"closed"});
      let until=Date.now()+(target.catalog?180000:18500);
      let waitingForUser=false;
      const challenges=new Set();
      let state="waiting";
      while(!active.stop && Date.now()<until){
        // The worker waits for navigation and DOM readiness. There is no
        // fixed delay at the start of a normal chapter.
        const data=await chrome.runtime.sendMessage({...cmd,op:"read"});
        if(active.stop)return;
        state=data?.status||"waiting";
        if(state==="waiting"){await sleep(50);continue;}
        // Verification is manual. Check only the current document, never reload.
        if(state==="verify" && (target.catalog || job.waitForUser)){
          if(data.documentId)challenges.add(data.documentId);
          if(challenges.size>=3){
            await finish({status:"loop"});
            return;
          }
          if(!target.catalog && !waitingForUser){
            waitingForUser=true;
            until=Date.now()+180000;
            await post("result",{id:job.id,result:{status:"verification_pending"}});
          }
          await sleep(850);continue;
        }
        if(state==="ready" || state==="verify")accepted.set(target.scope,Date.now());
        return await finish(data);
      }
      if(!active.stop)await finish({status:waitingForUser?"verification_timeout":state==="verify"?"verify":"timeout"});
    } catch{await finish({status:"closed"});}
    finally{ongoing.delete(job.id);}
  }
  (async()=>{
    while(chrome.runtime?.id){
      try{
        if(!connected){await post("connect",{protocol:2});mark(true);}
        while(outbox.size>=3)await Promise.race(outbox);
        const reply=await post("next");
        if(reply.idle)void chrome.runtime.sendMessage({op:"idle",client,work:reply.idle}).catch(()=>{});
        if(reply.cancel && ongoing.has(reply.cancel)){
          const task=ongoing.get(reply.cancel);
          task.stop=true;
          task.cancel?.();
        }
        if(reply.id && !ongoing.has(reply.id)){
          if(grant(reply) && reply.url)void read(reply);
          else enqueue(reply,{status:"timeout"});
        }
      }catch{
        mark(false);
        await sleep(2800);
      }
    }
    mark(false);
  })();
})();
