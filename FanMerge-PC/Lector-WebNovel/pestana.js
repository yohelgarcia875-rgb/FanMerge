// Service worker. Only navigate a tab created here and still showing this work.
// The session map stores numeric tab IDs, work IDs and job IDs, never book text.
importScripts("rutas.js");
const uuid=/^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i;
// One pending read per extension-owned tab. Observe actual navigation instead
// of waiting on timers in the (often minimised) FanMerge window.
const reads=new Map(), staticReads=new Map();
function awaitChapter(slot,prior,expected){
  const tabId=prior.tab;
  reads.get(tabId)?.({status:"closed"});
  return new Promise(resolve=>{
    let ended=false,busy=false,again=false,retry;
    const start=Date.now();
    const finish=data=>{
      if(ended)return;
      ended=true;
      clearTimeout(retry);
      clearTimeout(expiry);
      chrome.tabs.onUpdated.removeListener(updated);
      if(reads.get(tabId)===finish)reads.delete(tabId);
      resolve(data);
    };
    const update=async()=>{
      if(ended)return;
      if(busy){again=true;return;}
      busy=true;
      clearTimeout(retry);
      let wait=70;
      try {
        const tab=await chrome.tabs.get(tabId);
        if(ended)return;
        if(!tab)return finish({status:"closed"});
        const loc=fmAddress(tab.url);
        const next=tab.pendingUrl && fmAddress(tab.pendingUrl);
        if(next && next.key!==expected)return finish({status:"moved"});
        // tabs.update can resolve before the old document has gone away.
        if(loc?.key!==expected){
          if(tab.status==="loading" || next?.key===expected ||
             (Date.now()-start<1000 && (!loc || loc.key===prior.from)))return;
          return finish({status:"moved"});
        }
        if(tab.pendingUrl)return;
        let data;
        try {
          data=await chrome.tabs.sendMessage(tabId,{op:"readPublicPage",key:expected},{frameId:0});
        }catch {return;} // Document is being replaced or its script has not started.
        if(ended || !data || data.status==="waiting")return;
        const current=(await chrome.storage.session.get(slot))[slot];
        if(current?.job!==prior.job || current.tab!==tabId || current.key!==expected)
          return finish({status:"closed"});
        const latest=await chrome.tabs.get(tabId);
        if(fmAddress(latest?.url)?.key!==expected)return finish({status:"moved"});
        if(latest.pendingUrl)return;
        return finish(data);
      }catch{return finish({status:"closed"});}
      finally{
        busy=false;
        if(!ended){
          if(again){again=false;queueMicrotask(update);}
          else retry=setTimeout(update,wait);
        }
      }
    };
    const updated=(id,change)=>{
      if(id===tabId && (change.status || change.url))void update();
    };
    const expiry=setTimeout(()=>finish({status:"waiting"}),2200);
    reads.set(tabId,finish);
    chrome.tabs.onUpdated.addListener(updated);
    void update();
  });
}
// Alarms are a watchdog, not a guarantee of an immortal service worker.
// Session storage survives worker restarts and is not exposed to web pages.
const alarmPrefix="fanmerge-active-";
const active=new Map();
const watchKey=(owner,client,work)=>alarmPrefix+owner+"-"+client+"-"+work;
async function clearWatch(name){
  active.delete(name);
  try{await chrome.alarms?.clear(name);}catch{}
}
async function track(name,fn){
  if(!active.has(name)){
    active.set(name,Date.now());
    try{await chrome.alarms?.create(name,{periodInMinutes:0.5});}catch{}
  }
  active.set(name,Date.now());
  try{
    const data=await fn();
    if(data?.status!=="ready")await clearWatch(name);
    return data;
  }catch(error){
    await clearWatch(name);
    throw error;
  }
}
chrome.alarms?.onAlarm.addListener(({name})=>{
  if(!name.startsWith(alarmPrefix))return;
  if(!active.has(name) || Date.now()-active.get(name)>45000)void clearWatch(name);
  else void chrome.storage.session.get("lastPanel");
});
async function restoreCatalog(slot,prior,target){
  const catalog=fmAddress(prior?.catalog);
  if(!catalog?.catalog || catalog.scope!==target.scope || catalog.key!==prior.key ||
     prior.recovered || Date.now()-prior.last>900000)return;
  const created=await chrome.tabs.create({url:catalog.href,active:false,pinned:true});
  const saved={...prior,tab:created.id,from:"",recovered:true};
  await chrome.storage.session.set({[slot]:saved});
  for(let n=0;n<5;n++){
    const result=await awaitChapter(slot,saved,catalog.key);
    if(result.status==="waiting")continue;
    if(result.status!=="ready")return {error:result.status};
    if(!result.items.some(item=>item.free===true && item.url===target.href))return {error:"locked"};
    return {tab:await chrome.tabs.get(created.id),prior:saved};
  }
  return {error:"timeout"};
}
chrome.runtime.onMessage.addListener((message,sender,reply)=>{
  if(sender.id!==chrome.runtime.id || sender.frameId!==0 || !sender.tab?.id ||
     !/^http:\/\/(?:127\.0\.0\.1|localhost):\d+\/$/.test(sender.url||""))return;
  if(message?.op==="rememberPanel"){
    chrome.storage.session.set({lastPanel:sender.tab.id}).then(()=>reply(true),()=>reply(false));
    return true;
  }
  if(message?.op==="idle" && uuid.test(message.client) && uuid.test(message.work)){
    clearWatch(watchKey(sender.tab.id,message.client,message.work)).then(()=>reply(true));
    return true;
  }
  if(!uuid.test(message?.client) || !uuid.test(message.id))return;
  const target=fmAddress(message.url);
  if(!target || !(target.catalog||target.chapter) || message.url!==target.href)return;
  const owner=sender.tab.id;
  const slot=owner+":"+message.client+":"+target.scope;
  const closed={status:"closed"};
  async function run(){
    let prior=(await chrome.storage.session.get(slot))[slot];
    if(message.op==="read"){
      if(!prior || prior.job!==message.id || prior.key!==target.key)return closed;
      return awaitChapter(slot,prior,target.key);
    }
    let missing=false;
    let tab=prior && await chrome.tabs.get(prior.tab).catch(error=>{
      if(/No tab with id/i.test(error?.message||""))missing=true;
      return null;
    });
    // Never replay an in-flight fetch whose access result is unknown.
    if(message.op==="static" && target.chapter && prior?.owner===owner && missing && !staticReads.has(slot)){
      const reset=await restoreCatalog(slot,prior,target);
      if(!reset?.tab)return {status:reset?.error||"closed"};
      tab=reset.tab;
      prior=reset.prior;
    }
    const loc=tab && fmAddress(tab.url);
    const pending=tab?.pendingUrl && fmAddress(tab.pendingUrl);
    if(message.op==="static" || message.op==="cancelStatic"){
      if(!target.chapter || !tab || !loc?.catalog || prior.owner!==owner ||
         loc.key!==prior.key || loc.scope!==target.scope || tab.pendingUrl)return {status:"moved"};
      const send=op=>chrome.tabs.sendMessage(tab.id,{op,id:message.id,url:target.href},{frameId:0});
      if(message.op==="cancelStatic"){
        if(staticReads.get(slot)===message.id)await send("cancelStatic");
        return {ok:true};
      }
      if(staticReads.has(slot))return closed;
      staticReads.set(slot,message.id);
      try{
        const response=await send("readStatic");
        const current=(await chrome.storage.session.get(slot))[slot];
        const latest=await chrome.tabs.get(tab.id);
        if(current?.job!==prior.job || current?.tab!==tab.id || latest.pendingUrl ||
           fmAddress(latest.url)?.key!==prior.key)return {status:"moved"};
        if(response?.status==="ready" && Date.now()-prior.last>60000)
          await chrome.storage.session.set({[slot]:{...prior,last:Date.now()}});
        return response||closed;
      }finally{staticReads.delete(slot);}
    }
    if(message.op==="open"){
      if(!tab || !loc || loc.scope!==target.scope || (tab.pendingUrl && pending?.scope!==target.scope)){
        if(!target.catalog)return closed;
        const win=await chrome.windows.create({url:target.href,focused:true,type:"normal"});
        tab=win.tabs?.[0] || (await chrome.tabs.query({windowId:win.id,active:true}))[0];
        if(!tab?.id) return closed;
      }else if(loc.key!==target.key) {
        if(loc.key!==prior.key)return {status:"moved"};
        await chrome.tabs.update(tab.id,{url:target.href,active:true});
      }else if(target.catalog){
        await chrome.windows.update(tab.windowId,{focused:true});
        await chrome.tabs.update(tab.id,{active:true});
        await chrome.tabs.reload(tab.id);
      }
      reads.get(tab.id)?.(closed);
      await chrome.storage.session.set({[slot]:{owner,tab:tab.id,last:Date.now(),catalog:target.catalog?target.href:null,key:target.key,from:loc?.key||"",job:message.id}});
      return {ok:true};
    }
    return closed;
  }
  (message.op==="static" && uuid.test(message.work)?track(watchKey(owner,message.client,message.work),run):run()).then(reply,()=>reply(closed));
  return true;
});
chrome.tabs.onRemoved.addListener(async id=>{
  for(const name of active.keys())if(name.startsWith(alarmPrefix+id+"-"))void clearWatch(name);
  reads.get(id)?.({status:"closed"});
  const slots=await chrome.storage.session.get(null);
  const removed=Object.keys(slots).filter(k=>slots[k]?.owner===id || (slots[k]?.tab===id && !slots[k]?.catalog) || slots[k]?.last<Date.now()-900000);
  if(slots.lastPanel===id)removed.push("lastPanel");
  if(removed.length)await chrome.storage.session.remove(removed);
});
