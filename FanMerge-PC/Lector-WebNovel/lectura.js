// Runs in an isolated world. Only the extension worker can request structured
// public data. No execution of site code, forms, site storage or complete HTML.
(()=>{
  // A fresh document gets a new ID. Reading a challenge twice in the same
  // document must never be counted as two separate navigations.
  const documentId=crypto.randomUUID();
  const enabled=v=>[true,1,"1"].includes(v);
  const text=(v,max=500)=>typeof v==="string"?v.trim().slice(0,max):"";
  function publicChapter(ch){
    return ch && enabled(ch.isAuth) && ![ch.isVip,ch.vipStatus,ch.price,ch.encryptType,ch.isToApp].some(v=>enabled(v)||Number(v)>0);
  }
  let publicLinks=new Set();
  function literal(marker,doc=document){
    for(const s of doc.querySelectorAll("script:not([src])")){
      const raw=s.textContent,m=marker.exec(raw);
      if(!m)continue;
      const start=m.index+m[0].length;
      // Single JSON assignment. Embedded scripts with multiple statements
      // or non-standard escapes retain the bounded character scanner below.
      const end=raw.lastIndexOf("}");
      if(end>=start && /^\s*;?\s*$/.test(raw.slice(end+1))){
        try{return JSON.parse(raw.slice(start,end+1));}catch{}
      }
      let inString=false,depth=0;
      for(let i=start;i<raw.length;i++){
        const c=raw[i];
        if(inString && c==="\\"){i++; continue;}
        if(c==='"')inString=!inString;
        if(inString)continue;
        if(c==="{")depth++;
        if(c==="}" && --depth===0){
          const clean=raw.slice(start,i+1).replace(/\\(.)/g,(pair,v)=>'"\\/bfnrtu'.includes(v)?pair:v);
          try{return JSON.parse(clean);}catch{return null;}
        }
      }
    }
  }
  function meta(book,route,doc=document){
    return {url:route.href,book:route.book,title:text(book?.bookName)||text(doc.querySelector("h1")?.textContent),
      author:text(book?.authorName,250),language:text(book?.languageName,24),total:Number(book?.totalChapterNum)||0};
  }
  function catalog(route,app){
    const e=app?.props?.initialState?.entities;
    const info=e?.books?.[route.book] || literal(/\bg_data\.book\s*=\s*(?=\{)/);
    if(info?.bookId && info.bookId!==route.book)return {status:"moved"};
    const items=new Map();
    if(e?.catalog?.[route.book]?.volumeItems && e.volume && e.chapter){
      for(const key of e.catalog[route.book].volumeItems){
        if(typeof key!=="string" || !key.startsWith(route.book+"-"))continue;
        for(const id of e.volume[key]?.chapterItems||[]){
          const c=e.chapter[id];
          if(!c || c.chapterId!==id || !/^[1-9]\d{0,31}$/.test(id))continue;
          const url=route.href.replace(/\/catalog\/?$/, "/"+id);
          items.set(id,{url,title:text(c.chapterName),n:Number(c.chapterIndex),free:publicChapter(c) && [0,"0",false].includes(c.isVip)});
        }
      }
    }
    if(!items.size){
      const links=document.querySelectorAll("div.volume-item ol a[href], ul.content-list a[href], ol.content-list a[href], .catalog-list a[href]");
      for(const a of links){
        const dest=fmAddress(a.getAttribute("href"),location.href);
        if(!dest?.chapter || dest.scope!==route.scope)continue;
        const li=a.closest("li");
        if((li?.dataset.cid && li.dataset.cid!==dest.chapter)||
           (li?.dataset.reportBid && li.dataset.reportBid!==route.book))continue;
        const title=text((a.querySelector("strong")||a).textContent);
        if(!title)continue;
        const lock=!!(a.matches('.locked,.vip,[aria-disabled="true"]') || a.querySelector('.locked,.vip,svg[class*="styles_icon"] path') ||
          [...a.querySelectorAll("svg use")].some(use=>[use.getAttribute("href"),use.getAttribute("xlink:href")].includes("#i-lock")));
        const old=items.get(dest.chapter);
        if(old&&!lock)continue;
        items.set(dest.chapter,{url:dest.href,title,n:Number(a.querySelector("i")?.textContent)||old?.n||items.size+1,free:!lock});
      }
    }
    if(!items.size)return {status:"waiting"};
    publicLinks=new Set([...items.values()].filter(item=>item.free===true).map(item=>item.url));
    return {status:"ready",...meta(info,route),items:[...items.values()]};
  }
  function chapter(route,app,doc=document){
    const background=doc!==document;
    const source=app?.props?.initialProps?.pageProps?.data?.initChapterServer ||
      literal(/\bvar\s+chapInfo\s*=\s*(?=\{)/,doc);
    const ch=source?.chapterInfo, book=source?.bookInfo;
    if(!ch || !book)return {status:"waiting"};
    if(ch.chapterId!==route.chapter || book.bookId!==route.book)return {status:"moved"};
    if(!publicChapter(ch))return {status:"locked"};
    const mobile=doc.getElementById("content-"+route.chapter);
    const node=mobile || doc.querySelector(".chapter_content.j_chapter_"+route.chapter+" .cha-words");
    if(!node || (!background && !node.getClientRects().length))return {status:"waiting"};
    const nodes=node.querySelectorAll(mobile?"p":".cha-paragraph p");
    // Validate once for plain paragraphs. If anything could affect the
    // visibility or structure of text, perform all original per-node checks.
    const visibility='[hidden],[aria-hidden="true"],[inert],[style*="display" i],[style*="visibility" i],.locked,.vip,.hidden,.paywall';
    const embedded='script,style,iframe,object,button,input,img,svg,[hidden],[aria-hidden="true"],[style],.locked,.vip,.hidden';
    const simple=background && !node.closest(visibility) &&
      !node.querySelector(visibility+","+embedded+",br");
    const paragraphs=[];
    let length=0;
    for(const p of nodes){
      if(background){
        // Restrict the static path to unambiguous public plain paragraphs.
        // If layout determines visibility or text is injected, leave it to the visible reader.
        if(!simple){
          if(p.closest(visibility) || p.querySelector(embedded))return {status:"dynamic"};
          for(const line of p.querySelectorAll("br"))line.replaceWith(doc.ownerDocument.createTextNode("\n"));
        }
      }else if(!p.getClientRects().length || p.closest('[hidden],[aria-hidden="true"]') || getComputedStyle(p).visibility!=="visible")continue;
      const clean=(background?p.textContent:p.innerText).trim();
      if(!clean)continue;
      length+=clean.length;
      if(length>900000)return {status:"size"};
      paragraphs.push(clean);
    }
    if(!paragraphs.length)return {status:"waiting"};
    // Keep only the publisher's access indicators. The desktop process validates
    // them again before parsing. No profile or membership data is sent.
    const flags={};
    for(const key of ["isAuth","isVip","vipStatus","price","encryptType","isToApp"]){
      const value=ch[key];
      if(typeof value==="boolean" || typeof value==="number" ||
         (typeof value==="string" && /^\d{1,8}$/.test(value)))flags[key]=value;
      else if(value!=null)return {status:"locked"};
    }
    return {status:"ready",...meta(book,route,doc),chapter:route.chapter,name:text(ch.chapterName),flags,paragraphs};
  }
  function pageStatus(doc,title){
    if(/^(?:access denied|forbidden|acceso denegado|error 403|you have been blocked)/i.test(title))return {status:"denied"};
    if(/^(?:too many requests|error 429|demasiadas solicitudes)/i.test(title))return {status:"rate"};
    if(/^(?:sign in|log in|login required|iniciar sesi[oó]n)/i.test(title))return {status:"login"};
    if(/^(?:just a moment|attention required|security check|human verification|un momento|verificación de seguridad)/i.test(title) ||
       doc.querySelector('form#challenge-form, #challenge-running'))return {status:"verify",documentId};
  }
  function nextData(doc){
    let app;
    const embedded=doc.querySelector("script#__NEXT_DATA__[type='application/json']");
    if(embedded)try{app=JSON.parse(embedded.textContent);}catch{}
    return app;
  }
  // Same-origin, one at a time. Only accept the exact public links from the
  // last index this document supplied. Never insert fetched HTML into a live DOM.
  // Only compact uncomplicated, non-content regions. Keep the container so
  // selectors for locks, hidden markup and embedded nodes keep working.
  // Do not touch JSON data, scripts holding metadata or possible challenges.
  function compactHead(html){
    if(html.length<65536)return html;
    const end=html.search(/<\/head\s*>/i);
    if(end<0 || end>1048576)return html;
    const head=html.slice(0,end);
    if(/<!--|<body\b|<template\b|<textarea\b|<title\b[^>]*>[^<]*<(?!\/title)|data-sitekey|challenge-|type=.password|form\b|<iframe/i.test(head))return html;
    const tags=/<(script|style|noscript|svg)\b[^<>]*>/gi;
    let from=0,out="",m;
    while((m=tags.exec(head))){
      const tag=m[1].toLowerCase();
      const close=new RegExp("</"+tag+"\\s*>","ig");
      close.lastIndex=tags.lastIndex;
      const found=close.exec(head);
      if(!found)return html;
      const body=head.slice(tags.lastIndex,found.index);
      const preserve=tag==="script" && /__NEXT_DATA__|chapInfo|g_data|application\/(?:ld\+)?json/i.test(m[0]+body);
      const icon=tag==="svg" && /^(?:\s*<path\b[^<>]*\/>)+\s*$/i.test(body);
      if(!preserve && body.length>256 && (icon || !body.includes("<"))){
        out+=head.slice(from,tags.lastIndex);
        from=found.index;
      }
      tags.lastIndex=close.lastIndex;
    }
    return from?out+html.slice(from):html;
  }
  let nextStart=0;
  let activeJob;
  async function readStatic(msg){
    const src=fmAddress(location.href), dst=fmAddress(msg.url);
    if(!src?.catalog || !dst?.chapter || src.scope!==dst.scope || dst.href!==msg.url ||
       !publicLinks.has(dst.href) || activeJob)return {status:"moved"};
    const ctrl=new AbortController();
    const stop=()=>ctrl.abort();
    activeJob={id:msg.id,stop};
    const timeout=setTimeout(stop,18000);
    window.addEventListener("pagehide",stop,{once:true});
    try{
      const gap=nextStart-performance.now();
      if(gap>0)await new Promise(resolve=>setTimeout(resolve,Math.ceil(gap)));
      if(ctrl.signal.aborted || !publicLinks.has(dst.href) || fmAddress(location.href)?.key!==src.key)return {status:"closed"};
      const began=performance.now();
      nextStart=began+300;
      const response=await fetch(dst.href,{method:"GET",mode:"same-origin",credentials:"include",cache:"default",
        redirect:"error",signal:ctrl.signal,headers:{Accept:"text/html,application/xhtml+xml"}});
      const headersAt=performance.now();
      const raw=response.headers.get("Retry-After");
      const delay=raw && /^\d+$/.test(raw.trim())?Number(raw):Math.ceil((Date.parse(raw)-Date.now())/1000);
      const retry=Number.isSafeInteger(delay)&&delay>0?delay:120;
      const error=status=>{ctrl.abort();return {status,...(raw!=null || status==="rate"?{retry}:{})};};
      if(response.status===401)return error("login");
      if(response.status===403)return error("http403");
      if(response.status===445)return error("http445");
      if(response.headers.has("cf-mitigated"))return error("verify");
      if(response.status===429 || raw!=null)return error("rate");
      if(response.status!==200 || response.redirected || response.url!==dst.href ||
          !/^text\/html\b/i.test(response.headers.get("Content-Type")||"") || !response.body)return error("unavailable");
      const length=Number(response.headers.get("Content-Length"));
      if(length>2097152)return error("size");
      const stream=response.body.getReader(), decoder=new TextDecoder("utf-8",{fatal:true});
      let size=0,html="";
      for(;;){
        const {done,value}=await stream.read();
        if(done)break;
        size+=value.byteLength;
        if(size>2097152)return error("size");
        html+=decoder.decode(value,{stream:true});
      }
      html+=decoder.decode();
      const bodyAt=performance.now();
      if(ctrl.signal.aborted || fmAddress(location.href)?.key!==src.key)return {status:"moved"};
      const template=document.createElement("template");
      template.innerHTML=compactHead(html);
      const doc=template.content;
      const state=pageStatus(doc,doc.querySelector("title")?.textContent?.trim()||"");
      if(state)return state;
      if(doc.querySelector('input[type="password"],form[action*="login"],iframe[src*="challenges.cloudflare.com"],[data-sitekey]'))return {status:"verify"};
      const info=chapter(dst,nextData(doc),doc);
      if(info.status==="waiting")return {status:"dynamic"};
      if(info.status!=="ready")return info;
      info.background=true;
      info.timing={startedAt:Math.floor(performance.timeOrigin+began),headers:headersAt-began,body:bodyAt-headersAt,extract:performance.now()-bodyAt};
      // For a typical chapter the worst-case JSON size is already below
      // the transport budget. Strings need at most six bytes per UTF-16 unit.
      let bound=65536+info.paragraphs.length*3;
      for(const p of info.paragraphs)bound+=6*p.length;
      if(bound>3800000 && new TextEncoder().encode(JSON.stringify(info)).length>3800000)return {status:"size"};
      return info;
    }catch{return {status:ctrl.signal.aborted?"timeout":"unavailable"};}
    finally{
      clearTimeout(timeout);
      window.removeEventListener("pagehide",stop);
      activeJob=undefined;
    }
  }
  function collect(key){
    const route=fmAddress(location.href);
    if(!route || route.key!==key)return {status:"moved"};
    if(document.readyState==="loading")return {status:"waiting"};
    const state=pageStatus(document,document.title.trim());
    if(state)return state;
    const app=nextData(document);
    const data=route.catalog?catalog(route,app):chapter(route,app);
    if(data.status==="ready" && new TextEncoder().encode(JSON.stringify(data)).length>3800000)return {status:"size"};
    return data;
  }
  chrome.runtime.onMessage.addListener((msg,sender,respond)=>{
    if(sender.id!==chrome.runtime.id || sender.tab)return;
    if(msg?.op==="cancelStatic"){
      if(activeJob?.id===msg.id)activeJob.stop();
      respond({ok:true});return;
    }
    if(msg?.op==="readStatic"){
      readStatic(msg).then(respond,()=>respond({status:"unavailable"}));
      return true;
    }
    if(msg?.op!=="readPublicPage")return;
    // Waiting for DOM readiness costs no network requests. Only observe a
    // dynamic page if its initial DOM has not yet supplied public content.
    let done=false,observer,settle,timer;
    const finish=data=>{
      if(done)return;
      done=true;
      clearTimeout(settle);clearTimeout(timer);
      document.removeEventListener("DOMContentLoaded",check);
      window.removeEventListener("pagehide",leave);
      observer?.disconnect();
      respond(data);
    };
    const leave=()=>finish({status:"waiting"});
    const check=()=>{
      if(done)return;
      try{
        const data=collect(msg.key);
        if(data.status!=="waiting")return finish(data);
        if(!observer && document.readyState!=="loading"){
          observer=new MutationObserver(()=>{
            clearTimeout(settle);
            settle=setTimeout(check,50);
          });
          observer.observe(document.documentElement,{childList:true,subtree:true,characterData:true});
        }
      }catch{finish({status:"unreadable"});}
    };
    timer=setTimeout(leave,1250);
    window.addEventListener("pagehide",leave,{once:true});
    if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",check,{once:true});
    else check();
    return true;
  });
})();
