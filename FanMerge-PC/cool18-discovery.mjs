import {chapterParts,threadTitle,sectionUrl} from "./ui/assets/cool18-series.mjs";
import {readingSite,readingContent} from "./ui/assets/reading-sites.mjs";

function threadId(url) { return new URL(url).searchParams.get("tid"); }
function ranges(numbers) {
  const chunks=[];
  for (const n of numbers) {
    const last=chunks.at(-1);
    if (last && last[1]===n-1) last[1]=n; else chunks.push([n,n]);
  }
  return chunks.map(([a,b])=>a===b?String(a):a+"–"+b).join(", ");
}
export async function discoverSeries({page, extracted, result, read, parse, extract, localLink, deadline, knownThreads=new Set()}) {
  function postTitle(item) {
    const title=threadTitle(item.title);
    if (!title.start) {
      const first=item.text.trimStart().split("\n",1)[0]?.trim() || "";
      if (first.length<100 && /^(?:第|chapter\s|capítulo\s)/i.test(first)) {
        const heading=threadTitle(first);
        if (heading.start) return {...title,start:heading.start,end:heading.end};
      }
    }
    return title;
  }
  const seed = postTitle(extracted);
  const seedParts = chapterParts(extracted.text);
  const seedDoc = parse(page.html);
  const body = readingContent(seedDoc,"cool18",result.selectors,page.url).body;
  const anchors = Array.from(body?.querySelectorAll("a[href]") || []);
  const labels = anchors.filter(a=>{
    const url=localLink(a.getAttribute("href"),page.url);
    return url && readingSite(url)==="cool18" && new URL(url).pathname===new URL(page.url).pathname;
  }).map(a=>threadTitle(a.textContent)).filter(t=>t.start && (!t.key || t.key===seed.key));
  const anchor = seed.start || seedParts[0]?.n || (labels.length ? Math.min(...labels.map(t=>t.start)) : /目[录錄]/.test(extracted.title) ? 1 : null);
  if (!anchor || result.selectors.links) return null;
  const named=Boolean(seed.key && /[\p{L}]/u.test(seed.key) && !/^(?:capítulo|sin título|目录|目錄|cool18(?:\.com)?)$/i.test(seed.key));
  if (!named && !seedParts.length && !labels.length) return null;
  const indexExtent = !threadTitle(extracted.title).start ? Math.max(0,...labels.map(t=>t.end),...seedParts.map(p=>p.n)) : 0;
  const end = Math.max(seed.end || anchor,anchor+6,indexExtent);
  const source = new URL(page.url);
  const found = new Map(), pending = new Map(), visited = new Set([threadId(source)]);
  const notes = new Set(), conflicts = new Set(), groups = new Map();
  function record(number, entry, isSeed) {
    if (!number || (!isSeed && number>end)) return;
    const previous=found.get(number);
    if (!previous) found.set(number,entry);
    else if (entry.url!==previous.url && entry.text!==previous.text) {
      conflicts.add(number);
      if (!previous.seed && !isSeed) found.delete(number);
    }
  }
  function addPage(item, url, title, isSeed) {
    const parts=chapterParts(item.text,true);
    if (parts.length || (item.text && title.start)) {
      const readings=parts.length ? parts : [{n:title.start,end:title.end,title:item.title,text:item.text}];
      for (const part of readings) {
        if (!isSeed && part.n>end) continue;
        const entry={url:parts.length>1 ? sectionUrl(url,part.n) : url,title:part.title,text:part.text,seed:isSeed};
        if (part.n===part.end) record(part.n,entry,isSeed);
        else groups.set(entry.url,{...entry,n:part.n,end:part.end});
      }
    } else if (isSeed && item.text) {
      if (labels.length && body) {
        const intro=body.cloneNode(true);
        for (const a of intro.querySelectorAll("a[href]")) a.remove();
        if (!/[\p{L}\p{N}]/u.test(intro.textContent.replace(/(?:章[节節])?目[录錄]/g,""))) return;
      }
      // A numbered index can also carry a preface. Preserve it ahead of its chapters.
      found.set(0,{url,title:item.title,text:item.text,seed:true});
    }
  }
  function enqueue(root, base, linked) {
    for (const a of root?.querySelectorAll("a[href]") || []) {
      const url = localLink(a.getAttribute("href"),base);
      if (!url || readingSite(url)!=="cool18" || new URL(url).pathname!==source.pathname) continue;
      const label=threadTitle(a.textContent);
      const index=/目[录錄]/.test(a.textContent);
      if (label.key!==seed.key && !(linked && !label.key && label.start)) continue;
      if ((!label.start && !index && label.key!==seed.key) || (label.start && label.start>end)) continue;
      const id=threadId(url);
      if (!visited.has(id) && !pending.has(id)) pending.set(id,{url,label,linked,index});
    }
  }
  function enqueueNavigation(item) {
    const current=threadTitle(item.title).start;
    for (const [url,number] of [[item.previous,current ? current-1 : null],[item.next,current ? current+1 : null]]) {
      if (!url || readingSite(url)!=="cool18" || new URL(url).pathname!==source.pathname) continue;
      const id=threadId(url);
      if (!visited.has(id) && !pending.has(id)) pending.set(id,{url,label:{start:number},linked:true,index:false});
    }
  }
  addPage(extracted,page.url,seed,true);
  enqueue(body,page.url,true);
  enqueue(seedDoc,page.url,false);
  enqueueNavigation(extracted);
  function complete() {
    for(let i=1;i<=end;i++) if(!found.has(i)) return false;
    return true;
  }
  let halted=false;
  async function fetchPage(url) {
    if (Date.now()+250 >= deadline) {notes.add("Se agotó el tiempo de búsqueda."); halted=true; return null;}
    try {return await read(url,source.origin);}
    catch(error) {
      if (error.code==="aborted") throw error;
      notes.add("Búsqueda parcial. "+(error.message || "No se pudo leer una página del foro."));
      const localDenial=error.code==="access" && error.status===403;
      if (!localDenial && ["rate_limit","index_budget","robots","robots_unavailable","access","access_challenge","network"].includes(error.code)) halted=true;
      return null;
    }
  }
  let checked=0;
  async function visitPending(earlierOnly=false) {
    while (pending.size && !halted && checked<48) {
      const candidates=[...pending.entries()].filter(([,entry])=>!earlierOnly || entry.index || !entry.label.start || entry.label.start<anchor);
      if (!candidates.length) break;
      const [id,entry]=candidates.sort((a,b)=>Number(b[1].index)-Number(a[1].index) || Number((a[1].label.start||0)>anchor)-Number((b[1].label.start||0)>anchor) || Number(knownThreads.has(a[0]))-Number(knownThreads.has(b[0])) || (a[1].label.start||0)-(b[1].label.start||0))[0];
      pending.delete(id); visited.add(id); checked++;
      const response=await fetchPage(entry.url);
      if (!response || readingSite(response.url)!=="cool18" || threadId(response.url)!==id) continue;
      const item=extract(response.html,response.url,result.selectors);
      if (item.diagnosis.code==="access_required") {notes.add("Un hilo requiere acceso.");halted=true;break;}
      const title=postTitle(item);
      if (title.start>end) continue;
      if (title.key!==seed.key && !(entry.linked && !title.key && title.start && title.start===entry.label.start)) continue;
      const doc=parse(response.html);
      const post=readingContent(doc,"cool18",result.selectors,response.url).body;
      enqueue(post,response.url,true);
      if (!title.start || title.start<end) enqueueNavigation(item);
      addPage(item,response.url,title,false);
    }
  }
  await visitPending(true);
  // Only the forum's search results and chapter links printed inside a post are candidates.
  if (named && !complete()) {
    const query=new URL(source.pathname,source.origin);
    query.search=new URLSearchParams({app:"forum",act:"threadsearch",action:"search",keywords:seed.name,submit:"查询"}).toString();
    let next=query.href;
    const searchVisited=new Set();
    for (let i=0;next && i<4 && !halted;i++) {
      const response=await fetchPage(next);
      if (!response) break;
      const doc=parse(response.html);
      enqueue(doc,response.url,false);
      await visitPending(true);
      searchVisited.add(next);
      const pageNum=u=>Number(new URL(u).searchParams.get("p") || 1);
      const target=Array.from(doc.querySelectorAll("a[href]")).map(a=>localLink(a.getAttribute("href"),response.url)).filter(Boolean)
        .map(u=>new URL(u)).filter(u=>u.pathname===source.pathname && u.searchParams.get("act")==="threadsearch" && u.searchParams.get("keywords")===seed.name && pageNum(u.href)>pageNum(next) && !searchVisited.has(u.href))
        .sort((a,b)=>pageNum(a.href)-pageNum(b.href))[0];
      next=target?.href;
      if (next && i===3) notes.add("Hay más páginas de resultados en el buscador del foro.");
    }
  }
  await visitPending();
  if (pending.size) notes.add("Quedaron publicaciones pendientes de revisar.");
  const entries=[...found.entries()].filter(([n,v])=>v.seed || !conflicts.has(n)).sort((a,b)=>a[0]-b[0]);
  const detected=new Set(entries.map(([n])=>n));
  for (const group of groups.values()) {
    entries.push([group.n,group]);
    notes.add(`Los capítulos ${group.n}–${group.end} aparecen en un solo bloque; se conserva el texto junto.`);
  }
  if (!entries.length) return null;
  entries.sort((a,b)=>a[0]-b[0] || (a[1].end || a[0])-(b[1].end || b[0]));
  const chapters=entries.map(([,v])=>({url:v.url,title:v.title}));
  const missing=Array.from({length:end},(_,i)=>i+1).filter(n=>!detected.has(n));
  const warnings=[`Búsqueda en Cool18 desde el capítulo ${anchor}. Intervalo revisado: 1–${end}. Lecturas localizadas: ${chapters.length}.`];
  if (missing.length) warnings.push("Sin verificar individualmente: "+ranges(missing)+".");
  if (conflicts.size) warnings.push("Hay publicaciones con texto distinto para el mismo número: "+ranges([...conflicts].sort((a,b)=>a-b))+". Se conserva el hilo inicial si corresponde.");
  return {...result,title:seed.name || result.title,chapters,discoveryMode:"toc",expectedCount:chapters.length,hasNavigation:false,canImport:true,
    diagnosis:{...result.diagnosis,code:"ready",method:"cool18-series",chapterLinks:chapters.length},
    warnings:[...warnings,...notes]};
}
