// Local authenticated rendezvous between FanMerge and its own panel. The
// browser owns the tab and its session. Only public titles/paragraphs cross.
import { randomUUID } from "node:crypto";
const clients=new Map(), pending=new Map(), books=new Map();
const idleMs=15*60_000;
const uuid=/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/;
function cleanup(){
  for(const [id,entry] of clients)if(Date.now()-entry.seen>55_000 && !entry.send)clients.delete(id);
  for(const [key,entry] of books)if(Date.now()-entry.seen>idleMs)books.delete(key);
}
function deliver(client,packet){
  if(client.send)client.send(packet);
  else if(client.queue.length<32)client.queue.push(packet);
}
export function stopWatch(link,work){
  const c=clients.get(link?.client);
  if(c?.leases)deliver(c,{idle:work});
}
export function supportsLeases(link) {
  return clients.get(link?.client)?.leases === true;
}
export async function panelCommand(action,body,signal){
  cleanup();
  const id=body.client;
  if(typeof id!=="string" || !uuid.test(id))return {ok:false};
  let c=clients.get(id);
  if(action==="connect"){
    if(!c && clients.size<12)clients.set(id,{seen:Date.now(),queue:[],leases:body.protocol===2,receipts:new Map()});
    return {ok:clients.has(id)};
  }
  if(!c)return {ok:false};
  c.seen=Date.now();
  if(action==="next"){
    c.send?.({});
    if(c.queue.length)return c.queue.shift();
    return new Promise(resolve=>{
      const done=packet=>{
        clearTimeout(timer);
        signal.removeEventListener("abort",abort);
        if(c.send===done)c.send=undefined;
        resolve(packet);
      };
      const abort=()=>done({});
      const timer=setTimeout(abort,Number.isInteger(body.wait)?Math.max(0,Math.min(20000,body.wait)):14000);
      c.send=done;
      if(signal.aborted)abort();
      else signal.addEventListener("abort",abort,{once:true});
    });
  }
  if(action==="result" || action==="read-ended"){
    const job=pending.get(body.id);
    if(!job && c.receipts.has(body.id))return {ok:true,duplicate:true};
    if(!job || job.client!==id)return {ok:false};
    if(action==="read-ended"){
      if(!job.release)return {ok:false};
      job.release(body.timing);
      return {ok:true};
    }
    if(body.result?.status==="verification_pending" && job.onVerification){
      if(!job.reported){job.reported=true; job.onVerification();}
      return {ok:true};
    }
    if(c.receipts.size>=128)c.receipts.delete(c.receipts.keys().next().value);
    c.receipts.set(body.id,true);
    job.done(body.result);
    return {ok:true};
  }
  return {ok:false};
}
export function closeTabs(){
  for(const c of clients.values())c.send?.({ok:false});
  for(const j of pending.values())j.done({status:"closed"});
  clients.clear();books.clear();
}
export function tabBook(key){
  const state=books.get(key);
  if(state && Date.now()-state.seen<=idleMs)return state;
  books.delete(key);
}
export function detachIndex(key){books.delete(key);}
export function attachIndex(key,client,chapterIds){
  cleanup();
  if(books.size>=64)books.delete(books.keys().next().value);
  books.set(key,{client,seen:Date.now(),ids:new Set(chapterIds)});
}
const notes=Object.freeze({
  dynamic:"La página necesita una pestaña para mostrar el texto. En Motor de PC desactiva «Lectura en segundo plano» y pulsa «Retomar en WebNovel» en Descargas.",
  unavailable:"El navegador no pudo leer el capítulo en segundo plano. La obra queda en pausa. Revisa la pestaña de WebNovel antes de continuar.",
  loop:"La verificación de WebNovel volvió a empezar. Se detuvo la lectura sin repetir la consulta. Cierra la pestaña de la obra si sigue recargándose. Si la verificación se repite también al abrir la obra por tu cuenta, inténtalo más tarde.",
  closed:"Se cerró la pestaña de WebNovel. Si ya guardaste la obra, pulsa «Retomar en WebNovel» en Descargas.",
  consent:"Abre el enlace desde «Añadir historia» y confirma el permiso de lectura.",
  moved:"La pestaña cambió de obra o de capítulo. No se leyó su contenido.",
  login:"WebNovel requiere una cuenta. Solo se admiten páginas públicas.",
  http403:"WebNovel denegó la lectura (HTTP 403). Se guardó el progreso. Comprueba el acceso en el navegador antes de retomar la descarga.",
  http445:"WebNovel interrumpió la lectura (HTTP 445). Se conservó el progreso y la obra queda en pausa.",
  denied:"WebNovel denegó el acceso en la pestaña. Se detuvo la lectura.",
  locked:"Este capítulo tiene acceso restringido. No se guardó el contenido.",
  timeout:"No apareció un índice o texto público en la pestaña de WebNovel.",
  size:"El contenido supera el tamaño admitido por el lector.",
  unreadable:"No se pudo reconocer la página de WebNovel."
});
export async function requestPage({client,target,signal,fail,catalog,onVerification,background=false}){
  cleanup();
  const c=clients.get(client);
  if(!c)throw fail("No se pudo conectar con el complemento. Vuelve a abrir FanMerge en el navegador donde lo instalaste.");
  if(signal.aborted)throw signal.reason;
  const id=randomUUID();
  const entry=background && c.leases ? onVerification?.entry : null;
  const packet={id,url:target,background:!catalog && background,waitForUser:!!onVerification};
  if(entry){
    if(entry.plan.urls[entry.index]!==target || Date.now()>=entry.plan.until)throw fail(notes.timeout);
    packet.lease=entry.plan;
    packet.index=entry.index;
    delete packet.url;
  }
  const result=await new Promise((resolve,reject)=>{
    const clear=()=>{clearTimeout(timer);pending.delete(id);signal.removeEventListener("abort",abort);};
    const abort=()=>{
      clear();
      c.queue=c.queue.filter(item=>item.id!==id);
      deliver(c,{cancel:id});
      reject(signal.reason);
    };
    const timer=entry ? setTimeout(()=>{
      clear();
      c.queue=c.queue.filter(item=>item.id!==id);
      deliver(c,{cancel:id});
      resolve({status:"timeout"});
    },Math.max(1, Math.min(35000,entry.plan.until-Date.now()))) : undefined;
    pending.set(id,{client,onVerification,release:entry?.release,done:r=>{clear();resolve(r);}});
    signal.addEventListener("abort",abort,{once:true});
    deliver(c,packet);
  });
  if(result?.status!=="rate" && Number.isSafeInteger(result?.retry) && result.retry>0)
    await onVerification?.reserve?.(result.retry);
  if(result?.status==="verification_timeout")throw fail("Se agotaron los 3 minutos de verificación. En Descargas, pulsa «Retomar en WebNovel» para continuar.");
  if(background && !catalog && result?.status==="verify")throw fail("WebNovel solicita una verificación. La lectura se detuvo y se conservó el progreso. Revisa WebNovel en tu navegador. Para continuar en la pestaña, desactiva la lectura en segundo plano y pulsa «Retomar en WebNovel».");
  if(result?.status==="verify")throw fail(catalog ?
      "WebNovel sigue pidiendo una comprobación. Se agotaron los 3 minutos." :
      "WebNovel pide una comprobación. Actualiza el complemento y pulsa «Retomar en WebNovel» en Descargas.");
  if(result?.status==="rate")return {rate:true,retry:Number.isSafeInteger(result.retry) && result.retry>0?Math.max(120,result.retry):120};
  if(["dynamic","closed","consent","unavailable","unreadable","timeout","size","moved"].includes(result?.status)){
    const error=fail(notes[result.status]);
    error.readerFailure=true;
    throw error;
  }
  if(result?.status!=="ready")throw fail(Object.hasOwn(notes,result?.status)?notes[result.status]:notes.unreadable);
  return result;
}

// Normalise structured public data for the existing, independently validated
// WebNovel parser. Never pass through site HTML, script text or arbitrary URLs.
export function tabDocument(info,{route,chapterId,parse,escape,fail,escaped}){
  const clean=str=>typeof str==="string"?str.slice(0,500).trim():"";
  const literal=value=>JSON.stringify(value).replace(/</g,"\\u003c");
  const source=parse(info.url);
  if(!source || info.book!==route.bookId || source.bookId!==route.bookId ||
      route.url.origin!==source.url.origin || (source.locale && route.locale && source.locale!==route.locale) ||
      source.chapterId!==chapterId)throw fail(notes.moved);
  const book={bookId:route.bookId,bookName:clean(info.title),authorName:clean(info.author),
      languageName:clean(info.language),totalChapterNum:Number.isSafeInteger(info.total) && info.total>0?info.total:0};
  if(!chapterId){
    if(!Array.isArray(info.items) || !info.items.length || info.items.length>50000)throw fail(notes.unreadable);
    const rows=info.items.map((item,i)=>{
      const part=parse(item.url);
      if(!part?.chapterId || part.bookId!==route.bookId || part.url.origin!==route.url.origin || (part.locale && route.locale && part.locale!==route.locale))
        throw fail(notes.moved);
      const n=Number.isSafeInteger(item.n)&&item.n>0?item.n:i+1;
      const title=clean(item.title)||"Capítulo "+n;
      return '<li><a href="'+escape(part.url.origin+part.url.pathname)+'"'+(item.free===true?"":' class="locked"')+'><i>'+n+'</i><strong>'+escape(title)+'</strong></a></li>';
    });
    return '<!doctype html><html><head><script>g_data.book = '+literal(book)+'</script></head><body><h1>'+
      escape(book.bookName)+'</h1><div class="volume-item"><ol>'+rows.join("")+'</ol></div></body></html>';
  }
  if(info.chapter!==chapterId || !Array.isArray(info.paragraphs) || !info.paragraphs.length)throw fail(notes.moved);
  const {isAuth,isVip,vipStatus,price,encryptType,isToApp}=info.flags||{};
  if(![1,"1",true].includes(isAuth) || [isVip,vipStatus,price,encryptType,isToApp].some(v=>v!=null && ![false,0,"0"].includes(v)))
    throw fail(notes.locked);
  // Keep markup, plain text, hash and export on the same list of paragraphs.
  const folded=x=>typeof x==="string" ? x.normalize("NFC").trim().replace(/\s+/gu," ").toLowerCase() : "";
  if(info.paragraphs.length>1 && folded(info.name) && folded(info.name)===folded(info.paragraphs[0]))
    info.paragraphs=info.paragraphs.slice(1);
  const meta={bookInfo:book,chapterInfo:{chapterId,chapterName:clean(info.name),isAuth,isVip,vipStatus,price,encryptType,isToApp}};
  const body=info.paragraphs.map(p=>{
    if(typeof p!=="string" || !p.trim())throw fail(notes.unreadable);
    const paragraph="<p>"+escape(p)+"</p>";
    if(escaped)escaped.push(paragraph);
    return '<div class="cha-paragraph">'+paragraph+'</div>';
  }).join("");
  return '<!doctype html><html><head><script>var chapInfo = '+literal(meta)+'</script></head><body>'+
    '<div class="chapter_content j_chapter_'+chapterId+'"><div class="cha-words">'+body+'</div></div></body></html>';
}
