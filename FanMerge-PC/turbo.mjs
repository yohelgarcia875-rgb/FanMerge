import {spawn} from 'node:child_process';
import {join,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {access} from 'node:fs/promises';
import {createInterface} from 'node:readline';
const root=join(process.env.LOCALAPPDATA||'', 'FanMerge','turbo');
const exe=join(root,'venv','Scripts','python.exe');
const script=join(dirname(fileURLToPath(import.meta.url)),'turbo.py');
export const turboName='Turbo EN-ES (Marian INT8)';
const variants=[{name:turboName,lang:'en',dir:'en'},{name:'Turbo chino simplificado - ES',lang:'zh',dir:'multi'},{name:'Turbo chino tradicional - ES',lang:'zt',dir:'multi'},{name:'Turbo japones - ES',lang:'ja',dir:'multi'}];
export const isTurbo=name=>variants.some(v=>v.name===name);
export async function turboModels() {
  const result=[];
  for (const v of variants) {
    try {
      const required = ['model.bin','config.json','tokenizer_config.json','shared_vocabulary.json',
        ...(v.dir==='en' ? ['source.spm','target.spm','vocab.json'] : ['tokenizer.json'])];
      await access(exe);
      await Promise.all(required.map(file=>access(join(root,v.dir,file))));
      result.push({name:v.name,digest:'turbo-v2-'+v.lang});
    } catch { /* El instalador aún no terminó este modelo. */ }
  }
  return result;
}
let child,queue=Promise.resolve();
const SEP="\n[[FM_SEP]]\n";
const GROUP_SIZE=20;
function start(){
  const p=spawn(exe,["-u",script,"run"],{
    windowsHide:true,stdio:["pipe","pipe","pipe"],
    env:{...process.env,PYTHONUTF8:"1",PYTHONIOENCODING:"utf-8"}
  });
  p.stderr.resume();
  p.on("error",()=>{});
  p.stdin.on("error",()=>{});
  const current={p,lines:createInterface({input:p.stdout,crlfDelay:Infinity})};
  child=current;
  p.once("close",()=>{if(child===current)child=null;});
  return current;
}
function run(paragraphs,signal,lang,book){
  return new Promise((resolve,reject)=>{
    if(signal?.aborted)return reject(Error("Traducción detenida"));
    const current=child||start();
    const {p,lines}=current;
    let timer,settled=false;
    function finish(error,value){
      if(settled)return;
      settled=true;
      clearTimeout(timer);
      lines.off("line",onLine);
      p.off("close",onClose);
      p.off("error",onError);
      signal?.removeEventListener("abort",abort);
      if(error)reject(error);
      else resolve(value);
    }
    const onClose=()=>finish(Error("Turbo se cerró"));
    const onError=error=>{if(child===current)child=null;finish(error);};
    function abort(){
      if(child===current)child=null;
      p.kill();
      finish(Error("Traducción detenida"));
    }
    function onLine(line){
      try{
        const r=JSON.parse(line);
        if(r.error)throw Object.assign(Error(r.error),{mismatch:r.code==="segment_count"});
        if(!Array.isArray(r.paragraphs) || r.paragraphs.length!==paragraphs.length ||
           r.paragraphs.some((x,i)=>typeof x!=="string" || (!x.trim() && paragraphs[i].trim())))
          throw Object.assign(Error("Respuesta incompleta"),{mismatch:true});
        finish(null,r.paragraphs);
      }catch(error){finish(error);}
    }
    lines.once("line",onLine);
    p.once("close",onClose);
    p.once("error",onError);
    signal?.addEventListener("abort",abort,{once:true});
    timer=setTimeout(abort,300000);
    // The separator is a transport delimiter, never input to the tokenizer.
    const data=paragraphs.length>1?{joined:paragraphs.join(SEP),count:paragraphs.length}:{paragraphs};
    p.stdin.write(JSON.stringify({...data,lang,book})+"\n","utf8",error=>{if(error)onError(error);});
  });
}
export async function turboTranslate(paragraphs,signal,model=turboName,book){
  const job=queue.then(async()=>{
    const result=[];
    const variant=variants.find(v=>v.name===model);
    if(!variant)throw Error("Modelo Turbo no disponible");
    const translate=parts=>run(parts,signal,variant.lang,book);
    for(let i=0;i<paragraphs.length;i+=GROUP_SIZE){
      const group=paragraphs.slice(i,i+GROUP_SIZE);
      if(!group.some(p=>p.includes("[[FM_SEP]]"))){
        try{result.push(...await translate(group));continue;}
        catch(error){if(!error.mismatch || group.length===1)throw error;}
      }
      for(const part of group)result.push(...await translate([part]));
    }
    return result;
  });
  queue=job.catch(()=>{});
  return job;
}

// The worker exits on EOF after finishing its current batch and committing its cache.
export function closeTurbo() {
  const worker = child;
  child = null;
  if (worker && !worker.p.stdin.destroyed) worker.p.stdin.end();
}
