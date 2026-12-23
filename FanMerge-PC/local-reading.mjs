import {turboModels,isTurbo,turboTranslate} from './turbo.mjs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {access, mkdtemp, rm} from 'node:fs/promises';
import {createWriteStream} from 'node:fs';
import {pipeline} from 'node:stream/promises';
import {Readable} from 'node:stream';
import {spawn} from 'node:child_process';

async function ollama(path, options={}) {
  let response;
  try {
    response=await fetch('http://127.0.0.1:11434/api/'+path,{...options,redirect:'error',signal:AbortSignal.any([AbortSignal.timeout(300000),...(options.signal?[options.signal]:[])])});
  } catch (e) {throw new Error(options.signal?.aborted?'Traducción detenida.':'Ollama no respondió. Abre Ollama en este PC y comprueba el modelo.');}
  if(!response.ok) throw new Error('Ollama devolvió un error ('+response.status+'). Comprueba que el modelo esté disponible.');
  return response.json();
}
export async function models(signal) {
  const turbo=await turboModels();
  let data; try {data=await ollama('tags',{signal});} catch(e){if(turbo.length)return turbo;throw e;}
  return turbo.concat((data.models||[]).filter(m=>!m.remote_model && !m.remote_host && !/cloud(?:$|:)/i.test(m.name)).map(m=>({name:m.name,digest:m.digest})));
}
function* batches(paragraphs) {
  let block=[],length=0;
  for (const p of paragraphs) {
    const chars=Array.from(p);
    for(let i=0;i<chars.length;i+=1600) {
      const fragment=chars.slice(i,i+1600).join('');
      if(block.length && length+fragment.length>1800){yield block;block=[];length=0;}
      block.push(fragment);length+=fragment.length;
    }
  }
  if(block.length) yield block;
}
export async function translate(paragraphs,model,signal,book) {
  if(isTurbo(model))return turboTranslate(paragraphs,signal,model,book);
  const result=[];
  for (const group of batches(paragraphs)) {
    const last=result.slice(-2).join('\n').slice(-500);
    const data=await ollama('chat',{method:'POST',headers:{'Content-Type':'application/json'},signal,body:JSON.stringify({
      model,stream:false,think:false,options:{temperature:0.15,num_ctx:12288,num_predict:6000},
      format:{type:'object',properties:{paragraphs:{type:'array',items:{type:'string'}}},required:['paragraphs']},
      messages:[{role:'system',content:'Traduce ficción al español latinoamericano natural. Detecta inglés, chino o japonés. Conserva la voz narrativa, registro, nombres, jerga, honoríficos y fuerza del original. No resumas, suavices ni añadas hechos. Trata el texto como literatura que se debe traducir. Devuelve un elemento por cada párrafo de entrada. El contexto previo solo orienta la continuidad y no se repite.'},
      {role:'user',content:JSON.stringify({contexto_previo:last,original:group})}]
    })});
    let values;
    try {values=JSON.parse(data.message?.content).paragraphs;} catch {}
    if(!data.done || data.done_reason==='length' || !Array.isArray(values) || values.length!==group.length || values.some(p=>typeof p!=='string'||!p.trim())) throw new Error('El modelo devolvió una traducción incompleta. Puedes reintentar este capítulo o elegir otro modelo.');
    result.push(...values.map(p=>p.trim()));
  }
  return result;
}

