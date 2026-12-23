const el=id=>document.getElementById(id);
const params=new URLSearchParams(location.search);
const book=encodeURIComponent(params.get('book')||'');
const query='?allowPartial='+(params.get('allowPartial')==='1'?'1':'0');
const api='/api/reading/'+book+'/';
const word='/api/export/'+book+query+'&format=docx';
let entries=[],models=[],control=null,translatedKey='';
async function request(url,data,signal) {
  const res=await fetch(url,data?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data),signal}:{signal});
  const body=await res.json(); if(!res.ok)throw new Error(body.error||'La operación no pudo completarse.');return body;
}
function say(text){el('status').textContent=text;}
try{
  const plan=await request(api+'chapters'+query);
  entries=plan.entries;el('title').textContent=plan.title;
  const link=el('original');link.href=word;link.className='download';link.hidden=false;link.click();
  el('check').disabled=false;
}catch(e){say(e.message);}
el('check').onclick=async()=>{
  el('go').disabled=true;el('check').disabled=true;el('result').hidden=true;el('chooser').hidden=true;
  try{
    models=(await request('/api/reading/models')).models;
    el('model').replaceChildren(...models.map(m=>new Option(m.name,m.name)));
    el('chooser').hidden=!models.length;el('go').disabled=!models.length;
    say(models.length?'Elige un modelo para traducir.':'Instala Turbo u Ollama y vuelve a buscar.');
  }catch(e){say(e.message);}finally{el('check').disabled=false;}
};
el('model').onchange=()=>{el('result').hidden=true;};
el('go').onclick=async()=>{
  const model=models.find(m=>m.name===el('model').value);if(!model)return;
  control=new AbortController();el('stop').disabled=false;
  for(const id of ['go','model','check'])el(id).disabled=true;
  el('result').hidden=true;const bar=el('progress');bar.hidden=false;bar.max=entries.length;bar.value=0;
  try{
    for(const c of entries){
      say('Traduciendo el capítulo '+c.n+' · '+bar.value+' de '+entries.length+' listos');
      await request(api+'translate'+query,{chapter:c.id,model:model.name,digest:model.digest},control.signal);bar.value++;
    }
    translatedKey=model.name+'@'+model.digest;
    el('translated').href=word+'&model='+encodeURIComponent(translatedKey);el('pdf').href='/print/'+book+query+'&model='+encodeURIComponent(translatedKey);el('result').hidden=false;
    say('Traducción lista. Descarga el documento en español.');
  }catch(e){say(control.signal.aborted?'Traducción detenida. Los capítulos terminados están guardados.':e.message);}
  finally{control=null;el('stop').disabled=true;for(const id of ['go','model','check'])el(id).disabled=false;}
};
el('stop').onclick=()=>control?.abort();
