import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {mkdtemp,readFile,rm,writeFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {once} from 'node:events';
import {setTimeout as wait} from 'node:timers/promises';

test('Enlace de capítulo, catálogo simulado, lectura, importación y exportaciones', {timeout:35000}, async()=>{
  const dir=await mkdtemp(join(tmpdir(),'fm-lectura-'));
  const app=fileURLToPath(new URL('../FanMerge-PC/server.mjs',import.meta.url));
  const child=spawn(process.execPath,['--import',new URL('./catalogo.mjs',import.meta.url).href,
    app,'--data-dir',dir],{stdio:['ignore','ignore','inherit'],env:{...process.env,NODE_USE_ENV_PROXY:'0'}});
  const exit=once(child,'exit');
  try{
    let state;
    for(let i=0;i<100;i++){
      try{state=JSON.parse(await readFile(join(dir,'engine-state.json'),'utf8'));if(state.port)break;}catch{}
      await wait(50);
    }
    assert.ok(state?.port,'El motor no arrancó');
    const root='http://127.0.0.1:'+state.port+'/api/';
    const headers={Authorization:'Bearer '+state.launchToken,'Content-Type':'application/json'};
    async function api(path,body){
      const r=await fetch(root+path,{headers,method:body?'POST':'GET',body:JSON.stringify(body)});
      if(!r.ok)throw Error(path+' '+r.status+' '+await r.text());
      return r.json();
    }
    const url='https://www.webnovel.com/book/12121212121212121/22222222222222222';
    const denied=await fetch(root+'discover',{headers,method:'POST',body:JSON.stringify({url})});
    assert.equal(denied.ok,false);
    const index=await api('discover',{url,authorized:true});
    assert.equal(index.sourceChapterCount,3);
    assert.equal(index.expectedCount,2);
    assert.deepEqual(index.chapters.map(c=>c.title),['Capítulo 1','Capítulo 2']);
    const {book}=await api('books',{...index,authorized:true});
    const path='books/'+book.id;
    let info;
    for(let i=0;i<180;i++){
      info=await api(path);
      if(info.book.status!=='collecting')break;
      await wait(120);
    }
    assert.equal(info.book.status,'ready',info.book.lastError||info.book.status);
    assert.equal(info.chapters.length,2);
    for (const [i,row] of info.chapters.entries()){
      const {chapter}=await api(path+'/chapters/'+row.id);
      assert.equal(chapter.status,'saved');
      assert.ok(chapter.text.includes('Carta '+(i+1)+', párrafo 9.'));
      assert.ok(chapter.html.includes('<p>'));
    }
    for(const ext of ['epub','docx']){
      const r=await fetch(root+'export/'+book.id+'?format='+ext,{headers});
      assert.equal(r.status,200);
      const bytes=Buffer.from(await r.arrayBuffer());
      assert.equal(bytes.subarray(0,2).toString(),'PK');
      assert.ok(bytes.includes(Buffer.from(ext==='epub'?'META-INF/container.xml':'word/document.xml')));
      if(process.env.FM_EXPORT_TEST_DIR)await writeFile(join(process.env.FM_EXPORT_TEST_DIR,'faro.'+ext),bytes);
    }
    const local=await api('import',{title:'Mi cuento',chapters:[{title:'Inicio',text:'Esta es mi historia.'}]});
    assert.equal(local.book.savedCount,1);
    assert.equal((await api('library')).books.length,2);
    await api('desktop/shutdown',{});
  }finally{
    if(child.exitCode===null)child.kill();
    await exit;
    await rm(dir,{recursive:true,force:true,maxRetries:5});
  }
});
