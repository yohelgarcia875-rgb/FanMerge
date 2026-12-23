import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';

test('El importador de la interfaz separa las dos secciones del cuento', async()=>{
  const contents=await readFile(new URL('../ejemplos/El-tren-de-las-cinco.html', import.meta.url));
  const file=new File([contents],'El-tren-de-las-cinco.html',{type:'text/html'});
  let result;
  globalThis.self={postMessage:message=>{result=message}};
  try {
    await import('../FanMerge-PC/ui/assets/import-worker-Cgmf5j_x.js');
    await self.onmessage({data:{file}});
    assert.equal(result.ok,true,result.error);
    assert.equal(result.book.title,'El tren de las cinco');
    assert.equal(result.book.chapters.length,2);
    assert.match(result.book.chapters[0].text,/boleto azul/);
    assert.match(result.book.chapters[1].text,/maquinista/);
    assert.doesNotMatch(result.book.chapters[0].text,/maquinista/);
  } finally {delete globalThis.self;}
});
