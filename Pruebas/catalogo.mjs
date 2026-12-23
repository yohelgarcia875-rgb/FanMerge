// Transporte de prueba en memoria. No contacta con la plataforma.
import dns from 'node:dns/promises';
import https from 'node:https';
import {syncBuiltinESMExports} from 'node:module';
import {EventEmitter} from 'node:events';
import {Readable} from 'node:stream';

const book='12121212121212121';
const ids=['21111111111111111','22222222222222222','23333333333333333'];
const host='m.webnovel.com';
const base='/book/'+book;
const catalog='<!doctype html><html><body><h1>Las cartas del faro</h1><div class="volume-item"><ol>'+
  ids.map((id,i)=>`<li><a href="${base}/${id}" ${i===2?'class="locked"':''}><i>${i+1}</i><strong>Capítulo ${i+1}</strong></a></li>`).join('')+
  '</ol></div></body></html>';

function fixture(url) {
  if(![host,'www.webnovel.com'].includes(url.hostname))throw Error('Host inesperado');
  if(url.pathname==='/robots.txt')return 'User-agent: *\nAllow: /\n';
  if(url.pathname===base+'/catalog')return catalog;
  const i=ids.findIndex(id=>url.pathname===base+'/'+id);
  if(i<0||i>1)throw Error('Solicitud inesperada o capítulo bloqueado');
  const title='Capítulo '+(i+1);
  const meta={bookInfo:{bookId:book,bookName:'Las cartas del faro'},
    chapterInfo:{chapterId:ids[i],chapterName:title,isAuth:1,isVip:0}};
  const paragraphs=Array.from({length:9},(_,j)=>
    `<div class="cha-paragraph"><p>Carta ${i+1}, párrafo ${j+1}. La marea había dejado sobre la arena un sobre con el dibujo de un faro y una fecha todavía lejana.</p></div>`).join('');
  return `<!doctype html><html><head><title>${title}</title><script>var chapInfo = ${JSON.stringify(meta)}</script></head><body><div class="chapter_content j_chapter_${ids[i]}"><h1>${title}</h1><div class="cha-words">${paragraphs}</div></div></body></html>`;
}
dns.lookup=async name=>{
  if(![host,'www.webnovel.com'].includes(name))throw Error('DNS externo desactivado');
  return [{address:'1.2.3.4',family:4}];
};
https.request=(url,options,cb)=>{
  const req=new EventEmitter();
  req.end=()=>{
    const text=Buffer.from(fixture(url));
    const incoming=Readable.from([text]);
    incoming.headers={'content-type':url.pathname==='/robots.txt'?'text/plain':'text/html; charset=utf-8','content-length':String(text.length)};
    incoming.statusCode=200;
    queueMicrotask(()=>cb(incoming));
  };
  return req;
};
syncBuiltinESMExports();
globalThis.fetch=async input=>{
  const url=new URL(input?.url||input);
  return new Response(fixture(url),{headers:{'Content-Type':url.pathname==='/robots.txt'?'text/plain':'text/html; charset=utf-8'}});
};
