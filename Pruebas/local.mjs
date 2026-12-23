import dns from 'node:dns/promises';
import https from 'node:https';
import {syncBuiltinESMExports} from 'node:module';
import {EventEmitter} from 'node:events';
import {Readable} from 'node:stream';
const original=dns.lookup;
dns.lookup=(host,opt)=>['m.webnovel.com','www.webnovel.com'].includes(host)?Promise.resolve([{address:'1.2.3.4',family:4}]):original(host,opt);
https.request=(url,options,cb)=>{
 const req=new EventEmitter();
 req.end=()=>{
   if(url.pathname!=='/robots.txt')throw new Error('No hay acceso exterior en esta prueba');
   console.log("Test delay",process.env.CRAWL);
   const bytes=Buffer.from('User-agent: *\nAllow: /\n'+(process.env.CRAWL?'Crawl-delay: '+process.env.CRAWL+'\n':''));
   const body=Readable.from([bytes]);
   body.headers={'content-type':'text/plain','content-length':String(bytes.length)};
   body.statusCode=200;
   queueMicrotask(()=>cb(body));
 };
 return req;
};
syncBuiltinESMExports();
const doFetch=globalThis.fetch;
globalThis.fetch=async(input,init)=>{
 const target=new URL(input?.url||input);
 if(target.hostname==='127.0.0.1')return doFetch(input,init);
 if(target.pathname==='/robots.txt'&&['www.webnovel.com','m.webnovel.com'].includes(target.hostname)){
  console.log('Reglas para la prueba local',process.env.CRAWL||0);
  return new Response('User-agent: *\nAllow: /\n'+(process.env.CRAWL?'Crawl-delay: '+process.env.CRAWL+'\n':''),{headers:{'Content-Type':'text/plain'}});
 }
 throw Error("Conexión externa desactivada");
};
