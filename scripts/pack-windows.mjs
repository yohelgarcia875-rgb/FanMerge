// Assemble a clean Windows distribution using only named, versioned files.
import {createHash} from 'node:crypto';
import {readFileSync, writeFileSync, existsSync, mkdirSync} from 'node:fs';
import {join, dirname, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url));
const dir=join(root,'dist','FanMerge-PC');
const data=JSON.parse(readFileSync(join(root,'package.json'),'utf8'));
const names=JSON.parse(readFileSync(join(root,'scripts','windows-files.json'),'utf8'));
const runtime=process.argv[2];
if(!runtime)throw Error('Indica la carpeta descomprimida de Node 24.22.3 para Windows x64.');
if(existsSync(dir))throw Error('La carpeta dist/FanMerge-PC ya existe. Mueve el paquete anterior antes de continuar.');
const nodePath=resolve(runtime);
const hash=bytes=>createHash('sha256').update(bytes).digest('hex');
const engine=readFileSync(join(nodePath,'node.exe'));
if(hash(engine)!=='86fc4785327db5f5c7558dc6156c543b433c313e813a222e088086222ab4afa6')
  throw Error('El ejecutable no coincide con el motor fijado.');
const license=readFileSync(join(nodePath,'LICENSE'));
const files=[];
function add(path,bytes) {
  const target=join(dir,path);
  mkdirSync(dirname(target),{recursive:true});
  writeFileSync(target,bytes,{flag:'wx'});
  files.push({path,bytes:bytes.length,sha256:hash(bytes)});
}
for(const path of names)add(path,readFileSync(join(root,'FanMerge-PC',path)));
add('runtime/node.exe',engine);
add('runtime/LICENSE-nodejs.txt',license);
add('runtime/PROVENANCE.json',readFileSync(join(root,'scripts','node-win-x64.json')));
add('LICENSE',readFileSync(join(root,'LICENSE')));
add('ejemplos/El-tren-de-las-cinco.html',readFileSync(join(root,'ejemplos','El-tren-de-las-cinco.html')));
const manifest={appId:'FanMergeDesktop',name:'FanMerge',version:data.version,platform:'win32-x64',
  nodeVersion:'24.22.3',builtAt:new Date().toISOString(),files};
writeFileSync(join(dir,'package-manifest.json'),JSON.stringify(manifest,null,2)+'\n',{flag:'wx'});
console.log('Paquete verificado por archivo en',dir,files.length);
