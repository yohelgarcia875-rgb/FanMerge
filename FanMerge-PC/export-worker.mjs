// Read one WAL snapshot. A new chunk is sent only on demand. No cookies,
// browser headers, URL tokens or write connections are passed to this thread.
import { parentPort, workerData } from "node:worker_threads";
import { openExportSnapshot } from "./server.mjs";

const { file, path } = workerData;
const { response, close } = await openExportSnapshot(file,path);
const reader = response.body.getReader();
parentPort.postMessage({ status:response.status, headers:[...response.headers] });
let pulling = false;
parentPort.on("message",async message=>{
  if(message!=="pull" || pulling)return;
  pulling=true;
  try {
    const chunks=[];
    let size=0,done=false;
    while(size<65536 && chunks.length<64){
      const next=await reader.read();
      if(next.done){done=true;break;}
      chunks.push(next.value);
      size+=next.value.byteLength;
    }
    if(size){
      const block=new Uint8Array(size);
      let offset=0;
      for(const chunk of chunks){block.set(chunk,offset);offset+=chunk.byteLength;}
      parentPort.postMessage({block},[block.buffer]);
    }
    if(done){
      close();
      parentPort.postMessage({done:true});
      parentPort.close();
    }
  } catch {
    try{ close(); } finally { parentPort.postMessage({failed:true});parentPort.close(); }
  } finally {pulling=false;}
});

