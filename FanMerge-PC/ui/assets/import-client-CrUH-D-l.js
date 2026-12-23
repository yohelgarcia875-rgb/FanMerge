function e(e){return new Promise((t,n)=>{if(typeof Worker>`u`){n(Error(`Este navegador no permite procesar archivos en segundo plano. Abre FanMerge en un navegador actualizado o usa Pegar texto.`));return}let r=new Worker(new URL(`/assets/import-worker-Cgmf5j_x.js`,``+import.meta.url),{type:`module`}),i=()=>{clearTimeout(a),r.terminate()},a=setTimeout(()=>{i(),n(Error(`El archivo necesita más tiempo del previsto. No se perdió contenido guardado. Divídelo en volúmenes y vuelve a importarlo.`))},12e4);r.onmessage=e=>{i(),e.data.ok&&e.data.book?t(e.data.book):n(Error(e.data.error||`No se pudo analizar el archivo.`))},r.onerror=()=>{i(),n(Error(`El procesador del archivo se interrumpió. La biblioteca sigue disponible; vuelve a seleccionar el archivo.`))};try{r.postMessage(Array.isArray(e) ? {files:e} : {file:e})}catch{i(),n(Error(`No se pudo abrir este archivo en el procesador. Vuelve a seleccionarlo.`))}})}export{e as importBookInWorker};
export async function importSourceKey(files) {
  const digests=[];
  for (const file of files) {
    const hash=await crypto.subtle.digest("SHA-256",await file.arrayBuffer());
    digests.push(Array.from(new Uint8Array(hash),b=>b.toString(16).padStart(2,"0")).join(""));
  }
  if (digests.length===1) return "fm-file-v1:"+digests[0];
  const hash=await crypto.subtle.digest("SHA-256",new TextEncoder().encode(digests.sort().join("|")));
  return "fm-cool18-files-v1:"+Array.from(new Uint8Array(hash),b=>b.toString(16).padStart(2,"0")).join("");
}
