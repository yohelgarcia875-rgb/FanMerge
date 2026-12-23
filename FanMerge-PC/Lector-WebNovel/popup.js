"use strict";
(async()=>{
  const label=document.querySelector("#title"),status=document.querySelector("#status"),send=document.querySelector("#send");
  const explain=()=>{status.textContent="Abre FanMerge en este perfil del navegador y vuelve a pulsar el icono del lector.";};
  try{
    const [tab]=await chrome.tabs.query({active:true,currentWindow:true});
    const address=fmAddress(tab?.url);
    if(!address)return;
    label.textContent=(tab.title||"WebNovel").slice(0,200);
    const {lastPanel}=await chrome.storage.session.get("lastPanel");
    if(!Number.isInteger(lastPanel)){explain();return;}
    status.textContent="Se enviará solo el enlace. Revisa el permiso y empieza la descarga en FanMerge.";
    send.disabled=false;
    send.addEventListener("click",async()=>{
      send.disabled=true;
      try{
        const reply=await chrome.tabs.sendMessage(lastPanel,{op:"fillStory",url:address.href},{frameId:0});
        if(!reply?.ok){
          if(reply?.error)status.textContent=reply.error;
          else explain();
          return;
        }
        status.textContent="Enlace enviado. Continúa en FanMerge.";
        const panel=await chrome.tabs.update(lastPanel,{active:true});
        await chrome.windows.update(panel.windowId,{focused:true});
      }catch{explain();}
    });
  }catch{explain();}
})();
