// Compare the work and chapter IDs as strings. WebNovel IDs can exceed 2^53.
function fmAddress(value, base){
  try{
    const url=new URL(value,base);
    if(url.protocol!=="https:" || !["www.webnovel.com","m.webnovel.com","webnovel.com"].includes(url.hostname) ||
      url.port || url.username || url.password || /%2f|%5c/i.test(url.pathname) || url.pathname.length>3400) return;
    const parts=url.pathname.match(/^\/(?:(\w{2,3})\/)?book\/(?:[^/]+_)?([1-9]\d{0,31})(?:\/(?:(?:[^/]+_)?([1-9]\d{0,31})|(catalog)))?\/?$/);
    if(!parts)return;
    if(url.hostname==="webnovel.com")url.hostname="www.webnovel.com";
    const [_,locale,book,chapter,catalog]=parts;
    // WebNovel may remove the language prefix in its canonical URL.
    // The origin, work and chapter identifiers must remain identical.
    const scope=[url.origin,book].join("|");
    return {origin:url.origin,href:url.origin+url.pathname,book,scope,chapter,catalog:!!catalog,key:scope+"|"+(chapter||catalog||"")};
  }catch{return;}
}
