import {chapterParts,threadTitle} from "./cool18-series.mjs";
const chapterPath = /^(\/novel\/[^/]+)\/chapter-(\d+)(?:-[^/]+)?\/?$/i;
const freeHost = /^(?:www\.)?freewebnovel\.com$/i;
const forumHost = /^(?:www\.)?cool18\.com$/i;

export function readingSite(source) {
  if (!source) return null;
  let url;
  try { url = new URL(source); } catch { return null; }
  if (freeHost.test(url.hostname) && chapterPath.test(url.pathname)) return "freewebnovel";
  if (forumHost.test(url.hostname) && /^\/bbs\d+\/index\.php$/i.test(url.pathname)
      && url.searchParams.get("act") === "threadview" && /^\d+$/.test(url.searchParams.get("tid"))) return "cool18";
  return null;
}

export function pastedThreadUrl(value) {
  if (typeof value !== "string" || !/^https:\/\/(?:www\.)?cool18\.com\//i.test(value)) return value;
  return value.replace(/(?:\\&|&amp;)(?=[\w-]+=)/gi, "&");
}

export function decodeReadingPage(bytes, type, site) {
  if (bytes[0] === 0xff && bytes[1] === 0xfe) return new TextDecoder("utf-16le").decode(bytes);
  if (bytes[0] === 0xfe && bytes[1] === 0xff) return new TextDecoder("utf-16be").decode(bytes);
  const header = new TextDecoder("windows-1252").decode(bytes.subarray(0, 8192));
  const charset = type.match(/charset\s*=\s*["']?([\w-]+)/i)?.[1]
    || header.match(/<meta\b[^>]*?charset\s*=\s*["']?([\w-]+)/i)?.[1];
  // A browser may save a page as UTF-8 while retaining its original Chinese meta tag.
  try { return new TextDecoder("utf-8", {fatal:true}).decode(bytes); } catch {}
  const encoding = charset || (site === "cool18" || /cool18\.com/i.test(header) ? "gb18030" : "");
  if (!encoding) throw new Error("La página tiene una codificación desconocida. Guárdala como UTF-8.");
  return new TextDecoder(/^(?:gb2312|gbk|x-gbk)$/i.test(encoding) ? "gb18030" : encoding, {fatal:true}).decode(bytes);
}

export function savedForumUrl(document,raw) {
  const candidates=[
    raw.slice(0,4096).match(/<!--\s*saved from url=\(\d+\)(https?:\/\/[^\s>]+)/i)?.[1],
    document.querySelector("link[rel=canonical]")?.getAttribute("href"),
    document.querySelector('meta[property="og:url"]')?.getAttribute("content")
  ];
  for (const candidate of candidates) {
    const value=candidate?.replace(/&amp;/gi,"&");
    if (readingSite(value)==="cool18") return value;
  }
  return null;
}

// A complete numbered directory in the post can identify its own targets even in a browser translation.
function directoryInPost(body,source,headline) {
  const span=headline.normalize("NFKC").match(/(?:^|[\s】\]])1\s*[-~–—至]\s*(\d{1,4})(?=\s|$|[)】\]])/);
  if (!source || !span || !body) return null;
  const total=Number(span[1]),origin=new URL(source);
  const links=new Map(),numbers=new Set(),listed=[];
  for (const a of body.querySelectorAll("a[href]")) {
    const text=a.textContent.normalize("NFKC").trim();
    if (!text) continue;
    const range=text.match(/(?:[（(]\s*(\d{1,4})(?:\s*[-~–—至]\s*(\d{1,4}))?\s*\)?$)/);
    if (!range || !/[【\[《][^】\]》]+[】\]》]/.test(text)) continue;
    let u;
    try {u=new URL(a.getAttribute("href"),source);} catch {continue;}
    if (readingSite(u.href)!=="cool18" || u.origin!==origin.origin || u.pathname!==origin.pathname) continue;
    const id=u.searchParams.get("tid");
    if (id===origin.searchParams.get("tid")) continue;
    const first=Number(range[1]),last=Number(range[2] || range[1]);
    if (!first || last<first || last>total) continue;
    listed.push(a);
    if (links.has(id)) {
      const old=links.get(id);
      if (old.first!==first || old.last!==last) return null;
      continue;
    }
    for (let n=first;n<=last;n++) {if(numbers.has(n)) return null; numbers.add(n);}
    u.hash="";
    links.set(id,{url:u.href,first,last});
  }
  const rows=[...links.values()].sort((a,b)=>a.first-b.first);
  if (rows.length<2 || rows.at(-1).last!==total || rows.some((v,i)=>i && v.first!==rows[i-1].last+1)) return null;
  return {source,total,rows,listed};
}

export function forumPlan(directory,parts) {
  if (!directory || !parts.length) return null;
  const firstLinked=directory.rows[0].first;
  const local=parts.map(p=>p.n).sort((a,b)=>a-b);
  if (local.length!==firstLinked-1 || local.some((n,i)=>n!==i+1) || parts.some(p=>p.n!==p.end)) return null;
  return {source:directory.source,total:directory.total,rows:directory.rows,local};
}
export function savedReadingSite(document, raw) {
  const addresses = [
    raw.slice(0, 4096).match(/<!--\s*saved from url=\(\d+\)(https?:\/\/[^\s>]+)/i)?.[1],
    document.querySelector("link[rel=canonical]")?.getAttribute("href"),
    document.querySelector('meta[property="og:url"]')?.getAttribute("content"),
    document.querySelector("base[href]")?.getAttribute("href")
  ];
  for (const address of addresses) {
    const site = readingSite(address?.replace(/&amp;/gi, "&"));
    if (site) return site;
  }
  const title = document.querySelector("title")?.textContent || "";
  if (/free\s*web\s*novel/i.test(title) && /chapter\s*\d+/i.test(title)) return "freewebnovel";
  if (/cool18\.com/i.test(title) && document.querySelector("pre,.t_subject")) return "cool18";
  return null;
}

function chapterHeading(node) {
  return node?.matches("h1,h2,h3,h4,h5,h6,b,strong,center") && threadTitle(node.textContent).start;
}

function forumBody(document) {
  const article=document.querySelector('[itemprop="articleBody"],.article-content,#threadcontent');
  if (article) return article;
  const first=document.querySelector("#content pre") || document.querySelector("pre");
  if (!first) return null;
  const group=document.createElement("div");
  let previous=first.previousElementSibling;
  while (previous?.matches("br,hr")) previous=previous.previousElementSibling;
  const begin=chapterHeading(previous) ? previous : first;
  let last=first;
  for (let node=first.nextElementSibling;node;node=node.nextElementSibling) {
    if (node.matches("hr,br")) continue;
    if (!node.matches("pre") && !chapterHeading(node)) break;
    last=node;
  }
  if (begin===last) return first;
  for (let node=begin;node;node=node.nextSibling) {
    group.appendChild(node.cloneNode(true));
    if (node===last) break;
  }
  return group;
}

// Convert a numbered contents link into a heading only where its target actually exists.
function applyForumIndex(body,source) {
  const targets=new Map();
  for (const node of body.querySelectorAll("[id],a[name]")) {
    const keys=new Set([node.id,node.getAttribute("name")].filter(Boolean));
    for (const key of keys) targets.set(key,targets.has(key) ? null : node);
  }
  const entries=new Map();
  for (const link of body.querySelectorAll("a[href]")) {
    const href=link.getAttribute("href");
    if (!href.includes("#")) continue;
    let fragment;
    try {
      if (href.startsWith("#")) fragment=decodeURIComponent(href.slice(1));
      else {
        if (!source) continue;
        const page=new URL(source), dest=new URL(href,page);
        if (dest.origin!==page.origin || dest.pathname!==page.pathname || dest.searchParams.get("tid")!==page.searchParams.get("tid") || readingSite(dest.href)!=="cool18") continue;
        fragment=decodeURIComponent(dest.hash.slice(1));
      }
    } catch {continue;}
    const target=targets.get(fragment);
    const label=link.textContent.trim();
    const {start,end}=threadTitle(label);
    if (!target || !start || target===link || target.contains(link) || label.length>120) continue;
    const entry=entries.get(target) || {start,end,links:[],ambiguous:false};
    if (entry.start!==start || entry.end!==end) entry.ambiguous=true;
    entry.links.push(link);
    entries.set(target,entry);
  }
  for (const [target,entry] of entries) {
    if (entry.ambiguous) continue;
    // An explicit printed heading is authoritative, including when the index is stale.
    let current=target;
    while (current && !current.textContent.trim()) current=current.nextSibling;
    const firstLine=current?.textContent.trim().split(/\r?\n/,1)[0] || "";
    const hasHeading=/^(?:第|chapter|capítulo|[（(【]\s*[0-9一二三四五六七八九十])/i.test(firstLine) && firstLine.length<=120 && threadTitle(firstLine).start;
    if (!hasHeading) {
      const marker=body.ownerDocument.createTextNode("\n第"+entry.start+(entry.end!==entry.start?"至"+entry.end:"")+"章\n");
      target.parentNode.insertBefore(marker,target);
    } else target.parentNode.insertBefore(body.ownerDocument.createTextNode("\n"),target);
    for (const link of entry.links) link.remove();
  }
}

export function readingContent(document, site, selectors = {}, source = null) {
  const free = site === "freewebnovel";
  let element = selectors.content ? document.querySelector(selectors.content) : free
    ? document.querySelector("#article") || document.querySelector(".txt,.chapter-content,#chapter-content,.chapter-body")
    : forumBody(document);
  const chapterHeading = free ? document.querySelector("span.chapter") || Array.from(document.querySelectorAll("h4,h3,h2")).find(h => /^\s*chapter\s+\d+/i.test(h.textContent)) : document.querySelector(".t_subject,h1.main-title");
  if (!element && free && !selectors.content && chapterHeading) {
    // Some reader layouts place the heading immediately before the story paragraphs.
    const group = document.createElement("div");
    for (let node = chapterHeading.nextElementSibling; node?.matches("p,br"); node = node.nextElementSibling) group.appendChild(node.cloneNode(true));
    if (group.querySelector("p")) element = group;
  }
  const heading = selectors.title ? document.querySelector(selectors.title) : chapterHeading;
  const bookTitle = free ? document.querySelector("h1 a")?.textContent?.trim() : "";
  const pageTitle = document.querySelector("title")?.textContent?.trim() || "";
  const title = heading?.textContent?.trim() || pageTitle.replace(/\s*[-|–]\s*(?:cool18\.com|free\s*web\s*novel).*$/i,"").trim();
  const body = element?.cloneNode(true);
  let directory = !free && directoryInPost(body,source,title || "");
  if (directory) {
    const probe=body.cloneNode(true);
    for (const block of probe.querySelectorAll("p,br,pre,div,h1,h2,h3,h4,h5,h6")) {
      block.parentNode.insertBefore(document.createTextNode("\n"),block);
      block.parentNode.insertBefore(document.createTextNode("\n"),block.nextSibling);
    }
    if (forumPlan(directory,chapterParts(probe.textContent,true))) {
      for (const a of directory.listed) a.remove();
      delete directory.listed;
    } else directory=null;
  }
  if (body) {
    for (const node of body.querySelectorAll('script,style,form,nav,aside,footer,iframe,noscript,[hidden],[aria-hidden="true"],.ads,.advertisement,.comments,#comments,[id^="bg-ssp-"],[id^="pf-"]')) node.remove();
    if (selectors.remove) for (const node of body.querySelectorAll(selectors.remove)) node.remove();
    if (!free) {
      for (const node of body.querySelectorAll("#comments,.comment-list,.replies,#replies,blockquote[type=cite]")) node.remove();
      const address=source || document.querySelector("link[rel=canonical]")?.getAttribute("href") || document.querySelector('meta[property="og:url"]')?.getAttribute("content");
      applyForumIndex(body,address);
      for (const node of body.querySelectorAll("pre,h1,h2,h3,h4,h5,h6")) {
        node.parentNode.insertBefore(document.createTextNode("\n"),node);
        node.appendChild(document.createTextNode("\n"));
      }
    }
    if (free && heading) {
      for (const node of body.querySelectorAll("h1,h2,h3,h4,span.chapter")) if (node.textContent.trim() === title) node.remove();
    }
  }
  return {body,title,bookTitle,directory};
}

export function readingNavigation(document, body, source, site, selectors, resolveLink) {
  function target(anchor, direction) {
    const url = resolveLink(anchor.getAttribute("href"),source);
    if (!url || readingSite(url) !== site) return null;
    const current = new URL(source), next = new URL(url);
    if (site === "cool18") return next.pathname === current.pathname && next.searchParams.get("tid") !== current.searchParams.get("tid") ? url : null;
    const [,book,number] = chapterPath.exec(current.pathname);
    const [,otherBook,otherNumber] = chapterPath.exec(next.pathname);
    return book === otherBook && (direction === "next" ? +otherNumber > +number : +otherNumber < +number) ? url : null;
  }
  function find(direction) {
    const next = direction === "next";
    const manual = selectors[direction];
    const scope = manual || site === "freewebnovel" ? document : body;
    for (const a of scope?.querySelectorAll(manual || "a[href],link[href]") || []) {
      const labels = [a.textContent,a.getAttribute("aria-label"),a.getAttribute("title")].map(v => (v || "").trim().replace(/^[‹«←<\s]+|[›»→>\s]+$/g,""));
      const pattern = next ? /^(?:next(?: chapter)?|下一[章回節节話话])$/i : /^(?:prev(?:ious)?(?: chapter)?|上一[章回節节話话])$/i;
      if (!manual && !labels.some(v => pattern.test(v)) && !(site === "freewebnovel" && a.getAttribute("rel")?.split(/\s+/).includes(next ? "next" : "prev"))) continue;
      const url = target(a,direction);
      if (url) return url;
    }
    return null;
  }
  return {next:find("next"),previous:find("previous")};
}
