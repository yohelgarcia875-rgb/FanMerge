const digitChars = "零〇一二两兩三四五六七八九";
const digits = {零:0,〇:0,一:1,二:2,两:2,兩:2,三:3,四:4,五:5,六:6,七:7,八:8,九:9};
const units = {十:10,百:100,千:1000};
const num = "[0-9" + digitChars + "十百千]+";
const chapterUnit = "[章回話话節节集]";
const separator = "(?:[-–—~～至到]|al?|to)";
const marked = new RegExp("(?:第\\s*("+num+")\\s*(?:"+chapterUnit+"?\\s*"+separator+"\\s*第?\\s*("+num+")\\s*)?"+chapterUnit+"|(?:chapters?|capítulos?)\\s+(\\d+)(?:\\s*"+separator+"\\s*(\\d+))?\\b)","i");
const bracketNumber = new RegExp("[（(【\\[]\\s*("+num+")(?:\\s*"+separator+"\\s*("+num+"))?\\s*[)）】\\]]");
const trailingNumber = new RegExp("(?:^|[\\s:：_-])("+num+")(?:\\s*"+separator+"\\s*("+num+"))?\\s*$");
const trimDecor = text => text.replace(/^[\s《》【】「」\[\]()（）:：·_—–-]+|[\s《》【】「」\[\]()（）:：·_—–-]+$/g,"").trim();
function numberValue(value) {
  if (!value) return null;
  if (/^\d+$/.test(value)) return Number(value);
  if (/[0-9]/.test(value)) return null;
  if (![...value].some(ch=>units[ch])) return Number([...value].map(ch=>digits[ch]).join(""));
  let sum = 0, digit = null, last = 10000;
  for (const ch of value) {
    if (units[ch]) {
      if (units[ch] >= last) return null;
      last = units[ch]; sum += (digit ?? 1)*last; digit = null;
    } else digit = digits[ch];
  }
  return sum + (digit ?? 0);
}
const spanishNumbers=new Map();
const small="cero uno dos tres cuatro cinco seis siete ocho nueve diez once doce trece catorce quince dieciseis diecisiete dieciocho diecinueve veinte veintiuno veintidos veintitres veinticuatro veinticinco veintiseis veintisiete veintiocho veintinueve".split(" ");
small.forEach((word,n)=>spanishNumbers.set(word,n));
for (const [i,word] of "treinta cuarenta cincuenta sesenta setenta ochenta noventa".split(" ").entries()) {
  spanishNumbers.set(word,30+i*10);
  for (let n=1;n<=9;n++) spanishNumbers.set(word+" y "+small[n],30+i*10+n);
}
spanishNumbers.set("cien",100);
const spanishHeading=new RegExp("^cap[ií]tulo\\s+("+[...spanishNumbers.keys()].sort((a,b)=>b.length-a.length).join("|")+")(?=$|[\\s:.,—–-])","i");
function numericHeading(value) {
  if (!/^cap[ií]tulo\s+/i.test(value)) return value;
  const plain=value.normalize("NFD").replace(/\p{M}/gu,"");
  const match=spanishHeading.exec(plain);
  return match ? "Capítulo "+spanishNumbers.get(match[1].toLowerCase())+value.slice(match[0].length) : value;
}
export function threadTitle(raw) {
  let text = String(raw || "").normalize("NFKC").replace(/\s*[-|–]\s*cool18\.com.*$/i,"").trim();
  text=text.replace(/^(?:[【\[](?:原创|原創|转载|轉載|连载|連載|更新|完结|完結)[】\]]\s*)+/,"");
  text=numericHeading(text);
  const named = text.match(/《([^》]+)》/) || text.match(/[【「]([^】」]+)[】」]/);
  const namedWork = named && !marked.test(named[1]) && !new RegExp("^"+num+"$").test(named[1]) ? named[1] : "";
  const suffix = namedWork ? text.slice(named.index+named[0].length).trim() : text;
  const list = suffix.match(new RegExp("(?:第|[\\s(【\\[]|^)("+num+")\\s*(?:章\\s*)?[,、]\\s*(?:第)?"+num+"(?:\\s*[-–—~至到]\\s*(?:第)?"+num+")?(?:章|[)】\\]]|$)"));
  if (list) {
    const values=list[0].match(new RegExp(num,"g")).map(numberValue);
    const start=Math.min(...values),end=Math.max(...values);
    if (start>=1 && end<=99999) {
      const name=trimDecor(namedWork || text.slice(0,list.index));
      return {name,key:name.toLowerCase().replace(/\s+/g,""),start,end};
    }
  }
  const mark = marked.exec(suffix) || bracketNumber.exec(suffix) || trailingNumber.exec(suffix);
  const start = numberValue(mark?.[1] || mark?.[3]), end = numberValue(mark?.[2] || mark?.[4]) ?? start;
  const name = trimDecor(namedWork || (mark ? text.slice(0,mark.index) : text).replace(/(?:章[节節])?目[录錄]$/,""));
  const key = name.normalize("NFKC").toLowerCase().replace(/\s+/g,"");
  const valid = Number.isInteger(start) && start >= 1 && end >= start && end <= 99999;
  return {name,key,start:valid?start:null,end:valid?end:null};
}

// Only standalone chapter headings create boundaries. Inline references remain in the prose.
export function chapterParts(text, includeSingle=false) {
  const lines = text.replace(/\r\n?/g,"\n").split("\n");
  const headings = [];
  for (const [i,line] of lines.entries()) {
    const value = numericHeading(line.trim().normalize("NFKC"));
    if (!value || value.length>120) continue;
    const label = value.replace(/^[【《\[](?=第)/,"").replace(/(?<=[章回話话節节集])[】》\]]/," ");
    const match = marked.exec(label) || bracketNumber.exec(label);
    if (!match || match.index !== 0) continue;
    const suffix=label.slice(match[0].length);
    if (suffix && !/^[\s:：.、·—–-]/.test(suffix) && !/^[\p{Script=Han}]{1,16}$/u.test(suffix)) continue;
    const title = threadTitle(label);
    if (title.start) headings.push({i,n:title.start,end:title.end,title:line.trim()});
  }
  const minimum=includeSingle ? 1 : 2;
  if (headings.length < minimum) return [];
  // Headings in a printed contents list have no prose between them.
  const proseHeadings = headings.filter((h,i)=>lines.slice(h.i+1,headings[i+1]?.i).some(line=>line.trim()));
  const starts=[];
  for (let i=0;i<proseHeadings.length;i++) {
    const heading=proseHeadings[i];
    if (heading.end>heading.n) {
      let j=i+1,expected=heading.n;
      while (j<proseHeadings.length && expected<=heading.end && proseHeadings[j].n===expected && proseHeadings[j].end===expected) {j++;expected++;}
      if (expected>heading.end) {
        // Keep the parent heading and its introduction with its first child.
        starts.push({...proseHeadings[i+1],i:heading.i},...proseHeadings.slice(i+2,j));
        i=j-1;
        continue;
      }
    }
    starts.push(heading);
  }
  if (starts.length < minimum || new Set(starts.map(h=>h.n)).size !== starts.length) return [];
  return starts.map((h,i)=>({n:h.n,end:h.end,title:h.title,text:lines.slice(i===0?0:h.i,starts[i+1]?.i).join("\n").trim()}));
}
export function sectionNumber(url) {
  const match = new URL(url).hash.match(/^#fm-chapter-([1-9]\d{0,4})$/);
  return match ? Number(match[1]) : null;
}
export function sectionUrl(url,n) {
  const target = new URL(url);
  target.hash = n ? "fm-chapter-"+n : "";
  return target.href;
}
