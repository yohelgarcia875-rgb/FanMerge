import { Readable } from "node:stream";
import { createDeflateRaw, crc32 } from "node:zlib";

const xml = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>';
const rels = "http://schemas.openxmlformats.org/package/2006/relationships";
const office = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
export const wordMime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";

function escape(value) {
  return value.replace(/[^\u0009\u000a\u000d\u0020-\ud7ff\ue000-\ufffd\u{10000}-\u{10ffff}]/gu,"").replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;");
}

async function* documentXml(entries, source, paragraphs) {
  yield xml+'<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body><w:p><w:pPr><w:keepNext/></w:pPr><w:r><w:rPr><w:b/><w:sz w:val="36"/></w:rPr><w:t>Índice</w:t></w:r></w:p>';
  for (const entry of entries) {
    yield '<w:p><w:hyperlink w:anchor="cap_'+entry.n+'"><w:r><w:t>Capítulo '+entry.n+'</w:t></w:r></w:hyperlink></w:p>';
  }
  const numbers = new Map(entries.map(e=>[e.id,e.n]));
  for await (const chapter of source()) {
    const n = numbers.get(chapter.id);
    if (!n) continue;
    yield '<w:p><w:pPr><w:keepNext/><w:pageBreakBefore/><w:outlineLvl w:val="0"/></w:pPr><w:bookmarkStart w:id="'+n+'" w:name="cap_'+n+'"/><w:r><w:rPr><w:b/><w:sz w:val="32"/></w:rPr><w:t>Capítulo '+n+'</w:t></w:r><w:bookmarkEnd w:id="'+n+'"/></w:p>';
    for (const paragraph of paragraphs(chapter)) yield '<w:p><w:r><w:t xml:space="preserve">'+escape(paragraph)+'</w:t></w:r></w:p>';
  }
  yield '<w:sectPr><w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1134" w:right="1134" w:bottom="1134" w:left="1134" w:header="0" w:footer="0" w:gutter="0"/></w:sectPr></w:body></w:document>';
}

// ZIP data descriptors let Word documents stream without buffering the whole novel.
async function* archive(parts) {
  const directory = [];
  let position = 0;
  for (const [path, content] of parts) {
    const name = Buffer.from(path);
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50); header.writeUInt16LE(20,4);
    header.writeUInt16LE(8,6); header.writeUInt16LE(8,8); header.writeUInt16LE(33,12);
    header.writeUInt16LE(name.length,26);
    const offset = position;
    yield header; yield name;
    position += header.length+name.length;
    let crc=0, size=0, compressed=0;
    async function* bytes() {
      let batch='';
      for await (const text of content) {
        batch+=text;
        if (batch.length<65536) continue;
        const data=Buffer.from(batch); batch=''; crc=crc32(data,crc); size+=data.length; yield data;
      }
      if (batch) {const data=Buffer.from(batch); crc=crc32(data,crc); size+=data.length; yield data;}
    }
    const input=Readable.from(bytes());
    const zipped=input.pipe(createDeflateRaw({chunkSize:65536,level:4}));
    input.on("error",e=>zipped.destroy(e));
    try { for await(const data of zipped){compressed+=data.length; yield data;} }
    finally {input.destroy(); zipped.destroy();}
    if(Math.max(size,compressed,position+compressed+16)>0xffffffff)
      throw new RangeError("El documento excede el límite ZIP32 de Word.");
    const descriptor=Buffer.alloc(16);
    descriptor.writeUInt32LE(0x08074b50); descriptor.writeUInt32LE(crc,4); descriptor.writeUInt32LE(compressed,8); descriptor.writeUInt32LE(size,12);
    yield descriptor; position+=compressed+descriptor.length;
    const central=Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50); central.writeUInt16LE(20,4);header.copy(central,6,4,14);
    descriptor.copy(central,16,4);central.writeUInt16LE(name.length,28);central.writeUInt32LE(offset,42);
    directory.push(central,name);
  }
  const records=Buffer.concat(directory); yield records;
  const end=Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50);end.writeUInt16LE(parts.length,8);end.writeUInt16LE(parts.length,10);
  end.writeUInt32LE(records.length,12);end.writeUInt32LE(position,16);yield end;
}
export function wordDocument(entries, source, paragraphs) {
  return archive([
    ["[Content_Types].xml",[xml+'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Override PartName="/word/document.xml" ContentType="'+wordMime+'.main+xml"/></Types>']],
    ["_rels/.rels",[xml+'<Relationships xmlns="'+rels+'"><Relationship Id="doc" Type="'+office+'/officeDocument" Target="word/document.xml"/></Relationships>']],
    ["word/document.xml",documentXml(entries,source,paragraphs)]
  ]);
}
