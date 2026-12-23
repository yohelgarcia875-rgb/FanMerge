import sys,json,os,re,time,sqlite3,hashlib
from pathlib import Path
ROOT=Path(os.environ.get('LOCALAPPDATA',str(Path.home())))/'FanMerge'/'turbo'
MODELS={'en':'Helsinki-NLP/opus-mt-en-es','multi':'facebook/nllb-200-distilled-600M'}
LANG={'en':'eng_Latn','zh':'zho_Hans','zt':'zho_Hant','ja':'jpn_Jpan'}
def segments(p,encode,limit=350):
 out=[]; buf=''
 for s in re.split(r'(?<=[.!?。！？])\s*|\n+',p):
  if not s: continue
  candidate=(buf+' '+s).strip()
  if len(encode(candidate))<=limit: buf=candidate;continue
  if buf: out.append(buf);buf=''
  if len(encode(s))<=limit: buf=s;continue
  # Prefer whitespace or punctuation; hard split only if unavoidable.
  while len(encode(s))>limit:
   lo,hi=1,len(s)
   while lo<hi:
    m=(lo+hi+1)//2
    if len(encode(s[:m]))<=limit:lo=m
    else:hi=m-1
   n=max(s.rfind(' ',0,lo),s.rfind('，',0,lo)+1,s.rfind('、',0,lo)+1)
   n=n if n>lo//2 else lo
   out.append(s[:n].strip());s=s[n:].strip()
  buf=s
 if buf:out.append(buf)
 return out
def test_model(path, key):
    tokenizer = AutoTokenizer.from_pretrained(str(path), local_files_only=True)
    engine = ctranslate2.Translator(str(path), device="cpu", compute_type="int8", intra_threads=2)
    try:
        options = {}
        phrase = "The book is on the table."
        if key == "multi":
            phrase = "今天天气很好。"
            tokenizer.src_lang = LANG["zh"]
            options["target_prefix"] = [["spa_Latn"]]
        encoded = tokenizer.convert_ids_to_tokens(tokenizer.encode(phrase))
        tokens = engine.translate_batch([encoded], beam_size=2, max_decoding_length=64, **options)[0].hypotheses[0]
        output = tokenizer.decode(tokenizer.convert_tokens_to_ids(tokens), skip_special_tokens=True).strip()
        if not output:
            raise ValueError("La prueba produjo una traducción vacía.")
        return output
    finally:
        engine.unload_model()

def install_model(key, name):
    import tempfile, uuid, gc, shutil
    from ctranslate2.converters import TransformersConverter
    destination = ROOT / key
    print(f"Comprobando {name}...", flush=True)
    if (destination / "model.bin").is_file():
        try:
            print("Modelo existente verificado.", test_model(destination, key))
            return
        except Exception as error:
            print("Se reparará el modelo.", error)
    print("Preparando el modelo INT8. Se aprovechará la caché local.", flush=True)
    with tempfile.TemporaryDirectory(prefix=f".{key}-", dir=ROOT) as folder:
        candidate = Path(folder) / "modelo"
        TransformersConverter(name).convert(str(candidate), quantization="int8")
        AutoTokenizer.from_pretrained(name).save_pretrained(str(candidate))
        gc.collect()
        result = test_model(candidate, key)
        # Moving on the same volume keeps incomplete models out of the list.
        backup = ROOT / f".{key}-anterior-{uuid.uuid4().hex}"
        previous = destination.exists()
        if previous:
            destination.rename(backup)
        try:
            candidate.rename(destination)
        except BaseException:
            if previous and not destination.exists():
                backup.rename(destination)
            raise
        if previous:
            if backup.is_dir():
                shutil.rmtree(backup, ignore_errors=True)
            else:
                backup.unlink(missing_ok=True)
        print("Modelo instalado y verificado.", result, flush=True)

def setup():
    import traceback
    ROOT.mkdir(parents=True, exist_ok=True)
    failed = []
    for key, name in MODELS.items():
        try:
            install_model(key, name)
        except Exception as error:
            failed.append(name)
            print(f"No se pudo preparar {name}. {error}", file=sys.stderr)
            traceback.print_exc()
    if failed:
        print("Quedó pendiente " + ", ".join(failed) + ".", file=sys.stderr)
        return 1
    return 0

SEPARATOR = "\n[[FM_SEP]]\n"


class SegmentCountError(ValueError):
    pass


def unpack_request(request):
    if "joined" in request:
        parts = request["joined"].split(SEPARATOR)
        if len(parts) != request.get("count") or len(parts) > 25:
            raise SegmentCountError("Cantidad de párrafos inesperada")
        request["paragraphs"] = parts
    parts = request["paragraphs"]
    if not isinstance(parts, list) or not all(isinstance(p, str) for p in parts):
        raise ValueError("Párrafos inválidos")
    return request


if __name__=='__main__':
 sys.stdin.reconfigure(encoding="utf-8")
 sys.stdout.reconfigure(encoding="utf-8")
 # Keep stdout as a dedicated JSON transport. Native libraries may write
 # diagnostics directly to file descriptor 1 even before the first request.
 if sys.argv[1]=='run':
  protocol=os.fdopen(os.dup(sys.stdout.fileno()),"w",encoding="utf-8",newline="\n")
  os.dup2(sys.stderr.fileno(),sys.stdout.fileno())
 else:
  protocol=sys.stdout
 import ctranslate2
 from transformers import AutoTokenizer
 if sys.argv[1]=='setup':
  sys.exit(setup())
 engines={}; db=sqlite3.connect(ROOT/'memory-v2.sqlite');db.execute('CREATE TABLE IF NOT EXISTS memory(book TEXT, lang TEXT, hash TEXT, translation TEXT, PRIMARY KEY(book,lang,hash))')
 def get_engine(lang):
  key='en' if lang=='en' else 'multi'
  if key not in engines:
   path=ROOT/key; tok=AutoTokenizer.from_pretrained(str(path),local_files_only=True)
   cores=os.cpu_count() or 2; workers=min(4,max(1,cores//4))
   try:
    engine=ctranslate2.Translator(str(path),device='cuda',compute_type='int8_float16',inter_threads=2) if ctranslate2.get_cuda_device_count() else None
   except Exception:engine=None
   if engine is None:engine=ctranslate2.Translator(str(path),device='cpu',compute_type='int8',inter_threads=workers,intra_threads=max(1,cores//workers))
   engines[key]=(tok,engine)
  tok,engine=engines[key]
  if key=='multi':tok.src_lang=LANG[lang]
  return tok,engine,key
 for line in sys.stdin:
  try:
   req=unpack_request(json.loads(line));lang=req.get('lang','en');book=str(req.get('book','default'));tok,engine,key=get_engine(lang);start=time.perf_counter();out=[];pending=[];groups=[]
   for p in req['paragraphs']:
    h=hashlib.sha256(p.encode()).hexdigest();cached=db.execute('SELECT translation FROM memory WHERE book=? AND lang=? AND hash=?',(book,lang,h)).fetchone()
    if cached:out.append(cached[0]);continue
    out.append(None); parts=segments(p,lambda s:tok.encode(s,add_special_tokens=False));groups.append((len(out)-1,h,len(parts)));pending.extend(tok.convert_ids_to_tokens(tok.encode(s)) for s in parts)
   opts=dict(beam_size=3,max_batch_size=2048,batch_type='tokens',max_input_length=512,max_decoding_length=512 if key=='en' else 768)
   if key=='multi':opts['target_prefix']=[['spa_Latn'] for _ in pending]
   results=engine.translate_batch(pending,**opts) if pending else []
   if len(results)!=len(pending):raise SegmentCountError("El traductor cambió el número de segmentos")
   it=iter(results)
   for idx,h,n in groups:
    value=' '.join(tok.decode(tok.convert_tokens_to_ids(next(it).hypotheses[0]),skip_special_tokens=True) for _ in range(n)).strip()
    if not value and req['paragraphs'][idx].strip():raise ValueError('Traduccion vacia')
    out[idx]=value;db.execute('INSERT OR REPLACE INTO memory VALUES(?,?,?,?)',(book,lang,h,value))
   db.commit();print(json.dumps({'paragraphs':out,'seconds':time.perf_counter()-start},ensure_ascii=True),file=protocol,flush=True)
  except SegmentCountError as e:
   db.rollback()
   print(json.dumps({"error":str(e),"code":"segment_count"}),file=protocol,flush=True)
  except Exception as e:db.rollback();print(json.dumps({'error':str(e)}),file=protocol,flush=True)
