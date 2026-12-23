import {RemoteQueue,LatencyControl} from "./flow-control.mjs";
import {panelCommand,supportsLeases,stopWatch,tabBook,attachIndex,detachIndex,closeTabs,requestPage,tabDocument} from "./webnovel-tab.mjs";
import {discoverSeries} from "./cool18-discovery.mjs";
import {threadTitle,chapterParts,sectionUrl,sectionNumber} from "./ui/assets/cool18-series.mjs";
import {forumPlan,readingSite, pastedThreadUrl, decodeReadingPage, readingContent, readingNavigation} from "./ui/assets/reading-sites.mjs";
import {ChapterUpdates,rememberIndex} from "./chapter-updates.mjs";
import {wordDocument,wordMime} from "./reading-docx.mjs";
import {closeTurbo} from "./turbo.mjs";
import {models as readingModels,translate as translateReading} from "./local-reading.mjs";
import { Worker, isMainThread, parentPort, workerData } from "node:worker_threads";
// desktop/server-entry.ts
import { mkdir, readFile as readFile2, writeFile, open, unlink, appendFile, stat as stat2, rename, access, realpath, link } from "node:fs/promises";
import { join as join2, dirname as dirname2, resolve as resolve2 } from "node:path";
import { homedir } from "node:os";
import { fileURLToPath } from "node:url";
import { randomBytes as randomBytes2, createHash } from "node:crypto";
import { createServer as createGuardServer } from "node:net";
import { spawn } from "node:child_process";

// desktop/server.ts
import { createServer } from "node:http";
import { randomBytes, timingSafeEqual } from "node:crypto";
import { readFile, stat } from "node:fs/promises";
import { resolve, sep, extname, join } from "node:path";
import { Readable as Readable2 } from "node:stream";
import { pipeline } from "node:stream/promises";

// desktop/storage.ts
import { DatabaseSync } from "node:sqlite";
import { mkdirSync, readFileSync } from "node:fs";
import { dirname } from "node:path";
var LocalStatement = class _LocalStatement {
  constructor(owner, sql, params = []) {
    this.owner = owner;
    this.sql = sql;
    this.params = params;
  }
  bind(...values) {
    const params = values.map((value2) => {
      if (value2 === null || typeof value2 === "string" || typeof value2 === "number" || typeof value2 === "bigint" || value2 instanceof Uint8Array) return value2;
      if (typeof value2 === "boolean") return value2 ? 1 : 0;
      throw new TypeError("Unsupported SQLite parameter");
    });
    return new _LocalStatement(this.owner, this.sql, params);
  }
  execute() {
    const started = performance.now();
    const statement = this.owner.statement(this.sql);
    const returnsRows = statement.columns().length > 0;
    let results = [], changes = 0, lastRowId = 0;
    if (returnsRows) {
      results = statement.all(...this.params);
      if (!/^\s*(?:SELECT|PRAGMA)\b/i.test(this.sql)) {
        const info = this.owner.statement("SELECT changes() AS changes,last_insert_rowid() AS lastRowId").get();
        changes = Number(info.changes);
        lastRowId = Number(info.lastRowId);
      }
    } else {
      const info = statement.run(...this.params);
      changes = Number(info.changes);
      lastRowId = Number(info.lastInsertRowid);
    }
    return { success: true, results, meta: { changes, last_row_id: lastRowId, duration: performance.now() - started, served_by: "fanmerge-local-sqlite", rows_read: results.length, rows_written: changes, size_after: 0, changed_db: changes > 0 } };
  }
  async first(column) {
    const row = /^\s*(?:SELECT|PRAGMA)\b/i.test(this.sql) ? this.owner.statement(this.sql).get(...this.params) : this.execute().results[0];
    return row ? column ? row[column] : row : null;
  }
  async all() {
    const result = this.execute();
    return { ...result, results: result.results };
  }
  async run() {
    return this.execute();
  }
  async raw() {
    return this.execute().results.map((row) => Object.values(row));
  }
};
var DesktopStore = class {
  constructor(filename, schemaPath) {
    this.filename = filename;
    this.statements = /* @__PURE__ */ new Map();
    this.prepares = 0;
    this.hits = 0;
    mkdirSync(dirname(filename), { recursive: true });
    this.sqlite = new DatabaseSync(filename, { enableForeignKeyConstraints: true });
    this.sqlite.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-32000; PRAGMA busy_timeout=5000;");
    const existing = this.sqlite.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='fm_books'").get();
    if (!existing) {
      this.sqlite.exec("BEGIN IMMEDIATE");
      try {
        this.sqlite.exec(readFileSync(schemaPath, "utf8"));
        this.sqlite.exec("COMMIT");
      } catch (error) {
        this.sqlite.exec("ROLLBACK");
        this.sqlite.close();
        throw error;
      }
    }
    this.sqlite.exec(`
      CREATE INDEX IF NOT EXISTS fm_chapters_order ON fm_chapters(book_id,position,id);
      CREATE INDEX IF NOT EXISTS fm_chapter_hash ON fm_chapters(book_id,hash);
      CREATE INDEX IF NOT EXISTS fm_chapter_due ON fm_chapters(book_id, CASE status WHEN 'pending' THEN 0 ELSE 1 END,position,id) WHERE status='pending' OR (status='error' AND attempts<3);
      CREATE TABLE IF NOT EXISTS fm_translations(chapter_id TEXT NOT NULL REFERENCES fm_chapters(id) ON DELETE CASCADE, model TEXT NOT NULL,source_version TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(chapter_id,model));
      CREATE TABLE IF NOT EXISTS fm_desktop_settings (id INTEGER PRIMARY KEY CHECK(id=1),json TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS fm_desktop_import_queue (
        id TEXT PRIMARY KEY,url TEXT NOT NULL,status TEXT NOT NULL,created_at TEXT NOT NULL,
        message TEXT,book_id TEXT
      );
      CREATE INDEX IF NOT EXISTS fm_desktop_import_status ON fm_desktop_import_queue(status,created_at);
      CREATE INDEX IF NOT EXISTS fm_desktop_books_due ON fm_books(user_id,next_run_at,id)
        WHERE status='collecting' AND connector_id<>'local-import';
      CREATE TABLE IF NOT EXISTS fm_index_cursors (
        book_id TEXT NOT NULL REFERENCES fm_books(id) ON DELETE CASCADE,
        part INTEGER NOT NULL,json TEXT NOT NULL,PRIMARY KEY(book_id,part)
      );
      UPDATE fm_books SET lease_token=NULL,lease_until=0;
      UPDATE fm_chapters SET status='pending' WHERE status='fetching';
      UPDATE fm_desktop_import_queue SET status='pending' WHERE status='analyzing';
    `);
    this.db = this;
  }
  /** Bounded, per-connection cache. Bindings are supplied on every execution. */
  statement(sql) {
    const cached = this.statements.get(sql);
    if (cached) {
      this.hits++;
      return cached;
    }
    const statement = this.sqlite.prepare(sql);
    this.prepares++;
    if (this.statements.size >= 128) this.statements.delete(this.statements.keys().next().value);
    this.statements.set(sql, statement);
    return statement;
  }
  transaction(work) {
    this.sqlite.exec("BEGIN IMMEDIATE");
    try {
      const result = work();
      this.sqlite.exec("COMMIT");
      return result;
    } catch (error) {
      this.sqlite.exec("ROLLBACK");
      throw error;
    }
  }
  metrics() {
    return { cachedStatements: this.statements.size, statementPrepares: this.prepares, statementCacheHits: this.hits };
  }
  prepare(sql) {
    return new LocalStatement(this, sql);
  }
  async batch(statements) {
    if (statements.some((statement) => statement.owner !== this)) throw new Error("Statements belong to another database");
    this.sqlite.exec("BEGIN IMMEDIATE");
    try {
      const result = statements.map((statement) => statement.execute());
      this.sqlite.exec("COMMIT");
      return result;
    } catch (error) {
      this.sqlite.exec("ROLLBACK");
      throw error;
    }
  }
  async exec(sql) {
    this.statements.clear();
    this.sqlite.exec(sql);
    return { count: 1, duration: 0 };
  }
  close() {
    this.statements.clear();
    this.sqlite.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    this.sqlite.close();
  }
};

// lib/fanmerge/errors.ts
var AppError = class extends Error {
  constructor(message, status = 400, code = "invalid_request", retryAfter = 0) {
    super(message);
    this.status = status;
    this.code = code;
    this.retryAfter = retryAfter;
    this.name = "AppError";
  }
};
var nowISO = () => (/* @__PURE__ */ new Date()).toISOString();
var newId = () => crypto.randomUUID();
function cleanString(value2, fallback = "", max = 1e3) {
  return typeof value2 === "string" ? value2.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, "").trim().slice(0, max) : fallback;
}
async function contentHash(text) {
  const data = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text.normalize("NFC").replace(/\s+/g, " ").trim()));
  return [...new Uint8Array(data)].map((x) => x.toString(16).padStart(2, "0")).join("");
}

// lib/fanmerge/network.ts
var robotsCache = /* @__PURE__ */ new Map();
var robotsPending = /* @__PURE__ */ new Map();
var BLOCKED_HOSTS = ["syosetu.com", "novel18.syosetu.com"];
function normalizePublicUrl(value2, base) {
  if (typeof value2 !== "string" || value2.length > 4096) throw new AppError("Introduce una direcci\xF3n HTTPS v\xE1lida.");
  let u;
  try {
    u = new URL(pastedThreadUrl(value2), base);
  } catch {
    throw new AppError("La direcci\xF3n no tiene un formato v\xE1lido.");
  }
  if (u.protocol !== "https:" || u.username || u.password || u.port && u.port !== "443") throw new AppError("Solo se admiten direcciones p\xFAblicas HTTPS, sin contrase\xF1as ni puertos especiales.");
  const h = u.hostname.toLowerCase().replace(/\.$/, "");
  if (!h.includes(".") || h.includes(":") || /^[\d.]+$/.test(h) || h.startsWith("[") || h === "localhost" || h.endsWith(".localhost") || /\.(local|internal|lan|home|test|invalid|example|onion)$/.test(h) || h === "metadata.google.internal" || h === "metadata.azure.internal") throw new AppError("Esta direcci\xF3n no pertenece a una p\xE1gina p\xFAblica admitida.");
  u.hostname = h;
  u.hash = "";
  for (const k of [...u.searchParams.keys()]) if (/^utm_/i.test(k) || ["fbclid", "gclid"].includes(k)) u.searchParams.delete(k);
  return u.href;
}
function enforceSourcePolicy(url) {
  const h = new URL(url).hostname;
  if (BLOCKED_HOSTS.some((x) => h === x || h.endsWith("." + x))) throw new AppError("Nar\u014D restringe la recopilaci\xF3n autom\xE1tica del texto completo. Importa un archivo autorizado o usa el enlace original; FanMerge no descargar\xE1 esa fuente.", 422, "source_policy");
}
function patternMatch(pattern, path) {
  const escaped = pattern.split("*").map((s) => s.replace(/[.+?^${}()|[\]\\]/g, "\\$&")).join(".*");
  const anchored = escaped.endsWith("\\$") ? escaped.slice(0, -2) + "$" : escaped;
  try {
    return new RegExp("^" + anchored).test(path);
  } catch {
    return false;
  }
}
function robotsGroups(text, agent2) {
  const groups = [];
  let current = null, hasDirective = false;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.replace(/#.*$/, "").trim();
    const colon = line.indexOf(":");
    if (colon < 0) continue;
    const key2 = line.slice(0, colon).trim().toLowerCase(), value2 = line.slice(colon + 1).trim();
    if (key2 === "user-agent") {
      if (!current || hasDirective) {
        current = { agents: [], rules: [], delays: [] };
        groups.push(current);
        hasDirective = false;
      }
      current.agents.push(value2.toLowerCase());
    } else if (current && (key2 === "allow" || key2 === "disallow")) {
      hasDirective = true;
      if (value2) current.rules.push({ allow: key2 === "allow", path: value2 });
    } else if (current && key2 === "crawl-delay") {
      hasDirective = true;
      const seconds = Number(value2);
      if (value2 && Number.isFinite(seconds) && seconds >= 0) current.delays.push(Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(seconds * 1e3)));
    }
  }
  const exact = groups.filter((g) => g.agents.some((a) => a !== "" && a !== "*" && agent2.toLowerCase().includes(a)));
  return exact.length ? exact : groups.filter((g) => g.agents.includes("*"));
}
function robotsCrawlDelayMs(text, agent2 = "fanmerge") {
  return robotsGroups(text, agent2).reduce((delay2, group) => Math.max(delay2, ...group.delays), 0);
}
function robotsAllowed(text, url, agent2 = "fanmerge") {
  const matching = robotsGroups(text, agent2);
  const u = new URL(url), path = u.pathname + u.search;
  let decodedPath = path;
  try {
    decodedPath = decodeURI(path);
  } catch {
  }
  let best = -1, allowed = true;
  for (const g of matching) for (const rule of g.rules) {
    if (patternMatch(rule.path, path) || patternMatch(rule.path, decodedPath)) {
      const length = rule.path.replace(/\*/g, "").length;
      if (length > best || length === best && rule.allow) {
        best = length;
        allowed = rule.allow;
      }
    }
  }
  return allowed;
}
async function readBoundedBody(response, maxBytes = 2 * 1024 * 1024, signal) {
  const length = Number(response.headers.get("content-length"));
  if (length > maxBytes) {
    await response.body?.cancel();
    throw new AppError("La p\xE1gina supera el tama\xF1o seguro de esta operaci\xF3n. Importa el archivo en cap\xEDtulos.", 413, "page_too_large");
  }
  if (!response.body) return new Uint8Array();
  const reader = response.body.getReader(), parts = [];
  let total = 0;
  const abort = () => {
    void reader.cancel().catch(() => {
    });
  };
  signal?.addEventListener("abort", abort, { once: true });
  try {
    for (; ; ) {
      if (signal?.aborted) throw cancelled(signal);
      const { done, value: value2 } = await reader.read();
      if (signal?.aborted) throw cancelled(signal);
      if (done) break;
      total += value2.byteLength;
      if (total > maxBytes) {
        await reader.cancel();
        throw new AppError("La p\xE1gina supera el tama\xF1o seguro de esta operaci\xF3n. No se ha guardado una copia recortada.", 413, "page_too_large");
      }
      parts.push(value2);
    }
  } finally {
    signal?.removeEventListener("abort", abort);
    reader.releaseLock();
  }
  const result = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}
function decodePage(bytes, type) {
  const head = new TextDecoder("windows-1252").decode(bytes.subarray(0, 2048));
  const char = (type.match(/charset\s*=\s*["']?([\w-]+)/i) || head.match(/charset\s*=\s*["']?([\w-]+)/i))?.[1] || "utf-8";
  try {
    return new TextDecoder(char).decode(bytes);
  } catch {
    throw new AppError("No se reconoce la codificaci\xF3n de esta p\xE1gina. Importa una copia en UTF-8 o corrige el conector.", 422, "encoding");
  }
}
function cancelled(signal) {
  return signal?.reason instanceof AppError ? signal.reason : new AppError("La operaci\xF3n se ha detenido. El progreso anterior sigue guardado.", 499, "aborted");
}
function retryAfterSeconds(value2, fallback) {
  if (!value2) return fallback;
  const seconds = /^\d+(?:\.\d+)?$/.test(value2.trim()) ? Number(value2) : Math.max(0, (Date.parse(value2) - Date.now()) / 1e3);
  const maxSeconds = Math.floor((Number.MAX_SAFE_INTEGER - Date.now()) / 1e3);
  return Number.isFinite(seconds) ? Math.min(maxSeconds, Math.max(1, Math.ceil(seconds))) : fallback;
}
async function withinBudget(work, deadline, external, limit = 15e3) {
  if (external?.aborted) throw cancelled(external);
  const remaining = Math.min(limit, deadline - Date.now());
  if (remaining <= 0) throw new AppError("La fuente agot\xF3 el tiempo de esta operaci\xF3n. El progreso anterior sigue guardado.", 503, "network", 15);
  const controller = new AbortController();
  let timer;
  let abort = () => {
  };
  const interrupted = new Promise((_, reject) => {
    const fail = (error) => {
      controller.abort(error);
      reject(error);
    };
    abort = () => fail(cancelled(external));
    timer = setTimeout(() => fail(new AppError("La fuente no respondi\xF3 a tiempo. El progreso anterior sigue guardado.", 503, "network", 15)), remaining);
    external?.addEventListener("abort", abort, { once: true });
  });
  try {
    return await Promise.race([work(controller.signal), interrupted]);
  } finally {
    clearTimeout(timer);
    external?.removeEventListener("abort", abort);
  }
}
async function requestPublic(url, fetcher, maxBytes, options = {}) {
  let next = normalizePublicUrl(url);
  const deadline = options.deadline ?? Date.now() + 25e3;
  for (let hop = 0; hop < 5; hop++) {
    if (options.signal?.aborted) throw cancelled(options.signal);
    enforceSourcePolicy(next);
    if (options.expectedOrigin && new URL(next).origin !== options.expectedOrigin) throw new AppError("La fuente redirigi\xF3 a otro sitio. No se ha seguido con la recopilaci\xF3n.", 422, "cross_origin");
    const crawlDelay = options.authorize ? await options.authorize(next) : 0;
    if (options.beforeRequest) await options.beforeRequest(next, /^(www\.)?(fanfiction\.net|fictionpress\.com)$/.test(new URL(next).hostname) ? Math.max(crawlDelay,3050) : crawlDelay);
    if (options.signal?.aborted) throw cancelled(options.signal);
    const current = next;
    const result = await withinBudget(async (signal) => {
      let response;
      try {
        response = await fetcher(current, { redirect: "manual", ...(options.onVerification && bookRoute(current)?.chapterId ? {onVerification:options.onVerification}:{}), ...(options.readingWindow && catalogRoute(current) ? {readingWindow:options.readingWindow} : {}), headers: { "User-Agent": "FanMerge/0.1 (personal reading collection)", "Accept": "text/html,application/xhtml+xml,text/plain;q=0.8", "Accept-Language": "*" }, signal });
      } catch (e) {
        if (e instanceof AppError) throw e;
        if (signal.aborted) throw cancelled(signal);
        const address = new URL(current);
        if (hosts.has(address.hostname)) {
          const code = e.cause?.code || e.code;
          const target = address.pathname === "/robots.txt" ? "la política de acceso" : catalogRoute(current) ? "el catálogo" : "la página";
          const reason = {
            ENOTFOUND:"No se pudo localizar el servidor.",
            EAI_AGAIN:"El servicio DNS no respondió.",
            ECONNRESET:"La conexión se interrumpió.",
            ETIMEDOUT:"Se agotó el tiempo de conexión.",
            ECONNREFUSED:"El servidor rechazó la conexión.",
            UNABLE_TO_VERIFY_LEAF_SIGNATURE:"No se pudo verificar el certificado del servidor."
          }[code] || "Falló la conexión con el servidor.";
          throw new AppError("No se pudo consultar " + target + " de WebNovel. " + reason, 503, "network", 15);
        }
        throw new AppError("La fuente no respondi\xF3 a tiempo. El progreso anterior sigue guardado.", 503, "network", 15);
      }
      if (signal.aborted) {
        await response.body?.cancel();
        throw cancelled(signal);
      }
      if (response.status === 429) {
        const retry = Math.max(15, retryAfterSeconds(response.headers.get("retry-after"), 60));
        await options.onRateLimit?.(current, retry);
        await response.body?.cancel();
        throw new AppError("La fuente pide reducir las solicitudes. Esperaremos antes de continuar.", 429, "rate_limit", retry);
      }
      if ([301, 302, 303, 307, 308].includes(response.status)) {
        const location = response.headers.get("location");
        await response.body?.cancel();
        if (!location) throw new AppError("La fuente devolvi\xF3 una redirecci\xF3n sin destino.", 502, "redirect");
        return { response, bytes: new Uint8Array(), location };
      }
      try {
        // Only validated, locally constructed documents are registered in
        // this WeakMap. Remote bodies always pass through readBoundedBody.
        const local=tabParagraphs.get(response);
        if(local?.document!==undefined){
          if(signal.aborted)throw cancelled(signal);
          if(Buffer.byteLength(local.document,"utf8")>maxBytes)
            throw new AppError("El capítulo excede el límite de lectura.",413,"page_too_large");
          return {response,bytes:new Uint8Array(),location:null};
        }
        return { response, bytes: await readBoundedBody(response, maxBytes, signal), location: null };
      } catch (e) {
        if (e instanceof AppError) throw e;
        if (signal.aborted) throw cancelled(signal);
        throw new AppError("La lectura se interrumpi\xF3. No se ha guardado un cap\xEDtulo incompleto.", 503, "network", 15);
      }
    }, deadline, options.signal, options.onVerification ? 212e3 : options.readingWindow ? 202e3 : hosts.has(new URL(current).hostname) ? 22e3 : 15e3);
    if (result.location) {
      next = normalizePublicUrl(result.location, current);
      const work = bookRoute(current) || catalogRoute(current);
      if(work) {
        const dest = bookRoute(next) || catalogRoute(next);
        if (!dest || dest.url.origin!==work.url.origin || dest.bookId!==work.bookId ||
            (work.chapterId && work.chapterId!==dest.chapterId)) throw new AppError("WebNovel redirigió fuera de la obra o pidió acceso.",403,"access_challenge");
      }
      continue;
    }
    return { response: result.response, bytes: result.bytes, url: current };
  }
  throw new AppError("La fuente redirige demasiadas veces. Revisa el enlace original.", 422, "redirect");
}
function publisherReader(response) {
  return response.headers.get("X-FanMerge-Reader")==="FanMergeTab" ? "Complemento conectado" : "Directo";
}
function tabKey(address){
  const r=address && (bookRoute(address)||catalogRoute(address));
  return r ? r.url.origin+"|"+r.bookId : "";
}
function classifyResponse(status, headers, sample=""){
  if(status===401 || headers.has("www-authenticate")) return "login";
  if(status!==200 && status!==403) return "other";
  if(headers.get("cf-mitigated")==="challenge" ||
      /<title[^>]*>\s*(?:just a moment|attention required|security check|human verification|un momento|verificación de seguridad)|cf-chl-|_cf_chl_opt|verify (?:that )?you are human|verifica que eres (?:un )?humano/i.test(sample) ||
      (status===403 && /captcha/i.test(sample)) ||
      (sample.length<20000 && /class=["'][^"']*(?:g-recaptcha|h-captcha)/i.test(sample))) return "verify";
  if(status===403 && /iniciar sesi[oó]n|log in to continue|sign in to continue|login required/i.test(sample)) return "login";
  if(/<title[^>]*>\s*(?:access denied|forbidden|acceso denegado)/i.test(sample) ||
      (status===403 && /access denied|acceso denegado|you have been blocked|you are blocked|you are not allowed|you do not have permission|has sido bloqueado|not available in your (?:country|region)/i.test(sample))) return "denied";
  return status===403 ? "unknown" : "other";
}

// The desktop library keeps the original book address for sharing and browser
// use. Direct requests choose one public mobile URL up front, before checking
// that origin's robots rules. A denial never triggers a second transport.
function directWebnovelAddress(address){
  const route=bookRoute(address)||catalogRoute(address);
  if(!route)return address;
  const catalog=!!catalogRoute(address);
  route.url.hostname="m.webnovel.com";
  return catalog ? chapterUrl(route,"catalog") : route.chapterId ? chapterUrl(route,route.chapterId) : webnovelBookUrl(route);
}
function windowError(message, status=403) {
  return new AppError(message,status,"access_challenge");
}
function catalogBlock(kind, url, response) {
  const host=new URL(url).hostname, client=publisherReader(response);
  const where=host+" ("+client+")"+(response.status===403 ? " · HTTP 403" : "");
  if(kind==="denied") return windowError("WebNovel denegó el acceso al catálogo de "+where+". Se detuvo la consulta.");
  if(kind==="login") return windowError("El catálogo de "+where+" requiere iniciar sesión. FanMerge solo consulta páginas públicas.",response.status);
  if(kind==="verify")return windowError("WebNovel pide una verificación en el navegador. Se detuvo la consulta directa. Si puedes leer la obra en tu navegador habitual, conecta el lector opcional de FanMerge y analiza el enlace allí.");
  return windowError("WebNovel no autorizó el catálogo de "+where+". La consulta se detuvo.");
}
const tabParagraphs = new WeakMap();
async function fetchHtml(url, fetcher = fetch, options = {}) {
  const target = normalizePublicUrl(url);
  enforceSourcePolicy(target);
  // A WebNovel index can require robots.txt, a canonical redirect and the real catalog.
  // Account for the round trips together, while honoring any shorter caller deadline.
  const pageBudget = options.onVerification ? 235e3 : options.readingWindow ? 220e3 : catalogRoute(target) ? 46e3 : 25e3;
  const origin = new URL(target).origin, deadline = Math.min(Date.now() + pageBudget, options.deadline ?? Infinity);
  if (options.expectedOrigin && origin !== options.expectedOrigin) throw new AppError("El cap\xEDtulo lleva a otro sitio. Revisa el enlace antes de incorporarlo.", 422, "cross_origin");
  return withinBudget(async (signal) => {
    async function authorize(nextUrl) {
      if (options.skipRobots) return 0;
      const nextOrigin = new URL(nextUrl).origin;
      let cache = robotsCache.get(nextOrigin);
      if (!cache || cache.expires < Date.now()) {
        let pending = robotsPending.get(nextOrigin);
        if (!pending) {
          pending = (async () => {
            const result = await requestPublic(nextOrigin + "/robots.txt", fetcher, 256 * 1024, { expectedOrigin: nextOrigin, deadline, signal, onRateLimit: options.onRateLimit });
            if (result.response.status === 401 || result.response.status === 403) {
              throw new AppError(`HTTP ${result.response.status} en ${nextOrigin}/robots.txt. La comprobación de acceso falló antes de leer el capítulo (${publisherReader(result.response)}).`, result.response.status, "robots");
            }
            if (result.response.status >= 500) throw new AppError("No se pudo comprobar la pol\xEDtica de acceso de la fuente. Se conservar\xE1 el progreso para reintentar.", 503, "robots_unavailable", retryAfterSeconds(result.response.headers.get("retry-after"), 30));
            const resultCache = { expires: Date.now() + 10 * 60 * 1e3, text: result.response.status === 200 ? new TextDecoder().decode(result.bytes) : "" };
            robotsCache.set(nextOrigin, resultCache);
            if (robotsCache.size > 128) robotsCache.delete(robotsCache.keys().next().value);
            return resultCache;
          })();
          robotsPending.set(nextOrigin, pending);
          void pending.finally(() => {
            if (robotsPending.get(nextOrigin) === pending) robotsPending.delete(nextOrigin);
          }).catch(() => {
          });
        }
        cache = await pending;
      }
      if (!robotsAllowed(cache.text, nextUrl)) throw new AppError("La fuente indica que esta p\xE1gina no admite recopilaci\xF3n automatizada.", 403, "robots");
      return robotsCrawlDelayMs(cache.text);
    }
    const { response, bytes, url: finalUrl } = await requestPublic(target, fetcher, catalogSizeLimit(target), { onVerification:options.onVerification, readingWindow: options.readingWindow, expectedOrigin: options.expectedOrigin, authorize, deadline, signal, beforeRequest: options.beforeRequest, onRateLimit: options.onRateLimit });
    if (options.expectedOrigin && new URL(finalUrl).origin !== options.expectedOrigin) throw new AppError("La fuente redirigi\xF3 a otro sitio. No se ha seguido con la recopilaci\xF3n.", 422, "cross_origin");
    if (response.status === 401 || response.status === 403) {
      const address=new URL(finalUrl);
      const place=catalogRoute(finalUrl) ? "el catálogo" : address.searchParams.get("act")==="threadsearch" ? "el buscador" : readingSite(finalUrl)==="cool18" ? "el hilo "+address.searchParams.get("tid") : "la página solicitada";
      const unavailable=/<title[^>]*>\s*Site Unavailable\s*<\/title>/i.test(new TextDecoder().decode(bytes.subarray(0,2048)));
      const client=hosts.has(address.hostname) ? " ("+publisherReader(response)+")" : "";
      if (hosts.has(address.hostname)) {
        const why=classifyResponse(response.status,response.headers,new TextDecoder().decode(bytes.subarray(0,65536)));
        if(catalogRoute(finalUrl))throw catalogBlock(why,finalUrl,response);
        if(why==="verify")throw windowError("WebNovel pide una verificación en el navegador. La obra está en pausa. Con el lector opcional conectado, pulsa «Retomar en WebNovel» en Descargas.");
        if(why!=="unknown") throw windowError("WebNovel no autorizó la lectura de "+place+" de "+address.hostname+client+" (HTTP "+response.status+"). Se detuvo la consulta.",response.status);
      }
      throw new AppError(`HTTP ${response.status} en ${place} de ${address.hostname}${client}.${unavailable ? " La respuesta indica «Site Unavailable»." : ""}`,response.status,"access");
    }
    if ([404, 410].includes(response.status) && catalogRoute(finalUrl)) {
      throw new AppError("El catálogo de WebNovel no está disponible (HTTP " + response.status + ").", response.status, "missing");
    }
    if (response.status === 404 || response.status === 410) throw new AppError("El cap\xEDtulo ya no est\xE1 disponible en esta direcci\xF3n. Se mantiene marcado para revisi\xF3n.", 404, "missing");
    if (!response.ok) throw new AppError(`La fuente respondi\xF3 con estado ${response.status}. Tu progreso sigue guardado.`, 502, "source_error", retryAfterSeconds(response.headers.get("retry-after"), 20));
    const type = response.headers.get("content-type") || "";
    if (type && !/(text\/html|application\/xhtml\+xml|text\/plain)/i.test(type)) throw new AppError("La direcci\xF3n no devuelve una p\xE1gina de texto. Usa Importar archivo para EPUB o TXT.", 422, "content_type");
    let html;
    const site = readingSite(finalUrl) || (/^https:\/\/(?:www\.)?cool18\.com\//i.test(finalUrl) && new URL(finalUrl).searchParams.get("act")==="threadsearch" ? "cool18" : null);
    try { html = tabParagraphs.get(response)?.document ?? (site ? decodeReadingPage(bytes, type, site) : decodePage(bytes, type)); }
    catch (error) {
      if (error instanceof AppError) throw error;
      throw new AppError("No se pudo leer la codificación de esta página.", 422, "encoding");
    }
    if(catalogRoute(finalUrl)||bookRoute(finalUrl)){
      const gate=classifyResponse(response.status,response.headers,html.slice(0,65536));
      if(gate!=="other"){
        webnovelEvent(catalogRoute(finalUrl)?"catálogo":"capítulo",new URL(finalUrl).hostname,publisherReader(response),gate==="verify"?"verificación":"acceso restringido");
        if(catalogRoute(finalUrl))throw catalogBlock(gate,finalUrl,response);
        if(gate==="verify")throw windowError("WebNovel pide una verificación. La descarga queda en pausa. Conecta el lector opcional en tu navegador y pulsa «Retomar en WebNovel».");
        throw windowError("WebNovel restringe el acceso a esta página. No se guardó contenido.");
      }
    }
    if (/<title[^>]*>\s*(just a moment|attention required|access denied)/i.test(html) || /cf-chl-widget|g-recaptcha|h-captcha/i.test(html) && html.length < 2e4) throw new AppError("La p\xE1gina solicita una comprobaci\xF3n de acceso.", 403, "access_challenge");
    return {html,url:finalUrl,reader:publisherReader(response),plain:tabParagraphs.get(response)};
  }, deadline, options.signal, pageBudget);
}

// lib/fanmerge/webnovel.ts
var hosts = /* @__PURE__ */ new Set(["m.webnovel.com", "www.webnovel.com", "webnovel.com"]);
var locales = /* @__PURE__ */ new Set(["en", "th", "ms", "vi", "es", "zh", "id", "fil", "fr", "pt", "ja", "de", "ko", "tr", "it", "ar", "ru"]);
var numericId = /^[1-9]\d{0,31}$/;
var record = (value2) => value2 !== null && typeof value2 === "object" && !Array.isArray(value2) ? value2 : null;
var id = (value2) => typeof value2 === "string" && numericId.test(value2) ? value2 : void 0;
function routeId(value2) {
  if (typeof value2 !== "string" || value2.length > 1500 || /[\\/?#]/.test(value2) || /%(?:2f|5c)/i.test(value2)) return void 0;
  return id(value2) || id(value2.match(/^.+_([1-9]\d{0,31})$/)?.[1]);
}
function bookRoute(value2) {
  let url;
  try {
    url = new URL(value2);
  } catch {
    return null;
  }
  if (url.protocol !== "https:" || !hosts.has(url.hostname) || url.username || url.password || url.port) return null;
  const match = url.pathname.match(/^\/(?:(\w+)\/)?book\/([^/]+)(?:\/([^/]+))?\/?$/);
  if (!match || match[1] && !locales.has(match[1])) return null;
  const bookId = routeId(match[2]);
  const chapterId = match[3] ? routeId(match[3]) : void 0;
  if (!bookId || match[3] && !chapterId) return null;
  return { url, locale: match[1] || "", bookId, chapterId };
}
function sameWebnovelWork(a, b) {
  const first = bookRoute(a), second = bookRoute(b);
  return !!first && !!second && first.bookId === second.bookId;
}
function webnovelBookUrl(route) {
  const prefix = route.locale ? "/" + route.locale : "";
  return route.url.origin + prefix + "/book/" + route.bookId;
}
function chapterUrl(route, chapterId) {
  return webnovelBookUrl(route) + "/" + chapterId;
}
// Preserve the publisher's path while dropping share parameters and fragments.
function publishedAddress(route, parent=false) {
  let path = route.url.pathname.replace(/\/$/,"");
  if (parent && route.chapterId) path=path.slice(0,path.lastIndexOf("/"));
  return route.url.origin+path;
}
function canonicalWebnovelChapterUrl(value2) {
  const route = bookRoute(value2);
  return route?.chapterId ? publishedAddress(route) : null;
}
function shortText(value2, maximum) {
  if (typeof value2 !== "string") return void 0;
  const text = value2.replace(/[\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim();
  return text ? text.slice(0, maximum) : void 0;
}
function languageCode(value2) {
  return typeof value2 === "string" && /^[a-z]{2,3}(?:-[a-z0-9]{2,8})*$/i.test(value2) ? value2.toLowerCase() : void 0;
}
function visibleElement(element) {
  for (let current = element; current; current = current.parentElement) {
    if (["SCRIPT", "STYLE", "TEMPLATE", "NOSCRIPT"].includes(current.tagName) || current.hasAttribute("hidden") || current.getAttribute("aria-hidden") === "true" || /(?:^|;)\s*(?:display\s*:\s*none|visibility\s*:\s*hidden)\s*(?:!important\s*)?(?:;|$)/i.test(current.getAttribute("style") || "")) return false;
  }
  return true;
}
function breadcrumbIndex(document, source) {
  function inspect(value2, depth = 0) {
    if (depth > 4) return void 0;
    if (Array.isArray(value2)) {
      for (const child of value2) {
        const found = inspect(child, depth + 1);
        if (found) return found;
      }
      return void 0;
    }
    const entry = record(value2);
    if (!entry) return void 0;
    if (entry["@type"] === "BreadcrumbList" && Array.isArray(entry.itemListElement)) {
      for (const item of entry.itemListElement) {
        const listItem = record(item);
        if (!listItem) continue;
        const linked = record(listItem.item);
        const candidate = typeof listItem.item === "string" ? listItem.item : linked?.["@id"] || linked?.url;
        if (typeof candidate !== "string") continue;
        let url;
        try {
          url = new URL(candidate, source.url);
        } catch {
          continue;
        }
        const route = bookRoute(url.href);
        if (route && !route.chapterId && route.bookId === source.bookId && route.url.origin === source.url.origin && !route.url.search) {
          route.url.hash = "";
          return route.url.href;
        }
      }
    }
    return inspect(entry["@graph"], depth + 1);
  }
  for (const script of Array.from(document.querySelectorAll('script[type="application/ld+json"]'))) {
    try {
      const found = inspect(JSON.parse(script.textContent || ""));
      if (found) return found;
    } catch {
    }
  }
  return void 0;
}
function restrictedChapter(chapter) {
  const positive = (value2) => Number(value2) > 0;
  return [0, "0", false].includes(chapter.isAuth) || positive(chapter.isVip) || positive(chapter.vipStatus) || positive(chapter.price) || positive(chapter.encryptType) || positive(chapter.isToApp);
}
// These are literal objects embedded in the HTML. Never evaluate third party code.
function webnovelObject(document, marker) {
  for(const script of document.querySelectorAll("script:not([src])")){
    const raw=script.textContent;
    const match=marker.exec(raw);
    if(!match) continue;
    const start=match.index+match[0].length;
    let quote=false,depth=0;
    for(let i=start;i<raw.length;i++){
      const ch=raw[i];
      if(quote && ch==="\\"){i++;continue;}
      if(ch==='"'){quote=!quote;continue;}
      if(quote) continue;
      if(ch==="{") depth++;
      if(ch==="}" && --depth===0){
        const json=raw.slice(start,i+1).replace(/\\(.)/g,(pair,c)=>'"\\/bfnrtu'.includes(c)?pair:c);
        try{return record(JSON.parse(json));}catch{return null;}
      }
    }
  }
  return null;
}
function desktopWebnovelMetadata(document,route) {
  if(!route.chapterId) return null;
  const data=webnovelObject(document,/\bvar\s+chapInfo\s*=\s*(?=\{)/);
  const book=data?.bookInfo, item=data?.chapterInfo;
  if(!book || !item) return null;
  const ok=book.bookId===route.bookId && item.chapterId===route.chapterId;
  const restricted=!ok || ![1,"1",true].includes(item.isAuth) || restrictedChapter(item);
  const result={bookId:route.bookId,chapterId:route.chapterId,bookTitle:shortText(book.bookName,500),
    chapterTitle:shortText(item.chapterName,500),author:shortText(book.authorName,250),
    language:languageCode(book.languageName),advertisedCount:positiveCount(Number(book.totalChapterNum)),
    accessRequired:restricted};
  if(restricted) return result;
  const css=".chapter_content.j_chapter_"+route.chapterId+" .cha-words";
  const node=document.querySelector(css);
  if(node && visibleElement(node) && node.querySelector("p")) result.contentSelector=css;
  const prev=id(item.preChapterId), next=id(item.nextChapterId);
  if(prev && prev!==route.chapterId) result.previous=chapterUrl(route,prev);
  if(next && next!==route.chapterId) result.next=chapterUrl(route,next);
  return result;
}
function readWebnovelMetadata(document, source) {
  const route = bookRoute(source);
  if (!route) return null;
  const scripts = document.querySelectorAll("script#__NEXT_DATA__");
  if (!scripts.length) return desktopWebnovelMetadata(document,route);
  if (scripts.length !== 1 || scripts[0].getAttribute("type")?.toLowerCase() !== "application/json") return null;
  let data;
  try {
    data = record(JSON.parse(scripts[0].textContent || ""));
  } catch {
    return null;
  }
  if (!data || data.page !== (route.chapterId ? "/book/[bookId]/[chapterId]" : "/book/[bookId]")) return null;
  const query2 = record(data.query);
  if (!query2 || routeId(query2.bookId) !== route.bookId || (route.chapterId ? routeId(query2.chapterId) !== route.chapterId : query2.chapterId !== void 0)) return null;
  const props = record(data.props);
  const initialProps = record(props?.initialProps);
  const pageProps = record(initialProps?.pageProps);
  const chapterData = record(pageProps?.data);
  const server = record(chapterData?.initChapterServer);
  const landing = record(pageProps?.initData);
  const book = record(route.chapterId ? server?.bookInfo : landing?.bookInfo);
  if (!book || id(book.bookId) !== route.bookId) return null;
  const chapter = route.chapterId ? record(server?.chapterInfo) : null;
  if (route.chapterId && (!chapter || id(chapter.chapterId) !== route.chapterId || chapterData?.serverChapterId !== void 0 && id(chapterData.serverChapterId) !== route.chapterId)) return null;
  const accessRequired = !!chapter && restrictedChapter(chapter);
  const metadata = {
    bookId: route.bookId,
    chapterId: route.chapterId,
    bookTitle: shortText(book.bookName, 500),
    author: shortText(book.authorName, 250),
    // The interface locale is not the native language of the chapter text.
    language: languageCode(book.languageName),
    advertisedCount: typeof book.totalChapterNum === "number" && Number.isSafeInteger(book.totalChapterNum) && book.totalChapterNum >= 0 ? book.totalChapterNum : void 0,
    chapterTitle: shortText(chapter?.chapterName, 500),
    accessRequired
  };
  if (accessRequired) return metadata;
  metadata.indexUrl = breadcrumbIndex(document, route);
  if (route.chapterId && chapter) {
    const contentId = "content-" + route.chapterId;
    const content = document.getElementById(contentId);
    if (content && visibleElement(content)) metadata.contentSelector = "#" + contentId;
    const previous = id(chapter.preChapterId), next = id(chapter.nextChapterId);
    if (previous && previous !== route.chapterId) metadata.previous = chapterUrl(route, previous);
    if (next && next !== route.chapterId) metadata.next = chapterUrl(route, next);
  } else {
    const first = id(book.firstChapterId);
    if (first) metadata.firstChapterUrl = chapterUrl(route, first);
  }
  return metadata;
}

// node_modules/linkedom/worker.js
var CHANGED = /* @__PURE__ */ Symbol("changed");
var CLASS_LIST = /* @__PURE__ */ Symbol("classList");
var CUSTOM_ELEMENTS = /* @__PURE__ */ Symbol("CustomElements");
var CONTENT = /* @__PURE__ */ Symbol("content");
var DATASET = /* @__PURE__ */ Symbol("dataset");
var DOCTYPE = /* @__PURE__ */ Symbol("doctype");
var DOM_PARSER = /* @__PURE__ */ Symbol("DOMParser");
var END = /* @__PURE__ */ Symbol("end");
var EVENT_TARGET = /* @__PURE__ */ Symbol("EventTarget");
var GLOBALS = /* @__PURE__ */ Symbol("globals");
var IMAGE = /* @__PURE__ */ Symbol("image");
var MIME = /* @__PURE__ */ Symbol("mime");
var MUTATION_OBSERVER = /* @__PURE__ */ Symbol("MutationObserver");
var NEXT = /* @__PURE__ */ Symbol("next");
var OWNER_ELEMENT = /* @__PURE__ */ Symbol("ownerElement");
var PREV = /* @__PURE__ */ Symbol("prev");
var PRIVATE = /* @__PURE__ */ Symbol("private");
var SHEET = /* @__PURE__ */ Symbol("sheet");
var START = /* @__PURE__ */ Symbol("start");
var STYLE = /* @__PURE__ */ Symbol("style");
var UPGRADE = /* @__PURE__ */ Symbol("upgrade");
var VALUE = /* @__PURE__ */ Symbol("value");
var htmlDecodeTree = /* @__PURE__ */ new Uint16Array(
  // prettier-ignore
  /* @__PURE__ */ '\u1D41<\xD5\u0131\u028A\u049D\u057B\u05D0\u0675\u06DE\u07A2\u07D6\u080F\u0A4A\u0A91\u0DA1\u0E6D\u0F09\u0F26\u10CA\u1228\u12E1\u1415\u149D\u14C3\u14DF\u1525\0\0\0\0\0\0\u156B\u16CD\u198D\u1C12\u1DDD\u1F7E\u2060\u21B0\u228D\u23C0\u23FB\u2442\u2824\u2912\u2D08\u2E48\u2FCE\u3016\u32BA\u3639\u37AC\u38FE\u3A28\u3A71\u3AE0\u3B2E\u0800EMabcfglmnoprstu\\bfms\x7F\x84\x8B\x90\x95\x98\xA6\xB3\xB9\xC8\xCFlig\u803B\xC6\u40C6P\u803B&\u4026cute\u803B\xC1\u40C1reve;\u4102\u0100iyx}rc\u803B\xC2\u40C2;\u4410r;\uC000\u{1D504}rave\u803B\xC0\u40C0pha;\u4391acr;\u4100d;\u6A53\u0100gp\x9D\xA1on;\u4104f;\uC000\u{1D538}plyFunction;\u6061ing\u803B\xC5\u40C5\u0100cs\xBE\xC3r;\uC000\u{1D49C}ign;\u6254ilde\u803B\xC3\u40C3ml\u803B\xC4\u40C4\u0400aceforsu\xE5\xFB\xFE\u0117\u011C\u0122\u0127\u012A\u0100cr\xEA\xF2kslash;\u6216\u0176\xF6\xF8;\u6AE7ed;\u6306y;\u4411\u0180crt\u0105\u010B\u0114ause;\u6235noullis;\u612Ca;\u4392r;\uC000\u{1D505}pf;\uC000\u{1D539}eve;\u42D8c\xF2\u0113mpeq;\u624E\u0700HOacdefhilorsu\u014D\u0151\u0156\u0180\u019E\u01A2\u01B5\u01B7\u01BA\u01DC\u0215\u0273\u0278\u027Ecy;\u4427PY\u803B\xA9\u40A9\u0180cpy\u015D\u0162\u017Aute;\u4106\u0100;i\u0167\u0168\u62D2talDifferentialD;\u6145leys;\u612D\u0200aeio\u0189\u018E\u0194\u0198ron;\u410Cdil\u803B\xC7\u40C7rc;\u4108nint;\u6230ot;\u410A\u0100dn\u01A7\u01ADilla;\u40B8terDot;\u40B7\xF2\u017Fi;\u43A7rcle\u0200DMPT\u01C7\u01CB\u01D1\u01D6ot;\u6299inus;\u6296lus;\u6295imes;\u6297o\u0100cs\u01E2\u01F8kwiseContourIntegral;\u6232eCurly\u0100DQ\u0203\u020FoubleQuote;\u601Duote;\u6019\u0200lnpu\u021E\u0228\u0247\u0255on\u0100;e\u0225\u0226\u6237;\u6A74\u0180git\u022F\u0236\u023Aruent;\u6261nt;\u622FourIntegral;\u622E\u0100fr\u024C\u024E;\u6102oduct;\u6210nterClockwiseContourIntegral;\u6233oss;\u6A2Fcr;\uC000\u{1D49E}p\u0100;C\u0284\u0285\u62D3ap;\u624D\u0580DJSZacefios\u02A0\u02AC\u02B0\u02B4\u02B8\u02CB\u02D7\u02E1\u02E6\u0333\u048D\u0100;o\u0179\u02A5trahd;\u6911cy;\u4402cy;\u4405cy;\u440F\u0180grs\u02BF\u02C4\u02C7ger;\u6021r;\u61A1hv;\u6AE4\u0100ay\u02D0\u02D5ron;\u410E;\u4414l\u0100;t\u02DD\u02DE\u6207a;\u4394r;\uC000\u{1D507}\u0100af\u02EB\u0327\u0100cm\u02F0\u0322ritical\u0200ADGT\u0300\u0306\u0316\u031Ccute;\u40B4o\u0174\u030B\u030D;\u42D9bleAcute;\u42DDrave;\u4060ilde;\u42DCond;\u62C4ferentialD;\u6146\u0470\u033D\0\0\0\u0342\u0354\0\u0405f;\uC000\u{1D53B}\u0180;DE\u0348\u0349\u034D\u40A8ot;\u60DCqual;\u6250ble\u0300CDLRUV\u0363\u0372\u0382\u03CF\u03E2\u03F8ontourIntegra\xEC\u0239o\u0274\u0379\0\0\u037B\xBB\u0349nArrow;\u61D3\u0100eo\u0387\u03A4ft\u0180ART\u0390\u0396\u03A1rrow;\u61D0ightArrow;\u61D4e\xE5\u02CAng\u0100LR\u03AB\u03C4eft\u0100AR\u03B3\u03B9rrow;\u67F8ightArrow;\u67FAightArrow;\u67F9ight\u0100AT\u03D8\u03DErrow;\u61D2ee;\u62A8p\u0241\u03E9\0\0\u03EFrrow;\u61D1ownArrow;\u61D5erticalBar;\u6225n\u0300ABLRTa\u0412\u042A\u0430\u045E\u047F\u037Crrow\u0180;BU\u041D\u041E\u0422\u6193ar;\u6913pArrow;\u61F5reve;\u4311eft\u02D2\u043A\0\u0446\0\u0450ightVector;\u6950eeVector;\u695Eector\u0100;B\u0459\u045A\u61BDar;\u6956ight\u01D4\u0467\0\u0471eeVector;\u695Fector\u0100;B\u047A\u047B\u61C1ar;\u6957ee\u0100;A\u0486\u0487\u62A4rrow;\u61A7\u0100ct\u0492\u0497r;\uC000\u{1D49F}rok;\u4110\u0800NTacdfglmopqstux\u04BD\u04C0\u04C4\u04CB\u04DE\u04E2\u04E7\u04EE\u04F5\u0521\u052F\u0536\u0552\u055D\u0560\u0565G;\u414AH\u803B\xD0\u40D0cute\u803B\xC9\u40C9\u0180aiy\u04D2\u04D7\u04DCron;\u411Arc\u803B\xCA\u40CA;\u442Dot;\u4116r;\uC000\u{1D508}rave\u803B\xC8\u40C8ement;\u6208\u0100ap\u04FA\u04FEcr;\u4112ty\u0253\u0506\0\0\u0512mallSquare;\u65FBerySmallSquare;\u65AB\u0100gp\u0526\u052Aon;\u4118f;\uC000\u{1D53C}silon;\u4395u\u0100ai\u053C\u0549l\u0100;T\u0542\u0543\u6A75ilde;\u6242librium;\u61CC\u0100ci\u0557\u055Ar;\u6130m;\u6A73a;\u4397ml\u803B\xCB\u40CB\u0100ip\u056A\u056Fsts;\u6203onentialE;\u6147\u0280cfios\u0585\u0588\u058D\u05B2\u05CCy;\u4424r;\uC000\u{1D509}lled\u0253\u0597\0\0\u05A3mallSquare;\u65FCerySmallSquare;\u65AA\u0370\u05BA\0\u05BF\0\0\u05C4f;\uC000\u{1D53D}All;\u6200riertrf;\u6131c\xF2\u05CB\u0600JTabcdfgorst\u05E8\u05EC\u05EF\u05FA\u0600\u0612\u0616\u061B\u061D\u0623\u066C\u0672cy;\u4403\u803B>\u403Emma\u0100;d\u05F7\u05F8\u4393;\u43DCreve;\u411E\u0180eiy\u0607\u060C\u0610dil;\u4122rc;\u411C;\u4413ot;\u4120r;\uC000\u{1D50A};\u62D9pf;\uC000\u{1D53E}eater\u0300EFGLST\u0635\u0644\u064E\u0656\u065B\u0666qual\u0100;L\u063E\u063F\u6265ess;\u62DBullEqual;\u6267reater;\u6AA2ess;\u6277lantEqual;\u6A7Eilde;\u6273cr;\uC000\u{1D4A2};\u626B\u0400Aacfiosu\u0685\u068B\u0696\u069B\u069E\u06AA\u06BE\u06CARDcy;\u442A\u0100ct\u0690\u0694ek;\u42C7;\u405Eirc;\u4124r;\u610ClbertSpace;\u610B\u01F0\u06AF\0\u06B2f;\u610DizontalLine;\u6500\u0100ct\u06C3\u06C5\xF2\u06A9rok;\u4126mp\u0144\u06D0\u06D8ownHum\xF0\u012Fqual;\u624F\u0700EJOacdfgmnostu\u06FA\u06FE\u0703\u0707\u070E\u071A\u071E\u0721\u0728\u0744\u0778\u078B\u078F\u0795cy;\u4415lig;\u4132cy;\u4401cute\u803B\xCD\u40CD\u0100iy\u0713\u0718rc\u803B\xCE\u40CE;\u4418ot;\u4130r;\u6111rave\u803B\xCC\u40CC\u0180;ap\u0720\u072F\u073F\u0100cg\u0734\u0737r;\u412AinaryI;\u6148lie\xF3\u03DD\u01F4\u0749\0\u0762\u0100;e\u074D\u074E\u622C\u0100gr\u0753\u0758ral;\u622Bsection;\u62C2isible\u0100CT\u076C\u0772omma;\u6063imes;\u6062\u0180gpt\u077F\u0783\u0788on;\u412Ef;\uC000\u{1D540}a;\u4399cr;\u6110ilde;\u4128\u01EB\u079A\0\u079Ecy;\u4406l\u803B\xCF\u40CF\u0280cfosu\u07AC\u07B7\u07BC\u07C2\u07D0\u0100iy\u07B1\u07B5rc;\u4134;\u4419r;\uC000\u{1D50D}pf;\uC000\u{1D541}\u01E3\u07C7\0\u07CCr;\uC000\u{1D4A5}rcy;\u4408kcy;\u4404\u0380HJacfos\u07E4\u07E8\u07EC\u07F1\u07FD\u0802\u0808cy;\u4425cy;\u440Cppa;\u439A\u0100ey\u07F6\u07FBdil;\u4136;\u441Ar;\uC000\u{1D50E}pf;\uC000\u{1D542}cr;\uC000\u{1D4A6}\u0580JTaceflmost\u0825\u0829\u082C\u0850\u0863\u09B3\u09B8\u09C7\u09CD\u0A37\u0A47cy;\u4409\u803B<\u403C\u0280cmnpr\u0837\u083C\u0841\u0844\u084Dute;\u4139bda;\u439Bg;\u67EAlacetrf;\u6112r;\u619E\u0180aey\u0857\u085C\u0861ron;\u413Ddil;\u413B;\u441B\u0100fs\u0868\u0970t\u0500ACDFRTUVar\u087E\u08A9\u08B1\u08E0\u08E6\u08FC\u092F\u095B\u0390\u096A\u0100nr\u0883\u088FgleBracket;\u67E8row\u0180;BR\u0899\u089A\u089E\u6190ar;\u61E4ightArrow;\u61C6eiling;\u6308o\u01F5\u08B7\0\u08C3bleBracket;\u67E6n\u01D4\u08C8\0\u08D2eeVector;\u6961ector\u0100;B\u08DB\u08DC\u61C3ar;\u6959loor;\u630Aight\u0100AV\u08EF\u08F5rrow;\u6194ector;\u694E\u0100er\u0901\u0917e\u0180;AV\u0909\u090A\u0910\u62A3rrow;\u61A4ector;\u695Aiangle\u0180;BE\u0924\u0925\u0929\u62B2ar;\u69CFqual;\u62B4p\u0180DTV\u0937\u0942\u094CownVector;\u6951eeVector;\u6960ector\u0100;B\u0956\u0957\u61BFar;\u6958ector\u0100;B\u0965\u0966\u61BCar;\u6952ight\xE1\u039Cs\u0300EFGLST\u097E\u098B\u0995\u099D\u09A2\u09ADqualGreater;\u62DAullEqual;\u6266reater;\u6276ess;\u6AA1lantEqual;\u6A7Dilde;\u6272r;\uC000\u{1D50F}\u0100;e\u09BD\u09BE\u62D8ftarrow;\u61DAidot;\u413F\u0180npw\u09D4\u0A16\u0A1Bg\u0200LRlr\u09DE\u09F7\u0A02\u0A10eft\u0100AR\u09E6\u09ECrrow;\u67F5ightArrow;\u67F7ightArrow;\u67F6eft\u0100ar\u03B3\u0A0Aight\xE1\u03BFight\xE1\u03CAf;\uC000\u{1D543}er\u0100LR\u0A22\u0A2CeftArrow;\u6199ightArrow;\u6198\u0180cht\u0A3E\u0A40\u0A42\xF2\u084C;\u61B0rok;\u4141;\u626A\u0400acefiosu\u0A5A\u0A5D\u0A60\u0A77\u0A7C\u0A85\u0A8B\u0A8Ep;\u6905y;\u441C\u0100dl\u0A65\u0A6FiumSpace;\u605Flintrf;\u6133r;\uC000\u{1D510}nusPlus;\u6213pf;\uC000\u{1D544}c\xF2\u0A76;\u439C\u0480Jacefostu\u0AA3\u0AA7\u0AAD\u0AC0\u0B14\u0B19\u0D91\u0D97\u0D9Ecy;\u440Acute;\u4143\u0180aey\u0AB4\u0AB9\u0ABEron;\u4147dil;\u4145;\u441D\u0180gsw\u0AC7\u0AF0\u0B0Eative\u0180MTV\u0AD3\u0ADF\u0AE8ediumSpace;\u600Bhi\u0100cn\u0AE6\u0AD8\xEB\u0AD9eryThi\xEE\u0AD9ted\u0100GL\u0AF8\u0B06reaterGreate\xF2\u0673essLes\xF3\u0A48Line;\u400Ar;\uC000\u{1D511}\u0200Bnpt\u0B22\u0B28\u0B37\u0B3Areak;\u6060BreakingSpace;\u40A0f;\u6115\u0680;CDEGHLNPRSTV\u0B55\u0B56\u0B6A\u0B7C\u0BA1\u0BEB\u0C04\u0C5E\u0C84\u0CA6\u0CD8\u0D61\u0D85\u6AEC\u0100ou\u0B5B\u0B64ngruent;\u6262pCap;\u626DoubleVerticalBar;\u6226\u0180lqx\u0B83\u0B8A\u0B9Bement;\u6209ual\u0100;T\u0B92\u0B93\u6260ilde;\uC000\u2242\u0338ists;\u6204reater\u0380;EFGLST\u0BB6\u0BB7\u0BBD\u0BC9\u0BD3\u0BD8\u0BE5\u626Fqual;\u6271ullEqual;\uC000\u2267\u0338reater;\uC000\u226B\u0338ess;\u6279lantEqual;\uC000\u2A7E\u0338ilde;\u6275ump\u0144\u0BF2\u0BFDownHump;\uC000\u224E\u0338qual;\uC000\u224F\u0338e\u0100fs\u0C0A\u0C27tTriangle\u0180;BE\u0C1A\u0C1B\u0C21\u62EAar;\uC000\u29CF\u0338qual;\u62ECs\u0300;EGLST\u0C35\u0C36\u0C3C\u0C44\u0C4B\u0C58\u626Equal;\u6270reater;\u6278ess;\uC000\u226A\u0338lantEqual;\uC000\u2A7D\u0338ilde;\u6274ested\u0100GL\u0C68\u0C79reaterGreater;\uC000\u2AA2\u0338essLess;\uC000\u2AA1\u0338recedes\u0180;ES\u0C92\u0C93\u0C9B\u6280qual;\uC000\u2AAF\u0338lantEqual;\u62E0\u0100ei\u0CAB\u0CB9verseElement;\u620CghtTriangle\u0180;BE\u0CCB\u0CCC\u0CD2\u62EBar;\uC000\u29D0\u0338qual;\u62ED\u0100qu\u0CDD\u0D0CuareSu\u0100bp\u0CE8\u0CF9set\u0100;E\u0CF0\u0CF3\uC000\u228F\u0338qual;\u62E2erset\u0100;E\u0D03\u0D06\uC000\u2290\u0338qual;\u62E3\u0180bcp\u0D13\u0D24\u0D4Eset\u0100;E\u0D1B\u0D1E\uC000\u2282\u20D2qual;\u6288ceeds\u0200;EST\u0D32\u0D33\u0D3B\u0D46\u6281qual;\uC000\u2AB0\u0338lantEqual;\u62E1ilde;\uC000\u227F\u0338erset\u0100;E\u0D58\u0D5B\uC000\u2283\u20D2qual;\u6289ilde\u0200;EFT\u0D6E\u0D6F\u0D75\u0D7F\u6241qual;\u6244ullEqual;\u6247ilde;\u6249erticalBar;\u6224cr;\uC000\u{1D4A9}ilde\u803B\xD1\u40D1;\u439D\u0700Eacdfgmoprstuv\u0DBD\u0DC2\u0DC9\u0DD5\u0DDB\u0DE0\u0DE7\u0DFC\u0E02\u0E20\u0E22\u0E32\u0E3F\u0E44lig;\u4152cute\u803B\xD3\u40D3\u0100iy\u0DCE\u0DD3rc\u803B\xD4\u40D4;\u441Eblac;\u4150r;\uC000\u{1D512}rave\u803B\xD2\u40D2\u0180aei\u0DEE\u0DF2\u0DF6cr;\u414Cga;\u43A9cron;\u439Fpf;\uC000\u{1D546}enCurly\u0100DQ\u0E0E\u0E1AoubleQuote;\u601Cuote;\u6018;\u6A54\u0100cl\u0E27\u0E2Cr;\uC000\u{1D4AA}ash\u803B\xD8\u40D8i\u016C\u0E37\u0E3Cde\u803B\xD5\u40D5es;\u6A37ml\u803B\xD6\u40D6er\u0100BP\u0E4B\u0E60\u0100ar\u0E50\u0E53r;\u603Eac\u0100ek\u0E5A\u0E5C;\u63DEet;\u63B4arenthesis;\u63DC\u0480acfhilors\u0E7F\u0E87\u0E8A\u0E8F\u0E92\u0E94\u0E9D\u0EB0\u0EFCrtialD;\u6202y;\u441Fr;\uC000\u{1D513}i;\u43A6;\u43A0usMinus;\u40B1\u0100ip\u0EA2\u0EADncareplan\xE5\u069Df;\u6119\u0200;eio\u0EB9\u0EBA\u0EE0\u0EE4\u6ABBcedes\u0200;EST\u0EC8\u0EC9\u0ECF\u0EDA\u627Aqual;\u6AAFlantEqual;\u627Cilde;\u627Eme;\u6033\u0100dp\u0EE9\u0EEEuct;\u620Fortion\u0100;a\u0225\u0EF9l;\u621D\u0100ci\u0F01\u0F06r;\uC000\u{1D4AB};\u43A8\u0200Ufos\u0F11\u0F16\u0F1B\u0F1FOT\u803B"\u4022r;\uC000\u{1D514}pf;\u611Acr;\uC000\u{1D4AC}\u0600BEacefhiorsu\u0F3E\u0F43\u0F47\u0F60\u0F73\u0FA7\u0FAA\u0FAD\u1096\u10A9\u10B4\u10BEarr;\u6910G\u803B\xAE\u40AE\u0180cnr\u0F4E\u0F53\u0F56ute;\u4154g;\u67EBr\u0100;t\u0F5C\u0F5D\u61A0l;\u6916\u0180aey\u0F67\u0F6C\u0F71ron;\u4158dil;\u4156;\u4420\u0100;v\u0F78\u0F79\u611Cerse\u0100EU\u0F82\u0F99\u0100lq\u0F87\u0F8Eement;\u620Builibrium;\u61CBpEquilibrium;\u696Fr\xBB\u0F79o;\u43A1ght\u0400ACDFTUVa\u0FC1\u0FEB\u0FF3\u1022\u1028\u105B\u1087\u03D8\u0100nr\u0FC6\u0FD2gleBracket;\u67E9row\u0180;BL\u0FDC\u0FDD\u0FE1\u6192ar;\u61E5eftArrow;\u61C4eiling;\u6309o\u01F5\u0FF9\0\u1005bleBracket;\u67E7n\u01D4\u100A\0\u1014eeVector;\u695Dector\u0100;B\u101D\u101E\u61C2ar;\u6955loor;\u630B\u0100er\u102D\u1043e\u0180;AV\u1035\u1036\u103C\u62A2rrow;\u61A6ector;\u695Biangle\u0180;BE\u1050\u1051\u1055\u62B3ar;\u69D0qual;\u62B5p\u0180DTV\u1063\u106E\u1078ownVector;\u694FeeVector;\u695Cector\u0100;B\u1082\u1083\u61BEar;\u6954ector\u0100;B\u1091\u1092\u61C0ar;\u6953\u0100pu\u109B\u109Ef;\u611DndImplies;\u6970ightarrow;\u61DB\u0100ch\u10B9\u10BCr;\u611B;\u61B1leDelayed;\u69F4\u0680HOacfhimoqstu\u10E4\u10F1\u10F7\u10FD\u1119\u111E\u1151\u1156\u1161\u1167\u11B5\u11BB\u11BF\u0100Cc\u10E9\u10EEHcy;\u4429y;\u4428FTcy;\u442Ccute;\u415A\u0280;aeiy\u1108\u1109\u110E\u1113\u1117\u6ABCron;\u4160dil;\u415Erc;\u415C;\u4421r;\uC000\u{1D516}ort\u0200DLRU\u112A\u1134\u113E\u1149ownArrow\xBB\u041EeftArrow\xBB\u089AightArrow\xBB\u0FDDpArrow;\u6191gma;\u43A3allCircle;\u6218pf;\uC000\u{1D54A}\u0272\u116D\0\0\u1170t;\u621Aare\u0200;ISU\u117B\u117C\u1189\u11AF\u65A1ntersection;\u6293u\u0100bp\u118F\u119Eset\u0100;E\u1197\u1198\u628Fqual;\u6291erset\u0100;E\u11A8\u11A9\u6290qual;\u6292nion;\u6294cr;\uC000\u{1D4AE}ar;\u62C6\u0200bcmp\u11C8\u11DB\u1209\u120B\u0100;s\u11CD\u11CE\u62D0et\u0100;E\u11CD\u11D5qual;\u6286\u0100ch\u11E0\u1205eeds\u0200;EST\u11ED\u11EE\u11F4\u11FF\u627Bqual;\u6AB0lantEqual;\u627Dilde;\u627FTh\xE1\u0F8C;\u6211\u0180;es\u1212\u1213\u1223\u62D1rset\u0100;E\u121C\u121D\u6283qual;\u6287et\xBB\u1213\u0580HRSacfhiors\u123E\u1244\u1249\u1255\u125E\u1271\u1276\u129F\u12C2\u12C8\u12D1ORN\u803B\xDE\u40DEADE;\u6122\u0100Hc\u124E\u1252cy;\u440By;\u4426\u0100bu\u125A\u125C;\u4009;\u43A4\u0180aey\u1265\u126A\u126Fron;\u4164dil;\u4162;\u4422r;\uC000\u{1D517}\u0100ei\u127B\u1289\u01F2\u1280\0\u1287efore;\u6234a;\u4398\u0100cn\u128E\u1298kSpace;\uC000\u205F\u200ASpace;\u6009lde\u0200;EFT\u12AB\u12AC\u12B2\u12BC\u623Cqual;\u6243ullEqual;\u6245ilde;\u6248pf;\uC000\u{1D54B}ipleDot;\u60DB\u0100ct\u12D6\u12DBr;\uC000\u{1D4AF}rok;\u4166\u0AE1\u12F7\u130E\u131A\u1326\0\u132C\u1331\0\0\0\0\0\u1338\u133D\u1377\u1385\0\u13FF\u1404\u140A\u1410\u0100cr\u12FB\u1301ute\u803B\xDA\u40DAr\u0100;o\u1307\u1308\u619Fcir;\u6949r\u01E3\u1313\0\u1316y;\u440Eve;\u416C\u0100iy\u131E\u1323rc\u803B\xDB\u40DB;\u4423blac;\u4170r;\uC000\u{1D518}rave\u803B\xD9\u40D9acr;\u416A\u0100di\u1341\u1369er\u0100BP\u1348\u135D\u0100ar\u134D\u1350r;\u405Fac\u0100ek\u1357\u1359;\u63DFet;\u63B5arenthesis;\u63DDon\u0100;P\u1370\u1371\u62C3lus;\u628E\u0100gp\u137B\u137Fon;\u4172f;\uC000\u{1D54C}\u0400ADETadps\u1395\u13AE\u13B8\u13C4\u03E8\u13D2\u13D7\u13F3rrow\u0180;BD\u1150\u13A0\u13A4ar;\u6912ownArrow;\u61C5ownArrow;\u6195quilibrium;\u696Eee\u0100;A\u13CB\u13CC\u62A5rrow;\u61A5own\xE1\u03F3er\u0100LR\u13DE\u13E8eftArrow;\u6196ightArrow;\u6197i\u0100;l\u13F9\u13FA\u43D2on;\u43A5ing;\u416Ecr;\uC000\u{1D4B0}ilde;\u4168ml\u803B\xDC\u40DC\u0480Dbcdefosv\u1427\u142C\u1430\u1433\u143E\u1485\u148A\u1490\u1496ash;\u62ABar;\u6AEBy;\u4412ash\u0100;l\u143B\u143C\u62A9;\u6AE6\u0100er\u1443\u1445;\u62C1\u0180bty\u144C\u1450\u147Aar;\u6016\u0100;i\u144F\u1455cal\u0200BLST\u1461\u1465\u146A\u1474ar;\u6223ine;\u407Ceparator;\u6758ilde;\u6240ThinSpace;\u600Ar;\uC000\u{1D519}pf;\uC000\u{1D54D}cr;\uC000\u{1D4B1}dash;\u62AA\u0280cefos\u14A7\u14AC\u14B1\u14B6\u14BCirc;\u4174dge;\u62C0r;\uC000\u{1D51A}pf;\uC000\u{1D54E}cr;\uC000\u{1D4B2}\u0200fios\u14CB\u14D0\u14D2\u14D8r;\uC000\u{1D51B};\u439Epf;\uC000\u{1D54F}cr;\uC000\u{1D4B3}\u0480AIUacfosu\u14F1\u14F5\u14F9\u14FD\u1504\u150F\u1514\u151A\u1520cy;\u442Fcy;\u4407cy;\u442Ecute\u803B\xDD\u40DD\u0100iy\u1509\u150Drc;\u4176;\u442Br;\uC000\u{1D51C}pf;\uC000\u{1D550}cr;\uC000\u{1D4B4}ml;\u4178\u0400Hacdefos\u1535\u1539\u153F\u154B\u154F\u155D\u1560\u1564cy;\u4416cute;\u4179\u0100ay\u1544\u1549ron;\u417D;\u4417ot;\u417B\u01F2\u1554\0\u155BoWidt\xE8\u0AD9a;\u4396r;\u6128pf;\u6124cr;\uC000\u{1D4B5}\u0BE1\u1583\u158A\u1590\0\u15B0\u15B6\u15BF\0\0\0\0\u15C6\u15DB\u15EB\u165F\u166D\0\u1695\u169B\u16B2\u16B9\0\u16BEcute\u803B\xE1\u40E1reve;\u4103\u0300;Ediuy\u159C\u159D\u15A1\u15A3\u15A8\u15AD\u623E;\uC000\u223E\u0333;\u623Frc\u803B\xE2\u40E2te\u80BB\xB4\u0306;\u4430lig\u803B\xE6\u40E6\u0100;r\xB2\u15BA;\uC000\u{1D51E}rave\u803B\xE0\u40E0\u0100ep\u15CA\u15D6\u0100fp\u15CF\u15D4sym;\u6135\xE8\u15D3ha;\u43B1\u0100ap\u15DFc\u0100cl\u15E4\u15E7r;\u4101g;\u6A3F\u0264\u15F0\0\0\u160A\u0280;adsv\u15FA\u15FB\u15FF\u1601\u1607\u6227nd;\u6A55;\u6A5Clope;\u6A58;\u6A5A\u0380;elmrsz\u1618\u1619\u161B\u161E\u163F\u164F\u1659\u6220;\u69A4e\xBB\u1619sd\u0100;a\u1625\u1626\u6221\u0461\u1630\u1632\u1634\u1636\u1638\u163A\u163C\u163E;\u69A8;\u69A9;\u69AA;\u69AB;\u69AC;\u69AD;\u69AE;\u69AFt\u0100;v\u1645\u1646\u621Fb\u0100;d\u164C\u164D\u62BE;\u699D\u0100pt\u1654\u1657h;\u6222\xBB\xB9arr;\u637C\u0100gp\u1663\u1667on;\u4105f;\uC000\u{1D552}\u0380;Eaeiop\u12C1\u167B\u167D\u1682\u1684\u1687\u168A;\u6A70cir;\u6A6F;\u624Ad;\u624Bs;\u4027rox\u0100;e\u12C1\u1692\xF1\u1683ing\u803B\xE5\u40E5\u0180cty\u16A1\u16A6\u16A8r;\uC000\u{1D4B6};\u402Amp\u0100;e\u12C1\u16AF\xF1\u0288ilde\u803B\xE3\u40E3ml\u803B\xE4\u40E4\u0100ci\u16C2\u16C8onin\xF4\u0272nt;\u6A11\u0800Nabcdefiklnoprsu\u16ED\u16F1\u1730\u173C\u1743\u1748\u1778\u177D\u17E0\u17E6\u1839\u1850\u170D\u193D\u1948\u1970ot;\u6AED\u0100cr\u16F6\u171Ek\u0200ceps\u1700\u1705\u170D\u1713ong;\u624Cpsilon;\u43F6rime;\u6035im\u0100;e\u171A\u171B\u623Dq;\u62CD\u0176\u1722\u1726ee;\u62BDed\u0100;g\u172C\u172D\u6305e\xBB\u172Drk\u0100;t\u135C\u1737brk;\u63B6\u0100oy\u1701\u1741;\u4431quo;\u601E\u0280cmprt\u1753\u175B\u1761\u1764\u1768aus\u0100;e\u010A\u0109ptyv;\u69B0s\xE9\u170Cno\xF5\u0113\u0180ahw\u176F\u1771\u1773;\u43B2;\u6136een;\u626Cr;\uC000\u{1D51F}g\u0380costuvw\u178D\u179D\u17B3\u17C1\u17D5\u17DB\u17DE\u0180aiu\u1794\u1796\u179A\xF0\u0760rc;\u65EFp\xBB\u1371\u0180dpt\u17A4\u17A8\u17ADot;\u6A00lus;\u6A01imes;\u6A02\u0271\u17B9\0\0\u17BEcup;\u6A06ar;\u6605riangle\u0100du\u17CD\u17D2own;\u65BDp;\u65B3plus;\u6A04e\xE5\u1444\xE5\u14ADarow;\u690D\u0180ako\u17ED\u1826\u1835\u0100cn\u17F2\u1823k\u0180lst\u17FA\u05AB\u1802ozenge;\u69EBriangle\u0200;dlr\u1812\u1813\u1818\u181D\u65B4own;\u65BEeft;\u65C2ight;\u65B8k;\u6423\u01B1\u182B\0\u1833\u01B2\u182F\0\u1831;\u6592;\u65914;\u6593ck;\u6588\u0100eo\u183E\u184D\u0100;q\u1843\u1846\uC000=\u20E5uiv;\uC000\u2261\u20E5t;\u6310\u0200ptwx\u1859\u185E\u1867\u186Cf;\uC000\u{1D553}\u0100;t\u13CB\u1863om\xBB\u13CCtie;\u62C8\u0600DHUVbdhmptuv\u1885\u1896\u18AA\u18BB\u18D7\u18DB\u18EC\u18FF\u1905\u190A\u1910\u1921\u0200LRlr\u188E\u1890\u1892\u1894;\u6557;\u6554;\u6556;\u6553\u0280;DUdu\u18A1\u18A2\u18A4\u18A6\u18A8\u6550;\u6566;\u6569;\u6564;\u6567\u0200LRlr\u18B3\u18B5\u18B7\u18B9;\u655D;\u655A;\u655C;\u6559\u0380;HLRhlr\u18CA\u18CB\u18CD\u18CF\u18D1\u18D3\u18D5\u6551;\u656C;\u6563;\u6560;\u656B;\u6562;\u655Fox;\u69C9\u0200LRlr\u18E4\u18E6\u18E8\u18EA;\u6555;\u6552;\u6510;\u650C\u0280;DUdu\u06BD\u18F7\u18F9\u18FB\u18FD;\u6565;\u6568;\u652C;\u6534inus;\u629Flus;\u629Eimes;\u62A0\u0200LRlr\u1919\u191B\u191D\u191F;\u655B;\u6558;\u6518;\u6514\u0380;HLRhlr\u1930\u1931\u1933\u1935\u1937\u1939\u193B\u6502;\u656A;\u6561;\u655E;\u653C;\u6524;\u651C\u0100ev\u0123\u1942bar\u803B\xA6\u40A6\u0200ceio\u1951\u1956\u195A\u1960r;\uC000\u{1D4B7}mi;\u604Fm\u0100;e\u171A\u171Cl\u0180;bh\u1968\u1969\u196B\u405C;\u69C5sub;\u67C8\u016C\u1974\u197El\u0100;e\u1979\u197A\u6022t\xBB\u197Ap\u0180;Ee\u012F\u1985\u1987;\u6AAE\u0100;q\u06DC\u06DB\u0CE1\u19A7\0\u19E8\u1A11\u1A15\u1A32\0\u1A37\u1A50\0\0\u1AB4\0\0\u1AC1\0\0\u1B21\u1B2E\u1B4D\u1B52\0\u1BFD\0\u1C0C\u0180cpr\u19AD\u19B2\u19DDute;\u4107\u0300;abcds\u19BF\u19C0\u19C4\u19CA\u19D5\u19D9\u6229nd;\u6A44rcup;\u6A49\u0100au\u19CF\u19D2p;\u6A4Bp;\u6A47ot;\u6A40;\uC000\u2229\uFE00\u0100eo\u19E2\u19E5t;\u6041\xEE\u0693\u0200aeiu\u19F0\u19FB\u1A01\u1A05\u01F0\u19F5\0\u19F8s;\u6A4Don;\u410Ddil\u803B\xE7\u40E7rc;\u4109ps\u0100;s\u1A0C\u1A0D\u6A4Cm;\u6A50ot;\u410B\u0180dmn\u1A1B\u1A20\u1A26il\u80BB\xB8\u01ADptyv;\u69B2t\u8100\xA2;e\u1A2D\u1A2E\u40A2r\xE4\u01B2r;\uC000\u{1D520}\u0180cei\u1A3D\u1A40\u1A4Dy;\u4447ck\u0100;m\u1A47\u1A48\u6713ark\xBB\u1A48;\u43C7r\u0380;Ecefms\u1A5F\u1A60\u1A62\u1A6B\u1AA4\u1AAA\u1AAE\u65CB;\u69C3\u0180;el\u1A69\u1A6A\u1A6D\u42C6q;\u6257e\u0261\u1A74\0\0\u1A88rrow\u0100lr\u1A7C\u1A81eft;\u61BAight;\u61BB\u0280RSacd\u1A92\u1A94\u1A96\u1A9A\u1A9F\xBB\u0F47;\u64C8st;\u629Birc;\u629Aash;\u629Dnint;\u6A10id;\u6AEFcir;\u69C2ubs\u0100;u\u1ABB\u1ABC\u6663it\xBB\u1ABC\u02EC\u1AC7\u1AD4\u1AFA\0\u1B0Aon\u0100;e\u1ACD\u1ACE\u403A\u0100;q\xC7\xC6\u026D\u1AD9\0\0\u1AE2a\u0100;t\u1ADE\u1ADF\u402C;\u4040\u0180;fl\u1AE8\u1AE9\u1AEB\u6201\xEE\u1160e\u0100mx\u1AF1\u1AF6ent\xBB\u1AE9e\xF3\u024D\u01E7\u1AFE\0\u1B07\u0100;d\u12BB\u1B02ot;\u6A6Dn\xF4\u0246\u0180fry\u1B10\u1B14\u1B17;\uC000\u{1D554}o\xE4\u0254\u8100\xA9;s\u0155\u1B1Dr;\u6117\u0100ao\u1B25\u1B29rr;\u61B5ss;\u6717\u0100cu\u1B32\u1B37r;\uC000\u{1D4B8}\u0100bp\u1B3C\u1B44\u0100;e\u1B41\u1B42\u6ACF;\u6AD1\u0100;e\u1B49\u1B4A\u6AD0;\u6AD2dot;\u62EF\u0380delprvw\u1B60\u1B6C\u1B77\u1B82\u1BAC\u1BD4\u1BF9arr\u0100lr\u1B68\u1B6A;\u6938;\u6935\u0270\u1B72\0\0\u1B75r;\u62DEc;\u62DFarr\u0100;p\u1B7F\u1B80\u61B6;\u693D\u0300;bcdos\u1B8F\u1B90\u1B96\u1BA1\u1BA5\u1BA8\u622Arcap;\u6A48\u0100au\u1B9B\u1B9Ep;\u6A46p;\u6A4Aot;\u628Dr;\u6A45;\uC000\u222A\uFE00\u0200alrv\u1BB5\u1BBF\u1BDE\u1BE3rr\u0100;m\u1BBC\u1BBD\u61B7;\u693Cy\u0180evw\u1BC7\u1BD4\u1BD8q\u0270\u1BCE\0\0\u1BD2re\xE3\u1B73u\xE3\u1B75ee;\u62CEedge;\u62CFen\u803B\xA4\u40A4earrow\u0100lr\u1BEE\u1BF3eft\xBB\u1B80ight\xBB\u1BBDe\xE4\u1BDD\u0100ci\u1C01\u1C07onin\xF4\u01F7nt;\u6231lcty;\u632D\u0980AHabcdefhijlorstuwz\u1C38\u1C3B\u1C3F\u1C5D\u1C69\u1C75\u1C8A\u1C9E\u1CAC\u1CB7\u1CFB\u1CFF\u1D0D\u1D7B\u1D91\u1DAB\u1DBB\u1DC6\u1DCDr\xF2\u0381ar;\u6965\u0200glrs\u1C48\u1C4D\u1C52\u1C54ger;\u6020eth;\u6138\xF2\u1133h\u0100;v\u1C5A\u1C5B\u6010\xBB\u090A\u016B\u1C61\u1C67arow;\u690Fa\xE3\u0315\u0100ay\u1C6E\u1C73ron;\u410F;\u4434\u0180;ao\u0332\u1C7C\u1C84\u0100gr\u02BF\u1C81r;\u61CAtseq;\u6A77\u0180glm\u1C91\u1C94\u1C98\u803B\xB0\u40B0ta;\u43B4ptyv;\u69B1\u0100ir\u1CA3\u1CA8sht;\u697F;\uC000\u{1D521}ar\u0100lr\u1CB3\u1CB5\xBB\u08DC\xBB\u101E\u0280aegsv\u1CC2\u0378\u1CD6\u1CDC\u1CE0m\u0180;os\u0326\u1CCA\u1CD4nd\u0100;s\u0326\u1CD1uit;\u6666amma;\u43DDin;\u62F2\u0180;io\u1CE7\u1CE8\u1CF8\u40F7de\u8100\xF7;o\u1CE7\u1CF0ntimes;\u62C7n\xF8\u1CF7cy;\u4452c\u026F\u1D06\0\0\u1D0Arn;\u631Eop;\u630D\u0280lptuw\u1D18\u1D1D\u1D22\u1D49\u1D55lar;\u4024f;\uC000\u{1D555}\u0280;emps\u030B\u1D2D\u1D37\u1D3D\u1D42q\u0100;d\u0352\u1D33ot;\u6251inus;\u6238lus;\u6214quare;\u62A1blebarwedg\xE5\xFAn\u0180adh\u112E\u1D5D\u1D67ownarrow\xF3\u1C83arpoon\u0100lr\u1D72\u1D76ef\xF4\u1CB4igh\xF4\u1CB6\u0162\u1D7F\u1D85karo\xF7\u0F42\u026F\u1D8A\0\0\u1D8Ern;\u631Fop;\u630C\u0180cot\u1D98\u1DA3\u1DA6\u0100ry\u1D9D\u1DA1;\uC000\u{1D4B9};\u4455l;\u69F6rok;\u4111\u0100dr\u1DB0\u1DB4ot;\u62F1i\u0100;f\u1DBA\u1816\u65BF\u0100ah\u1DC0\u1DC3r\xF2\u0429a\xF2\u0FA6angle;\u69A6\u0100ci\u1DD2\u1DD5y;\u445Fgrarr;\u67FF\u0900Dacdefglmnopqrstux\u1E01\u1E09\u1E19\u1E38\u0578\u1E3C\u1E49\u1E61\u1E7E\u1EA5\u1EAF\u1EBD\u1EE1\u1F2A\u1F37\u1F44\u1F4E\u1F5A\u0100Do\u1E06\u1D34o\xF4\u1C89\u0100cs\u1E0E\u1E14ute\u803B\xE9\u40E9ter;\u6A6E\u0200aioy\u1E22\u1E27\u1E31\u1E36ron;\u411Br\u0100;c\u1E2D\u1E2E\u6256\u803B\xEA\u40EAlon;\u6255;\u444Dot;\u4117\u0100Dr\u1E41\u1E45ot;\u6252;\uC000\u{1D522}\u0180;rs\u1E50\u1E51\u1E57\u6A9Aave\u803B\xE8\u40E8\u0100;d\u1E5C\u1E5D\u6A96ot;\u6A98\u0200;ils\u1E6A\u1E6B\u1E72\u1E74\u6A99nters;\u63E7;\u6113\u0100;d\u1E79\u1E7A\u6A95ot;\u6A97\u0180aps\u1E85\u1E89\u1E97cr;\u4113ty\u0180;sv\u1E92\u1E93\u1E95\u6205et\xBB\u1E93p\u01001;\u1E9D\u1EA4\u0133\u1EA1\u1EA3;\u6004;\u6005\u6003\u0100gs\u1EAA\u1EAC;\u414Bp;\u6002\u0100gp\u1EB4\u1EB8on;\u4119f;\uC000\u{1D556}\u0180als\u1EC4\u1ECE\u1ED2r\u0100;s\u1ECA\u1ECB\u62D5l;\u69E3us;\u6A71i\u0180;lv\u1EDA\u1EDB\u1EDF\u43B5on\xBB\u1EDB;\u43F5\u0200csuv\u1EEA\u1EF3\u1F0B\u1F23\u0100io\u1EEF\u1E31rc\xBB\u1E2E\u0269\u1EF9\0\0\u1EFB\xED\u0548ant\u0100gl\u1F02\u1F06tr\xBB\u1E5Dess\xBB\u1E7A\u0180aei\u1F12\u1F16\u1F1Als;\u403Dst;\u625Fv\u0100;D\u0235\u1F20D;\u6A78parsl;\u69E5\u0100Da\u1F2F\u1F33ot;\u6253rr;\u6971\u0180cdi\u1F3E\u1F41\u1EF8r;\u612Fo\xF4\u0352\u0100ah\u1F49\u1F4B;\u43B7\u803B\xF0\u40F0\u0100mr\u1F53\u1F57l\u803B\xEB\u40EBo;\u60AC\u0180cip\u1F61\u1F64\u1F67l;\u4021s\xF4\u056E\u0100eo\u1F6C\u1F74ctatio\xEE\u0559nential\xE5\u0579\u09E1\u1F92\0\u1F9E\0\u1FA1\u1FA7\0\0\u1FC6\u1FCC\0\u1FD3\0\u1FE6\u1FEA\u2000\0\u2008\u205Allingdotse\xF1\u1E44y;\u4444male;\u6640\u0180ilr\u1FAD\u1FB3\u1FC1lig;\u8000\uFB03\u0269\u1FB9\0\0\u1FBDg;\u8000\uFB00ig;\u8000\uFB04;\uC000\u{1D523}lig;\u8000\uFB01lig;\uC000fj\u0180alt\u1FD9\u1FDC\u1FE1t;\u666Dig;\u8000\uFB02ns;\u65B1of;\u4192\u01F0\u1FEE\0\u1FF3f;\uC000\u{1D557}\u0100ak\u05BF\u1FF7\u0100;v\u1FFC\u1FFD\u62D4;\u6AD9artint;\u6A0D\u0100ao\u200C\u2055\u0100cs\u2011\u2052\u03B1\u201A\u2030\u2038\u2045\u2048\0\u2050\u03B2\u2022\u2025\u2027\u202A\u202C\0\u202E\u803B\xBD\u40BD;\u6153\u803B\xBC\u40BC;\u6155;\u6159;\u615B\u01B3\u2034\0\u2036;\u6154;\u6156\u02B4\u203E\u2041\0\0\u2043\u803B\xBE\u40BE;\u6157;\u615C5;\u6158\u01B6\u204C\0\u204E;\u615A;\u615D8;\u615El;\u6044wn;\u6322cr;\uC000\u{1D4BB}\u0880Eabcdefgijlnorstv\u2082\u2089\u209F\u20A5\u20B0\u20B4\u20F0\u20F5\u20FA\u20FF\u2103\u2112\u2138\u0317\u213E\u2152\u219E\u0100;l\u064D\u2087;\u6A8C\u0180cmp\u2090\u2095\u209Dute;\u41F5ma\u0100;d\u209C\u1CDA\u43B3;\u6A86reve;\u411F\u0100iy\u20AA\u20AErc;\u411D;\u4433ot;\u4121\u0200;lqs\u063E\u0642\u20BD\u20C9\u0180;qs\u063E\u064C\u20C4lan\xF4\u0665\u0200;cdl\u0665\u20D2\u20D5\u20E5c;\u6AA9ot\u0100;o\u20DC\u20DD\u6A80\u0100;l\u20E2\u20E3\u6A82;\u6A84\u0100;e\u20EA\u20ED\uC000\u22DB\uFE00s;\u6A94r;\uC000\u{1D524}\u0100;g\u0673\u061Bmel;\u6137cy;\u4453\u0200;Eaj\u065A\u210C\u210E\u2110;\u6A92;\u6AA5;\u6AA4\u0200Eaes\u211B\u211D\u2129\u2134;\u6269p\u0100;p\u2123\u2124\u6A8Arox\xBB\u2124\u0100;q\u212E\u212F\u6A88\u0100;q\u212E\u211Bim;\u62E7pf;\uC000\u{1D558}\u0100ci\u2143\u2146r;\u610Am\u0180;el\u066B\u214E\u2150;\u6A8E;\u6A90\u8300>;cdlqr\u05EE\u2160\u216A\u216E\u2173\u2179\u0100ci\u2165\u2167;\u6AA7r;\u6A7Aot;\u62D7Par;\u6995uest;\u6A7C\u0280adels\u2184\u216A\u2190\u0656\u219B\u01F0\u2189\0\u218Epro\xF8\u209Er;\u6978q\u0100lq\u063F\u2196les\xF3\u2088i\xED\u066B\u0100en\u21A3\u21ADrtneqq;\uC000\u2269\uFE00\xC5\u21AA\u0500Aabcefkosy\u21C4\u21C7\u21F1\u21F5\u21FA\u2218\u221D\u222F\u2268\u227Dr\xF2\u03A0\u0200ilmr\u21D0\u21D4\u21D7\u21DBrs\xF0\u1484f\xBB\u2024il\xF4\u06A9\u0100dr\u21E0\u21E4cy;\u444A\u0180;cw\u08F4\u21EB\u21EFir;\u6948;\u61ADar;\u610Firc;\u4125\u0180alr\u2201\u220E\u2213rts\u0100;u\u2209\u220A\u6665it\xBB\u220Alip;\u6026con;\u62B9r;\uC000\u{1D525}s\u0100ew\u2223\u2229arow;\u6925arow;\u6926\u0280amopr\u223A\u223E\u2243\u225E\u2263rr;\u61FFtht;\u623Bk\u0100lr\u2249\u2253eftarrow;\u61A9ightarrow;\u61AAf;\uC000\u{1D559}bar;\u6015\u0180clt\u226F\u2274\u2278r;\uC000\u{1D4BD}as\xE8\u21F4rok;\u4127\u0100bp\u2282\u2287ull;\u6043hen\xBB\u1C5B\u0AE1\u22A3\0\u22AA\0\u22B8\u22C5\u22CE\0\u22D5\u22F3\0\0\u22F8\u2322\u2367\u2362\u237F\0\u2386\u23AA\u23B4cute\u803B\xED\u40ED\u0180;iy\u0771\u22B0\u22B5rc\u803B\xEE\u40EE;\u4438\u0100cx\u22BC\u22BFy;\u4435cl\u803B\xA1\u40A1\u0100fr\u039F\u22C9;\uC000\u{1D526}rave\u803B\xEC\u40EC\u0200;ino\u073E\u22DD\u22E9\u22EE\u0100in\u22E2\u22E6nt;\u6A0Ct;\u622Dfin;\u69DCta;\u6129lig;\u4133\u0180aop\u22FE\u231A\u231D\u0180cgt\u2305\u2308\u2317r;\u412B\u0180elp\u071F\u230F\u2313in\xE5\u078Ear\xF4\u0720h;\u4131f;\u62B7ed;\u41B5\u0280;cfot\u04F4\u232C\u2331\u233D\u2341are;\u6105in\u0100;t\u2338\u2339\u621Eie;\u69DDdo\xF4\u2319\u0280;celp\u0757\u234C\u2350\u235B\u2361al;\u62BA\u0100gr\u2355\u2359er\xF3\u1563\xE3\u234Darhk;\u6A17rod;\u6A3C\u0200cgpt\u236F\u2372\u2376\u237By;\u4451on;\u412Ff;\uC000\u{1D55A}a;\u43B9uest\u803B\xBF\u40BF\u0100ci\u238A\u238Fr;\uC000\u{1D4BE}n\u0280;Edsv\u04F4\u239B\u239D\u23A1\u04F3;\u62F9ot;\u62F5\u0100;v\u23A6\u23A7\u62F4;\u62F3\u0100;i\u0777\u23AElde;\u4129\u01EB\u23B8\0\u23BCcy;\u4456l\u803B\xEF\u40EF\u0300cfmosu\u23CC\u23D7\u23DC\u23E1\u23E7\u23F5\u0100iy\u23D1\u23D5rc;\u4135;\u4439r;\uC000\u{1D527}ath;\u4237pf;\uC000\u{1D55B}\u01E3\u23EC\0\u23F1r;\uC000\u{1D4BF}rcy;\u4458kcy;\u4454\u0400acfghjos\u240B\u2416\u2422\u2427\u242D\u2431\u2435\u243Bppa\u0100;v\u2413\u2414\u43BA;\u43F0\u0100ey\u241B\u2420dil;\u4137;\u443Ar;\uC000\u{1D528}reen;\u4138cy;\u4445cy;\u445Cpf;\uC000\u{1D55C}cr;\uC000\u{1D4C0}\u0B80ABEHabcdefghjlmnoprstuv\u2470\u2481\u2486\u248D\u2491\u250E\u253D\u255A\u2580\u264E\u265E\u2665\u2679\u267D\u269A\u26B2\u26D8\u275D\u2768\u278B\u27C0\u2801\u2812\u0180art\u2477\u247A\u247Cr\xF2\u09C6\xF2\u0395ail;\u691Barr;\u690E\u0100;g\u0994\u248B;\u6A8Bar;\u6962\u0963\u24A5\0\u24AA\0\u24B1\0\0\0\0\0\u24B5\u24BA\0\u24C6\u24C8\u24CD\0\u24F9ute;\u413Amptyv;\u69B4ra\xEE\u084Cbda;\u43BBg\u0180;dl\u088E\u24C1\u24C3;\u6991\xE5\u088E;\u6A85uo\u803B\xAB\u40ABr\u0400;bfhlpst\u0899\u24DE\u24E6\u24E9\u24EB\u24EE\u24F1\u24F5\u0100;f\u089D\u24E3s;\u691Fs;\u691D\xEB\u2252p;\u61ABl;\u6939im;\u6973l;\u61A2\u0180;ae\u24FF\u2500\u2504\u6AABil;\u6919\u0100;s\u2509\u250A\u6AAD;\uC000\u2AAD\uFE00\u0180abr\u2515\u2519\u251Drr;\u690Crk;\u6772\u0100ak\u2522\u252Cc\u0100ek\u2528\u252A;\u407B;\u405B\u0100es\u2531\u2533;\u698Bl\u0100du\u2539\u253B;\u698F;\u698D\u0200aeuy\u2546\u254B\u2556\u2558ron;\u413E\u0100di\u2550\u2554il;\u413C\xEC\u08B0\xE2\u2529;\u443B\u0200cqrs\u2563\u2566\u256D\u257Da;\u6936uo\u0100;r\u0E19\u1746\u0100du\u2572\u2577har;\u6967shar;\u694Bh;\u61B2\u0280;fgqs\u258B\u258C\u0989\u25F3\u25FF\u6264t\u0280ahlrt\u2598\u25A4\u25B7\u25C2\u25E8rrow\u0100;t\u0899\u25A1a\xE9\u24F6arpoon\u0100du\u25AF\u25B4own\xBB\u045Ap\xBB\u0966eftarrows;\u61C7ight\u0180ahs\u25CD\u25D6\u25DErrow\u0100;s\u08F4\u08A7arpoon\xF3\u0F98quigarro\xF7\u21F0hreetimes;\u62CB\u0180;qs\u258B\u0993\u25FAlan\xF4\u09AC\u0280;cdgs\u09AC\u260A\u260D\u261D\u2628c;\u6AA8ot\u0100;o\u2614\u2615\u6A7F\u0100;r\u261A\u261B\u6A81;\u6A83\u0100;e\u2622\u2625\uC000\u22DA\uFE00s;\u6A93\u0280adegs\u2633\u2639\u263D\u2649\u264Bppro\xF8\u24C6ot;\u62D6q\u0100gq\u2643\u2645\xF4\u0989gt\xF2\u248C\xF4\u099Bi\xED\u09B2\u0180ilr\u2655\u08E1\u265Asht;\u697C;\uC000\u{1D529}\u0100;E\u099C\u2663;\u6A91\u0161\u2669\u2676r\u0100du\u25B2\u266E\u0100;l\u0965\u2673;\u696Alk;\u6584cy;\u4459\u0280;acht\u0A48\u2688\u268B\u2691\u2696r\xF2\u25C1orne\xF2\u1D08ard;\u696Bri;\u65FA\u0100io\u269F\u26A4dot;\u4140ust\u0100;a\u26AC\u26AD\u63B0che\xBB\u26AD\u0200Eaes\u26BB\u26BD\u26C9\u26D4;\u6268p\u0100;p\u26C3\u26C4\u6A89rox\xBB\u26C4\u0100;q\u26CE\u26CF\u6A87\u0100;q\u26CE\u26BBim;\u62E6\u0400abnoptwz\u26E9\u26F4\u26F7\u271A\u272F\u2741\u2747\u2750\u0100nr\u26EE\u26F1g;\u67ECr;\u61FDr\xEB\u08C1g\u0180lmr\u26FF\u270D\u2714eft\u0100ar\u09E6\u2707ight\xE1\u09F2apsto;\u67FCight\xE1\u09FDparrow\u0100lr\u2725\u2729ef\xF4\u24EDight;\u61AC\u0180afl\u2736\u2739\u273Dr;\u6985;\uC000\u{1D55D}us;\u6A2Dimes;\u6A34\u0161\u274B\u274Fst;\u6217\xE1\u134E\u0180;ef\u2757\u2758\u1800\u65CAnge\xBB\u2758ar\u0100;l\u2764\u2765\u4028t;\u6993\u0280achmt\u2773\u2776\u277C\u2785\u2787r\xF2\u08A8orne\xF2\u1D8Car\u0100;d\u0F98\u2783;\u696D;\u600Eri;\u62BF\u0300achiqt\u2798\u279D\u0A40\u27A2\u27AE\u27BBquo;\u6039r;\uC000\u{1D4C1}m\u0180;eg\u09B2\u27AA\u27AC;\u6A8D;\u6A8F\u0100bu\u252A\u27B3o\u0100;r\u0E1F\u27B9;\u601Arok;\u4142\u8400<;cdhilqr\u082B\u27D2\u2639\u27DC\u27E0\u27E5\u27EA\u27F0\u0100ci\u27D7\u27D9;\u6AA6r;\u6A79re\xE5\u25F2mes;\u62C9arr;\u6976uest;\u6A7B\u0100Pi\u27F5\u27F9ar;\u6996\u0180;ef\u2800\u092D\u181B\u65C3r\u0100du\u2807\u280Dshar;\u694Ahar;\u6966\u0100en\u2817\u2821rtneqq;\uC000\u2268\uFE00\xC5\u281E\u0700Dacdefhilnopsu\u2840\u2845\u2882\u288E\u2893\u28A0\u28A5\u28A8\u28DA\u28E2\u28E4\u0A83\u28F3\u2902Dot;\u623A\u0200clpr\u284E\u2852\u2863\u287Dr\u803B\xAF\u40AF\u0100et\u2857\u2859;\u6642\u0100;e\u285E\u285F\u6720se\xBB\u285F\u0100;s\u103B\u2868to\u0200;dlu\u103B\u2873\u2877\u287Bow\xEE\u048Cef\xF4\u090F\xF0\u13D1ker;\u65AE\u0100oy\u2887\u288Cmma;\u6A29;\u443Cash;\u6014asuredangle\xBB\u1626r;\uC000\u{1D52A}o;\u6127\u0180cdn\u28AF\u28B4\u28C9ro\u803B\xB5\u40B5\u0200;acd\u1464\u28BD\u28C0\u28C4s\xF4\u16A7ir;\u6AF0ot\u80BB\xB7\u01B5us\u0180;bd\u28D2\u1903\u28D3\u6212\u0100;u\u1D3C\u28D8;\u6A2A\u0163\u28DE\u28E1p;\u6ADB\xF2\u2212\xF0\u0A81\u0100dp\u28E9\u28EEels;\u62A7f;\uC000\u{1D55E}\u0100ct\u28F8\u28FDr;\uC000\u{1D4C2}pos\xBB\u159D\u0180;lm\u2909\u290A\u290D\u43BCtimap;\u62B8\u0C00GLRVabcdefghijlmoprstuvw\u2942\u2953\u297E\u2989\u2998\u29DA\u29E9\u2A15\u2A1A\u2A58\u2A5D\u2A83\u2A95\u2AA4\u2AA8\u2B04\u2B07\u2B44\u2B7F\u2BAE\u2C34\u2C67\u2C7C\u2CE9\u0100gt\u2947\u294B;\uC000\u22D9\u0338\u0100;v\u2950\u0BCF\uC000\u226B\u20D2\u0180elt\u295A\u2972\u2976ft\u0100ar\u2961\u2967rrow;\u61CDightarrow;\u61CE;\uC000\u22D8\u0338\u0100;v\u297B\u0C47\uC000\u226A\u20D2ightarrow;\u61CF\u0100Dd\u298E\u2993ash;\u62AFash;\u62AE\u0280bcnpt\u29A3\u29A7\u29AC\u29B1\u29CCla\xBB\u02DEute;\u4144g;\uC000\u2220\u20D2\u0280;Eiop\u0D84\u29BC\u29C0\u29C5\u29C8;\uC000\u2A70\u0338d;\uC000\u224B\u0338s;\u4149ro\xF8\u0D84ur\u0100;a\u29D3\u29D4\u666El\u0100;s\u29D3\u0B38\u01F3\u29DF\0\u29E3p\u80BB\xA0\u0B37mp\u0100;e\u0BF9\u0C00\u0280aeouy\u29F4\u29FE\u2A03\u2A10\u2A13\u01F0\u29F9\0\u29FB;\u6A43on;\u4148dil;\u4146ng\u0100;d\u0D7E\u2A0Aot;\uC000\u2A6D\u0338p;\u6A42;\u443Dash;\u6013\u0380;Aadqsx\u0B92\u2A29\u2A2D\u2A3B\u2A41\u2A45\u2A50rr;\u61D7r\u0100hr\u2A33\u2A36k;\u6924\u0100;o\u13F2\u13F0ot;\uC000\u2250\u0338ui\xF6\u0B63\u0100ei\u2A4A\u2A4Ear;\u6928\xED\u0B98ist\u0100;s\u0BA0\u0B9Fr;\uC000\u{1D52B}\u0200Eest\u0BC5\u2A66\u2A79\u2A7C\u0180;qs\u0BBC\u2A6D\u0BE1\u0180;qs\u0BBC\u0BC5\u2A74lan\xF4\u0BE2i\xED\u0BEA\u0100;r\u0BB6\u2A81\xBB\u0BB7\u0180Aap\u2A8A\u2A8D\u2A91r\xF2\u2971rr;\u61AEar;\u6AF2\u0180;sv\u0F8D\u2A9C\u0F8C\u0100;d\u2AA1\u2AA2\u62FC;\u62FAcy;\u445A\u0380AEadest\u2AB7\u2ABA\u2ABE\u2AC2\u2AC5\u2AF6\u2AF9r\xF2\u2966;\uC000\u2266\u0338rr;\u619Ar;\u6025\u0200;fqs\u0C3B\u2ACE\u2AE3\u2AEFt\u0100ar\u2AD4\u2AD9rro\xF7\u2AC1ightarro\xF7\u2A90\u0180;qs\u0C3B\u2ABA\u2AEAlan\xF4\u0C55\u0100;s\u0C55\u2AF4\xBB\u0C36i\xED\u0C5D\u0100;r\u0C35\u2AFEi\u0100;e\u0C1A\u0C25i\xE4\u0D90\u0100pt\u2B0C\u2B11f;\uC000\u{1D55F}\u8180\xAC;in\u2B19\u2B1A\u2B36\u40ACn\u0200;Edv\u0B89\u2B24\u2B28\u2B2E;\uC000\u22F9\u0338ot;\uC000\u22F5\u0338\u01E1\u0B89\u2B33\u2B35;\u62F7;\u62F6i\u0100;v\u0CB8\u2B3C\u01E1\u0CB8\u2B41\u2B43;\u62FE;\u62FD\u0180aor\u2B4B\u2B63\u2B69r\u0200;ast\u0B7B\u2B55\u2B5A\u2B5Flle\xEC\u0B7Bl;\uC000\u2AFD\u20E5;\uC000\u2202\u0338lint;\u6A14\u0180;ce\u0C92\u2B70\u2B73u\xE5\u0CA5\u0100;c\u0C98\u2B78\u0100;e\u0C92\u2B7D\xF1\u0C98\u0200Aait\u2B88\u2B8B\u2B9D\u2BA7r\xF2\u2988rr\u0180;cw\u2B94\u2B95\u2B99\u619B;\uC000\u2933\u0338;\uC000\u219D\u0338ghtarrow\xBB\u2B95ri\u0100;e\u0CCB\u0CD6\u0380chimpqu\u2BBD\u2BCD\u2BD9\u2B04\u0B78\u2BE4\u2BEF\u0200;cer\u0D32\u2BC6\u0D37\u2BC9u\xE5\u0D45;\uC000\u{1D4C3}ort\u026D\u2B05\0\0\u2BD6ar\xE1\u2B56m\u0100;e\u0D6E\u2BDF\u0100;q\u0D74\u0D73su\u0100bp\u2BEB\u2BED\xE5\u0CF8\xE5\u0D0B\u0180bcp\u2BF6\u2C11\u2C19\u0200;Ees\u2BFF\u2C00\u0D22\u2C04\u6284;\uC000\u2AC5\u0338et\u0100;e\u0D1B\u2C0Bq\u0100;q\u0D23\u2C00c\u0100;e\u0D32\u2C17\xF1\u0D38\u0200;Ees\u2C22\u2C23\u0D5F\u2C27\u6285;\uC000\u2AC6\u0338et\u0100;e\u0D58\u2C2Eq\u0100;q\u0D60\u2C23\u0200gilr\u2C3D\u2C3F\u2C45\u2C47\xEC\u0BD7lde\u803B\xF1\u40F1\xE7\u0C43iangle\u0100lr\u2C52\u2C5Ceft\u0100;e\u0C1A\u2C5A\xF1\u0C26ight\u0100;e\u0CCB\u2C65\xF1\u0CD7\u0100;m\u2C6C\u2C6D\u43BD\u0180;es\u2C74\u2C75\u2C79\u4023ro;\u6116p;\u6007\u0480DHadgilrs\u2C8F\u2C94\u2C99\u2C9E\u2CA3\u2CB0\u2CB6\u2CD3\u2CE3ash;\u62ADarr;\u6904p;\uC000\u224D\u20D2ash;\u62AC\u0100et\u2CA8\u2CAC;\uC000\u2265\u20D2;\uC000>\u20D2nfin;\u69DE\u0180Aet\u2CBD\u2CC1\u2CC5rr;\u6902;\uC000\u2264\u20D2\u0100;r\u2CCA\u2CCD\uC000<\u20D2ie;\uC000\u22B4\u20D2\u0100At\u2CD8\u2CDCrr;\u6903rie;\uC000\u22B5\u20D2im;\uC000\u223C\u20D2\u0180Aan\u2CF0\u2CF4\u2D02rr;\u61D6r\u0100hr\u2CFA\u2CFDk;\u6923\u0100;o\u13E7\u13E5ear;\u6927\u1253\u1A95\0\0\0\0\0\0\0\0\0\0\0\0\0\u2D2D\0\u2D38\u2D48\u2D60\u2D65\u2D72\u2D84\u1B07\0\0\u2D8D\u2DAB\0\u2DC8\u2DCE\0\u2DDC\u2E19\u2E2B\u2E3E\u2E43\u0100cs\u2D31\u1A97ute\u803B\xF3\u40F3\u0100iy\u2D3C\u2D45r\u0100;c\u1A9E\u2D42\u803B\xF4\u40F4;\u443E\u0280abios\u1AA0\u2D52\u2D57\u01C8\u2D5Alac;\u4151v;\u6A38old;\u69BClig;\u4153\u0100cr\u2D69\u2D6Dir;\u69BF;\uC000\u{1D52C}\u036F\u2D79\0\0\u2D7C\0\u2D82n;\u42DBave\u803B\xF2\u40F2;\u69C1\u0100bm\u2D88\u0DF4ar;\u69B5\u0200acit\u2D95\u2D98\u2DA5\u2DA8r\xF2\u1A80\u0100ir\u2D9D\u2DA0r;\u69BEoss;\u69BBn\xE5\u0E52;\u69C0\u0180aei\u2DB1\u2DB5\u2DB9cr;\u414Dga;\u43C9\u0180cdn\u2DC0\u2DC5\u01CDron;\u43BF;\u69B6pf;\uC000\u{1D560}\u0180ael\u2DD4\u2DD7\u01D2r;\u69B7rp;\u69B9\u0380;adiosv\u2DEA\u2DEB\u2DEE\u2E08\u2E0D\u2E10\u2E16\u6228r\xF2\u1A86\u0200;efm\u2DF7\u2DF8\u2E02\u2E05\u6A5Dr\u0100;o\u2DFE\u2DFF\u6134f\xBB\u2DFF\u803B\xAA\u40AA\u803B\xBA\u40BAgof;\u62B6r;\u6A56lope;\u6A57;\u6A5B\u0180clo\u2E1F\u2E21\u2E27\xF2\u2E01ash\u803B\xF8\u40F8l;\u6298i\u016C\u2E2F\u2E34de\u803B\xF5\u40F5es\u0100;a\u01DB\u2E3As;\u6A36ml\u803B\xF6\u40F6bar;\u633D\u0AE1\u2E5E\0\u2E7D\0\u2E80\u2E9D\0\u2EA2\u2EB9\0\0\u2ECB\u0E9C\0\u2F13\0\0\u2F2B\u2FBC\0\u2FC8r\u0200;ast\u0403\u2E67\u2E72\u0E85\u8100\xB6;l\u2E6D\u2E6E\u40B6le\xEC\u0403\u0269\u2E78\0\0\u2E7Bm;\u6AF3;\u6AFDy;\u443Fr\u0280cimpt\u2E8B\u2E8F\u2E93\u1865\u2E97nt;\u4025od;\u402Eil;\u6030enk;\u6031r;\uC000\u{1D52D}\u0180imo\u2EA8\u2EB0\u2EB4\u0100;v\u2EAD\u2EAE\u43C6;\u43D5ma\xF4\u0A76ne;\u660E\u0180;tv\u2EBF\u2EC0\u2EC8\u43C0chfork\xBB\u1FFD;\u43D6\u0100au\u2ECF\u2EDFn\u0100ck\u2ED5\u2EDDk\u0100;h\u21F4\u2EDB;\u610E\xF6\u21F4s\u0480;abcdemst\u2EF3\u2EF4\u1908\u2EF9\u2EFD\u2F04\u2F06\u2F0A\u2F0E\u402Bcir;\u6A23ir;\u6A22\u0100ou\u1D40\u2F02;\u6A25;\u6A72n\u80BB\xB1\u0E9Dim;\u6A26wo;\u6A27\u0180ipu\u2F19\u2F20\u2F25ntint;\u6A15f;\uC000\u{1D561}nd\u803B\xA3\u40A3\u0500;Eaceinosu\u0EC8\u2F3F\u2F41\u2F44\u2F47\u2F81\u2F89\u2F92\u2F7E\u2FB6;\u6AB3p;\u6AB7u\xE5\u0ED9\u0100;c\u0ECE\u2F4C\u0300;acens\u0EC8\u2F59\u2F5F\u2F66\u2F68\u2F7Eppro\xF8\u2F43urlye\xF1\u0ED9\xF1\u0ECE\u0180aes\u2F6F\u2F76\u2F7Approx;\u6AB9qq;\u6AB5im;\u62E8i\xED\u0EDFme\u0100;s\u2F88\u0EAE\u6032\u0180Eas\u2F78\u2F90\u2F7A\xF0\u2F75\u0180dfp\u0EEC\u2F99\u2FAF\u0180als\u2FA0\u2FA5\u2FAAlar;\u632Eine;\u6312urf;\u6313\u0100;t\u0EFB\u2FB4\xEF\u0EFBrel;\u62B0\u0100ci\u2FC0\u2FC5r;\uC000\u{1D4C5};\u43C8ncsp;\u6008\u0300fiopsu\u2FDA\u22E2\u2FDF\u2FE5\u2FEB\u2FF1r;\uC000\u{1D52E}pf;\uC000\u{1D562}rime;\u6057cr;\uC000\u{1D4C6}\u0180aeo\u2FF8\u3009\u3013t\u0100ei\u2FFE\u3005rnion\xF3\u06B0nt;\u6A16st\u0100;e\u3010\u3011\u403F\xF1\u1F19\xF4\u0F14\u0A80ABHabcdefhilmnoprstux\u3040\u3051\u3055\u3059\u30E0\u310E\u312B\u3147\u3162\u3172\u318E\u3206\u3215\u3224\u3229\u3258\u326E\u3272\u3290\u32B0\u32B7\u0180art\u3047\u304A\u304Cr\xF2\u10B3\xF2\u03DDail;\u691Car\xF2\u1C65ar;\u6964\u0380cdenqrt\u3068\u3075\u3078\u307F\u308F\u3094\u30CC\u0100eu\u306D\u3071;\uC000\u223D\u0331te;\u4155i\xE3\u116Emptyv;\u69B3g\u0200;del\u0FD1\u3089\u308B\u308D;\u6992;\u69A5\xE5\u0FD1uo\u803B\xBB\u40BBr\u0580;abcfhlpstw\u0FDC\u30AC\u30AF\u30B7\u30B9\u30BC\u30BE\u30C0\u30C3\u30C7\u30CAp;\u6975\u0100;f\u0FE0\u30B4s;\u6920;\u6933s;\u691E\xEB\u225D\xF0\u272El;\u6945im;\u6974l;\u61A3;\u619D\u0100ai\u30D1\u30D5il;\u691Ao\u0100;n\u30DB\u30DC\u6236al\xF3\u0F1E\u0180abr\u30E7\u30EA\u30EEr\xF2\u17E5rk;\u6773\u0100ak\u30F3\u30FDc\u0100ek\u30F9\u30FB;\u407D;\u405D\u0100es\u3102\u3104;\u698Cl\u0100du\u310A\u310C;\u698E;\u6990\u0200aeuy\u3117\u311C\u3127\u3129ron;\u4159\u0100di\u3121\u3125il;\u4157\xEC\u0FF2\xE2\u30FA;\u4440\u0200clqs\u3134\u3137\u313D\u3144a;\u6937dhar;\u6969uo\u0100;r\u020E\u020Dh;\u61B3\u0180acg\u314E\u315F\u0F44l\u0200;ips\u0F78\u3158\u315B\u109Cn\xE5\u10BBar\xF4\u0FA9t;\u65AD\u0180ilr\u3169\u1023\u316Esht;\u697D;\uC000\u{1D52F}\u0100ao\u3177\u3186r\u0100du\u317D\u317F\xBB\u047B\u0100;l\u1091\u3184;\u696C\u0100;v\u318B\u318C\u43C1;\u43F1\u0180gns\u3195\u31F9\u31FCht\u0300ahlrst\u31A4\u31B0\u31C2\u31D8\u31E4\u31EErrow\u0100;t\u0FDC\u31ADa\xE9\u30C8arpoon\u0100du\u31BB\u31BFow\xEE\u317Ep\xBB\u1092eft\u0100ah\u31CA\u31D0rrow\xF3\u0FEAarpoon\xF3\u0551ightarrows;\u61C9quigarro\xF7\u30CBhreetimes;\u62CCg;\u42DAingdotse\xF1\u1F32\u0180ahm\u320D\u3210\u3213r\xF2\u0FEAa\xF2\u0551;\u600Foust\u0100;a\u321E\u321F\u63B1che\xBB\u321Fmid;\u6AEE\u0200abpt\u3232\u323D\u3240\u3252\u0100nr\u3237\u323Ag;\u67EDr;\u61FEr\xEB\u1003\u0180afl\u3247\u324A\u324Er;\u6986;\uC000\u{1D563}us;\u6A2Eimes;\u6A35\u0100ap\u325D\u3267r\u0100;g\u3263\u3264\u4029t;\u6994olint;\u6A12ar\xF2\u31E3\u0200achq\u327B\u3280\u10BC\u3285quo;\u603Ar;\uC000\u{1D4C7}\u0100bu\u30FB\u328Ao\u0100;r\u0214\u0213\u0180hir\u3297\u329B\u32A0re\xE5\u31F8mes;\u62CAi\u0200;efl\u32AA\u1059\u1821\u32AB\u65B9tri;\u69CEluhar;\u6968;\u611E\u0D61\u32D5\u32DB\u32DF\u332C\u3338\u3371\0\u337A\u33A4\0\0\u33EC\u33F0\0\u3428\u3448\u345A\u34AD\u34B1\u34CA\u34F1\0\u3616\0\0\u3633cute;\u415Bqu\xEF\u27BA\u0500;Eaceinpsy\u11ED\u32F3\u32F5\u32FF\u3302\u330B\u330F\u331F\u3326\u3329;\u6AB4\u01F0\u32FA\0\u32FC;\u6AB8on;\u4161u\xE5\u11FE\u0100;d\u11F3\u3307il;\u415Frc;\u415D\u0180Eas\u3316\u3318\u331B;\u6AB6p;\u6ABAim;\u62E9olint;\u6A13i\xED\u1204;\u4441ot\u0180;be\u3334\u1D47\u3335\u62C5;\u6A66\u0380Aacmstx\u3346\u334A\u3357\u335B\u335E\u3363\u336Drr;\u61D8r\u0100hr\u3350\u3352\xEB\u2228\u0100;o\u0A36\u0A34t\u803B\xA7\u40A7i;\u403Bwar;\u6929m\u0100in\u3369\xF0nu\xF3\xF1t;\u6736r\u0100;o\u3376\u2055\uC000\u{1D530}\u0200acoy\u3382\u3386\u3391\u33A0rp;\u666F\u0100hy\u338B\u338Fcy;\u4449;\u4448rt\u026D\u3399\0\0\u339Ci\xE4\u1464ara\xEC\u2E6F\u803B\xAD\u40AD\u0100gm\u33A8\u33B4ma\u0180;fv\u33B1\u33B2\u33B2\u43C3;\u43C2\u0400;deglnpr\u12AB\u33C5\u33C9\u33CE\u33D6\u33DE\u33E1\u33E6ot;\u6A6A\u0100;q\u12B1\u12B0\u0100;E\u33D3\u33D4\u6A9E;\u6AA0\u0100;E\u33DB\u33DC\u6A9D;\u6A9Fe;\u6246lus;\u6A24arr;\u6972ar\xF2\u113D\u0200aeit\u33F8\u3408\u340F\u3417\u0100ls\u33FD\u3404lsetm\xE9\u336Ahp;\u6A33parsl;\u69E4\u0100dl\u1463\u3414e;\u6323\u0100;e\u341C\u341D\u6AAA\u0100;s\u3422\u3423\u6AAC;\uC000\u2AAC\uFE00\u0180flp\u342E\u3433\u3442tcy;\u444C\u0100;b\u3438\u3439\u402F\u0100;a\u343E\u343F\u69C4r;\u633Ff;\uC000\u{1D564}a\u0100dr\u344D\u0402es\u0100;u\u3454\u3455\u6660it\xBB\u3455\u0180csu\u3460\u3479\u349F\u0100au\u3465\u346Fp\u0100;s\u1188\u346B;\uC000\u2293\uFE00p\u0100;s\u11B4\u3475;\uC000\u2294\uFE00u\u0100bp\u347F\u348F\u0180;es\u1197\u119C\u3486et\u0100;e\u1197\u348D\xF1\u119D\u0180;es\u11A8\u11AD\u3496et\u0100;e\u11A8\u349D\xF1\u11AE\u0180;af\u117B\u34A6\u05B0r\u0165\u34AB\u05B1\xBB\u117Car\xF2\u1148\u0200cemt\u34B9\u34BE\u34C2\u34C5r;\uC000\u{1D4C8}tm\xEE\xF1i\xEC\u3415ar\xE6\u11BE\u0100ar\u34CE\u34D5r\u0100;f\u34D4\u17BF\u6606\u0100an\u34DA\u34EDight\u0100ep\u34E3\u34EApsilo\xEE\u1EE0h\xE9\u2EAFs\xBB\u2852\u0280bcmnp\u34FB\u355E\u1209\u358B\u358E\u0480;Edemnprs\u350E\u350F\u3511\u3515\u351E\u3523\u352C\u3531\u3536\u6282;\u6AC5ot;\u6ABD\u0100;d\u11DA\u351Aot;\u6AC3ult;\u6AC1\u0100Ee\u3528\u352A;\u6ACB;\u628Alus;\u6ABFarr;\u6979\u0180eiu\u353D\u3552\u3555t\u0180;en\u350E\u3545\u354Bq\u0100;q\u11DA\u350Feq\u0100;q\u352B\u3528m;\u6AC7\u0100bp\u355A\u355C;\u6AD5;\u6AD3c\u0300;acens\u11ED\u356C\u3572\u3579\u357B\u3326ppro\xF8\u32FAurlye\xF1\u11FE\xF1\u11F3\u0180aes\u3582\u3588\u331Bppro\xF8\u331Aq\xF1\u3317g;\u666A\u0680123;Edehlmnps\u35A9\u35AC\u35AF\u121C\u35B2\u35B4\u35C0\u35C9\u35D5\u35DA\u35DF\u35E8\u35ED\u803B\xB9\u40B9\u803B\xB2\u40B2\u803B\xB3\u40B3;\u6AC6\u0100os\u35B9\u35BCt;\u6ABEub;\u6AD8\u0100;d\u1222\u35C5ot;\u6AC4s\u0100ou\u35CF\u35D2l;\u67C9b;\u6AD7arr;\u697Bult;\u6AC2\u0100Ee\u35E4\u35E6;\u6ACC;\u628Blus;\u6AC0\u0180eiu\u35F4\u3609\u360Ct\u0180;en\u121C\u35FC\u3602q\u0100;q\u1222\u35B2eq\u0100;q\u35E7\u35E4m;\u6AC8\u0100bp\u3611\u3613;\u6AD4;\u6AD6\u0180Aan\u361C\u3620\u362Drr;\u61D9r\u0100hr\u3626\u3628\xEB\u222E\u0100;o\u0A2B\u0A29war;\u692Alig\u803B\xDF\u40DF\u0BE1\u3651\u365D\u3660\u12CE\u3673\u3679\0\u367E\u36C2\0\0\0\0\0\u36DB\u3703\0\u3709\u376C\0\0\0\u3787\u0272\u3656\0\0\u365Bget;\u6316;\u43C4r\xEB\u0E5F\u0180aey\u3666\u366B\u3670ron;\u4165dil;\u4163;\u4442lrec;\u6315r;\uC000\u{1D531}\u0200eiko\u3686\u369D\u36B5\u36BC\u01F2\u368B\0\u3691e\u01004f\u1284\u1281a\u0180;sv\u3698\u3699\u369B\u43B8ym;\u43D1\u0100cn\u36A2\u36B2k\u0100as\u36A8\u36AEppro\xF8\u12C1im\xBB\u12ACs\xF0\u129E\u0100as\u36BA\u36AE\xF0\u12C1rn\u803B\xFE\u40FE\u01EC\u031F\u36C6\u22E7es\u8180\xD7;bd\u36CF\u36D0\u36D8\u40D7\u0100;a\u190F\u36D5r;\u6A31;\u6A30\u0180eps\u36E1\u36E3\u3700\xE1\u2A4D\u0200;bcf\u0486\u36EC\u36F0\u36F4ot;\u6336ir;\u6AF1\u0100;o\u36F9\u36FC\uC000\u{1D565}rk;\u6ADA\xE1\u3362rime;\u6034\u0180aip\u370F\u3712\u3764d\xE5\u1248\u0380adempst\u3721\u374D\u3740\u3751\u3757\u375C\u375Fngle\u0280;dlqr\u3730\u3731\u3736\u3740\u3742\u65B5own\xBB\u1DBBeft\u0100;e\u2800\u373E\xF1\u092E;\u625Cight\u0100;e\u32AA\u374B\xF1\u105Aot;\u65ECinus;\u6A3Alus;\u6A39b;\u69CDime;\u6A3Bezium;\u63E2\u0180cht\u3772\u377D\u3781\u0100ry\u3777\u377B;\uC000\u{1D4C9};\u4446cy;\u445Brok;\u4167\u0100io\u378B\u378Ex\xF4\u1777head\u0100lr\u3797\u37A0eftarro\xF7\u084Fightarrow\xBB\u0F5D\u0900AHabcdfghlmoprstuw\u37D0\u37D3\u37D7\u37E4\u37F0\u37FC\u380E\u381C\u3823\u3834\u3851\u385D\u386B\u38A9\u38CC\u38D2\u38EA\u38F6r\xF2\u03EDar;\u6963\u0100cr\u37DC\u37E2ute\u803B\xFA\u40FA\xF2\u1150r\u01E3\u37EA\0\u37EDy;\u445Eve;\u416D\u0100iy\u37F5\u37FArc\u803B\xFB\u40FB;\u4443\u0180abh\u3803\u3806\u380Br\xF2\u13ADlac;\u4171a\xF2\u13C3\u0100ir\u3813\u3818sht;\u697E;\uC000\u{1D532}rave\u803B\xF9\u40F9\u0161\u3827\u3831r\u0100lr\u382C\u382E\xBB\u0957\xBB\u1083lk;\u6580\u0100ct\u3839\u384D\u026F\u383F\0\0\u384Arn\u0100;e\u3845\u3846\u631Cr\xBB\u3846op;\u630Fri;\u65F8\u0100al\u3856\u385Acr;\u416B\u80BB\xA8\u0349\u0100gp\u3862\u3866on;\u4173f;\uC000\u{1D566}\u0300adhlsu\u114B\u3878\u387D\u1372\u3891\u38A0own\xE1\u13B3arpoon\u0100lr\u3888\u388Cef\xF4\u382Digh\xF4\u382Fi\u0180;hl\u3899\u389A\u389C\u43C5\xBB\u13FAon\xBB\u389Aparrows;\u61C8\u0180cit\u38B0\u38C4\u38C8\u026F\u38B6\0\0\u38C1rn\u0100;e\u38BC\u38BD\u631Dr\xBB\u38BDop;\u630Eng;\u416Fri;\u65F9cr;\uC000\u{1D4CA}\u0180dir\u38D9\u38DD\u38E2ot;\u62F0lde;\u4169i\u0100;f\u3730\u38E8\xBB\u1813\u0100am\u38EF\u38F2r\xF2\u38A8l\u803B\xFC\u40FCangle;\u69A7\u0780ABDacdeflnoprsz\u391C\u391F\u3929\u392D\u39B5\u39B8\u39BD\u39DF\u39E4\u39E8\u39F3\u39F9\u39FD\u3A01\u3A20r\xF2\u03F7ar\u0100;v\u3926\u3927\u6AE8;\u6AE9as\xE8\u03E1\u0100nr\u3932\u3937grt;\u699C\u0380eknprst\u34E3\u3946\u394B\u3952\u395D\u3964\u3996app\xE1\u2415othin\xE7\u1E96\u0180hir\u34EB\u2EC8\u3959op\xF4\u2FB5\u0100;h\u13B7\u3962\xEF\u318D\u0100iu\u3969\u396Dgm\xE1\u33B3\u0100bp\u3972\u3984setneq\u0100;q\u397D\u3980\uC000\u228A\uFE00;\uC000\u2ACB\uFE00setneq\u0100;q\u398F\u3992\uC000\u228B\uFE00;\uC000\u2ACC\uFE00\u0100hr\u399B\u399Fet\xE1\u369Ciangle\u0100lr\u39AA\u39AFeft\xBB\u0925ight\xBB\u1051y;\u4432ash\xBB\u1036\u0180elr\u39C4\u39D2\u39D7\u0180;be\u2DEA\u39CB\u39CFar;\u62BBq;\u625Alip;\u62EE\u0100bt\u39DC\u1468a\xF2\u1469r;\uC000\u{1D533}tr\xE9\u39AEsu\u0100bp\u39EF\u39F1\xBB\u0D1C\xBB\u0D59pf;\uC000\u{1D567}ro\xF0\u0EFBtr\xE9\u39B4\u0100cu\u3A06\u3A0Br;\uC000\u{1D4CB}\u0100bp\u3A10\u3A18n\u0100Ee\u3980\u3A16\xBB\u397En\u0100Ee\u3992\u3A1E\xBB\u3990igzag;\u699A\u0380cefoprs\u3A36\u3A3B\u3A56\u3A5B\u3A54\u3A61\u3A6Airc;\u4175\u0100di\u3A40\u3A51\u0100bg\u3A45\u3A49ar;\u6A5Fe\u0100;q\u15FA\u3A4F;\u6259erp;\u6118r;\uC000\u{1D534}pf;\uC000\u{1D568}\u0100;e\u1479\u3A66at\xE8\u1479cr;\uC000\u{1D4CC}\u0AE3\u178E\u3A87\0\u3A8B\0\u3A90\u3A9B\0\0\u3A9D\u3AA8\u3AAB\u3AAF\0\0\u3AC3\u3ACE\0\u3AD8\u17DC\u17DFtr\xE9\u17D1r;\uC000\u{1D535}\u0100Aa\u3A94\u3A97r\xF2\u03C3r\xF2\u09F6;\u43BE\u0100Aa\u3AA1\u3AA4r\xF2\u03B8r\xF2\u09EBa\xF0\u2713is;\u62FB\u0180dpt\u17A4\u3AB5\u3ABE\u0100fl\u3ABA\u17A9;\uC000\u{1D569}im\xE5\u17B2\u0100Aa\u3AC7\u3ACAr\xF2\u03CEr\xF2\u0A01\u0100cq\u3AD2\u17B8r;\uC000\u{1D4CD}\u0100pt\u17D6\u3ADCr\xE9\u17D4\u0400acefiosu\u3AF0\u3AFD\u3B08\u3B0C\u3B11\u3B15\u3B1B\u3B21c\u0100uy\u3AF6\u3AFBte\u803B\xFD\u40FD;\u444F\u0100iy\u3B02\u3B06rc;\u4177;\u444Bn\u803B\xA5\u40A5r;\uC000\u{1D536}cy;\u4457pf;\uC000\u{1D56A}cr;\uC000\u{1D4CE}\u0100cm\u3B26\u3B29y;\u444El\u803B\xFF\u40FF\u0500acdefhiosw\u3B42\u3B48\u3B54\u3B58\u3B64\u3B69\u3B6D\u3B74\u3B7A\u3B80cute;\u417A\u0100ay\u3B4D\u3B52ron;\u417E;\u4437ot;\u417C\u0100et\u3B5D\u3B61tr\xE6\u155Fa;\u43B6r;\uC000\u{1D537}cy;\u4436grarr;\u61DDpf;\uC000\u{1D56B}cr;\uC000\u{1D4CF}\u0100jn\u3B85\u3B87;\u600Dj;\u600C'.split("").map((c) => c.charCodeAt(0))
);
var xmlDecodeTree = /* @__PURE__ */ new Uint16Array(
  // prettier-ignore
  /* @__PURE__ */ "\u0200aglq	\x1B\u026D\0\0p;\u4026os;\u4027t;\u403Et;\u403Cuot;\u4022".split("").map((c) => c.charCodeAt(0))
);
var _a;
var decodeMap = /* @__PURE__ */ new Map([
  [0, 65533],
  // C1 Unicode control character reference replacements
  [128, 8364],
  [130, 8218],
  [131, 402],
  [132, 8222],
  [133, 8230],
  [134, 8224],
  [135, 8225],
  [136, 710],
  [137, 8240],
  [138, 352],
  [139, 8249],
  [140, 338],
  [142, 381],
  [145, 8216],
  [146, 8217],
  [147, 8220],
  [148, 8221],
  [149, 8226],
  [150, 8211],
  [151, 8212],
  [152, 732],
  [153, 8482],
  [154, 353],
  [155, 8250],
  [156, 339],
  [158, 382],
  [159, 376]
]);
var fromCodePoint = (
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition, n/no-unsupported-features/es-builtins
  (_a = String.fromCodePoint) !== null && _a !== void 0 ? _a : function(codePoint) {
    let output = "";
    if (codePoint > 65535) {
      codePoint -= 65536;
      output += String.fromCharCode(codePoint >>> 10 & 1023 | 55296);
      codePoint = 56320 | codePoint & 1023;
    }
    output += String.fromCharCode(codePoint);
    return output;
  }
);
function replaceCodePoint(codePoint) {
  var _a2;
  if (codePoint >= 55296 && codePoint <= 57343 || codePoint > 1114111) {
    return 65533;
  }
  return (_a2 = decodeMap.get(codePoint)) !== null && _a2 !== void 0 ? _a2 : codePoint;
}
var CharCodes$1;
(function(CharCodes2) {
  CharCodes2[CharCodes2["NUM"] = 35] = "NUM";
  CharCodes2[CharCodes2["SEMI"] = 59] = "SEMI";
  CharCodes2[CharCodes2["EQUALS"] = 61] = "EQUALS";
  CharCodes2[CharCodes2["ZERO"] = 48] = "ZERO";
  CharCodes2[CharCodes2["NINE"] = 57] = "NINE";
  CharCodes2[CharCodes2["LOWER_A"] = 97] = "LOWER_A";
  CharCodes2[CharCodes2["LOWER_F"] = 102] = "LOWER_F";
  CharCodes2[CharCodes2["LOWER_X"] = 120] = "LOWER_X";
  CharCodes2[CharCodes2["LOWER_Z"] = 122] = "LOWER_Z";
  CharCodes2[CharCodes2["UPPER_A"] = 65] = "UPPER_A";
  CharCodes2[CharCodes2["UPPER_F"] = 70] = "UPPER_F";
  CharCodes2[CharCodes2["UPPER_Z"] = 90] = "UPPER_Z";
})(CharCodes$1 || (CharCodes$1 = {}));
var TO_LOWER_BIT = 32;
var BinTrieFlags;
(function(BinTrieFlags2) {
  BinTrieFlags2[BinTrieFlags2["VALUE_LENGTH"] = 49152] = "VALUE_LENGTH";
  BinTrieFlags2[BinTrieFlags2["BRANCH_LENGTH"] = 16256] = "BRANCH_LENGTH";
  BinTrieFlags2[BinTrieFlags2["JUMP_TABLE"] = 127] = "JUMP_TABLE";
})(BinTrieFlags || (BinTrieFlags = {}));
function isNumber(code) {
  return code >= CharCodes$1.ZERO && code <= CharCodes$1.NINE;
}
function isHexadecimalCharacter(code) {
  return code >= CharCodes$1.UPPER_A && code <= CharCodes$1.UPPER_F || code >= CharCodes$1.LOWER_A && code <= CharCodes$1.LOWER_F;
}
function isAsciiAlphaNumeric(code) {
  return code >= CharCodes$1.UPPER_A && code <= CharCodes$1.UPPER_Z || code >= CharCodes$1.LOWER_A && code <= CharCodes$1.LOWER_Z || isNumber(code);
}
function isEntityInAttributeInvalidEnd(code) {
  return code === CharCodes$1.EQUALS || isAsciiAlphaNumeric(code);
}
var EntityDecoderState;
(function(EntityDecoderState2) {
  EntityDecoderState2[EntityDecoderState2["EntityStart"] = 0] = "EntityStart";
  EntityDecoderState2[EntityDecoderState2["NumericStart"] = 1] = "NumericStart";
  EntityDecoderState2[EntityDecoderState2["NumericDecimal"] = 2] = "NumericDecimal";
  EntityDecoderState2[EntityDecoderState2["NumericHex"] = 3] = "NumericHex";
  EntityDecoderState2[EntityDecoderState2["NamedEntity"] = 4] = "NamedEntity";
})(EntityDecoderState || (EntityDecoderState = {}));
var DecodingMode;
(function(DecodingMode2) {
  DecodingMode2[DecodingMode2["Legacy"] = 0] = "Legacy";
  DecodingMode2[DecodingMode2["Strict"] = 1] = "Strict";
  DecodingMode2[DecodingMode2["Attribute"] = 2] = "Attribute";
})(DecodingMode || (DecodingMode = {}));
var EntityDecoder = class {
  constructor(decodeTree, emitCodePoint, errors) {
    this.decodeTree = decodeTree;
    this.emitCodePoint = emitCodePoint;
    this.errors = errors;
    this.state = EntityDecoderState.EntityStart;
    this.consumed = 1;
    this.result = 0;
    this.treeIndex = 0;
    this.excess = 1;
    this.decodeMode = DecodingMode.Strict;
  }
  /** Resets the instance to make it reusable. */
  startEntity(decodeMode) {
    this.decodeMode = decodeMode;
    this.state = EntityDecoderState.EntityStart;
    this.result = 0;
    this.treeIndex = 0;
    this.excess = 1;
    this.consumed = 1;
  }
  /**
   * Write an entity to the decoder. This can be called multiple times with partial entities.
   * If the entity is incomplete, the decoder will return -1.
   *
   * Mirrors the implementation of `getDecoder`, but with the ability to stop decoding if the
   * entity is incomplete, and resume when the next string is written.
   *
   * @param input The string containing the entity (or a continuation of the entity).
   * @param offset The offset at which the entity begins. Should be 0 if this is not the first call.
   * @returns The number of characters that were consumed, or -1 if the entity is incomplete.
   */
  write(input, offset) {
    switch (this.state) {
      case EntityDecoderState.EntityStart: {
        if (input.charCodeAt(offset) === CharCodes$1.NUM) {
          this.state = EntityDecoderState.NumericStart;
          this.consumed += 1;
          return this.stateNumericStart(input, offset + 1);
        }
        this.state = EntityDecoderState.NamedEntity;
        return this.stateNamedEntity(input, offset);
      }
      case EntityDecoderState.NumericStart: {
        return this.stateNumericStart(input, offset);
      }
      case EntityDecoderState.NumericDecimal: {
        return this.stateNumericDecimal(input, offset);
      }
      case EntityDecoderState.NumericHex: {
        return this.stateNumericHex(input, offset);
      }
      case EntityDecoderState.NamedEntity: {
        return this.stateNamedEntity(input, offset);
      }
    }
  }
  /**
   * Switches between the numeric decimal and hexadecimal states.
   *
   * Equivalent to the `Numeric character reference state` in the HTML spec.
   *
   * @param input The string containing the entity (or a continuation of the entity).
   * @param offset The current offset.
   * @returns The number of characters that were consumed, or -1 if the entity is incomplete.
   */
  stateNumericStart(input, offset) {
    if (offset >= input.length) {
      return -1;
    }
    if ((input.charCodeAt(offset) | TO_LOWER_BIT) === CharCodes$1.LOWER_X) {
      this.state = EntityDecoderState.NumericHex;
      this.consumed += 1;
      return this.stateNumericHex(input, offset + 1);
    }
    this.state = EntityDecoderState.NumericDecimal;
    return this.stateNumericDecimal(input, offset);
  }
  addToNumericResult(input, start, end, base) {
    if (start !== end) {
      const digitCount = end - start;
      this.result = this.result * Math.pow(base, digitCount) + Number.parseInt(input.substr(start, digitCount), base);
      this.consumed += digitCount;
    }
  }
  /**
   * Parses a hexadecimal numeric entity.
   *
   * Equivalent to the `Hexademical character reference state` in the HTML spec.
   *
   * @param input The string containing the entity (or a continuation of the entity).
   * @param offset The current offset.
   * @returns The number of characters that were consumed, or -1 if the entity is incomplete.
   */
  stateNumericHex(input, offset) {
    const startIndex = offset;
    while (offset < input.length) {
      const char = input.charCodeAt(offset);
      if (isNumber(char) || isHexadecimalCharacter(char)) {
        offset += 1;
      } else {
        this.addToNumericResult(input, startIndex, offset, 16);
        return this.emitNumericEntity(char, 3);
      }
    }
    this.addToNumericResult(input, startIndex, offset, 16);
    return -1;
  }
  /**
   * Parses a decimal numeric entity.
   *
   * Equivalent to the `Decimal character reference state` in the HTML spec.
   *
   * @param input The string containing the entity (or a continuation of the entity).
   * @param offset The current offset.
   * @returns The number of characters that were consumed, or -1 if the entity is incomplete.
   */
  stateNumericDecimal(input, offset) {
    const startIndex = offset;
    while (offset < input.length) {
      const char = input.charCodeAt(offset);
      if (isNumber(char)) {
        offset += 1;
      } else {
        this.addToNumericResult(input, startIndex, offset, 10);
        return this.emitNumericEntity(char, 2);
      }
    }
    this.addToNumericResult(input, startIndex, offset, 10);
    return -1;
  }
  /**
   * Validate and emit a numeric entity.
   *
   * Implements the logic from the `Hexademical character reference start
   * state` and `Numeric character reference end state` in the HTML spec.
   *
   * @param lastCp The last code point of the entity. Used to see if the
   *               entity was terminated with a semicolon.
   * @param expectedLength The minimum number of characters that should be
   *                       consumed. Used to validate that at least one digit
   *                       was consumed.
   * @returns The number of characters that were consumed.
   */
  emitNumericEntity(lastCp, expectedLength) {
    var _a2;
    if (this.consumed <= expectedLength) {
      (_a2 = this.errors) === null || _a2 === void 0 ? void 0 : _a2.absenceOfDigitsInNumericCharacterReference(this.consumed);
      return 0;
    }
    if (lastCp === CharCodes$1.SEMI) {
      this.consumed += 1;
    } else if (this.decodeMode === DecodingMode.Strict) {
      return 0;
    }
    this.emitCodePoint(replaceCodePoint(this.result), this.consumed);
    if (this.errors) {
      if (lastCp !== CharCodes$1.SEMI) {
        this.errors.missingSemicolonAfterCharacterReference();
      }
      this.errors.validateNumericCharacterReference(this.result);
    }
    return this.consumed;
  }
  /**
   * Parses a named entity.
   *
   * Equivalent to the `Named character reference state` in the HTML spec.
   *
   * @param input The string containing the entity (or a continuation of the entity).
   * @param offset The current offset.
   * @returns The number of characters that were consumed, or -1 if the entity is incomplete.
   */
  stateNamedEntity(input, offset) {
    const { decodeTree } = this;
    let current = decodeTree[this.treeIndex];
    let valueLength = (current & BinTrieFlags.VALUE_LENGTH) >> 14;
    for (; offset < input.length; offset++, this.excess++) {
      const char = input.charCodeAt(offset);
      this.treeIndex = determineBranch(decodeTree, current, this.treeIndex + Math.max(1, valueLength), char);
      if (this.treeIndex < 0) {
        return this.result === 0 || // If we are parsing an attribute
        this.decodeMode === DecodingMode.Attribute && // We shouldn't have consumed any characters after the entity,
        (valueLength === 0 || // And there should be no invalid characters.
        isEntityInAttributeInvalidEnd(char)) ? 0 : this.emitNotTerminatedNamedEntity();
      }
      current = decodeTree[this.treeIndex];
      valueLength = (current & BinTrieFlags.VALUE_LENGTH) >> 14;
      if (valueLength !== 0) {
        if (char === CharCodes$1.SEMI) {
          return this.emitNamedEntityData(this.treeIndex, valueLength, this.consumed + this.excess);
        }
        if (this.decodeMode !== DecodingMode.Strict) {
          this.result = this.treeIndex;
          this.consumed += this.excess;
          this.excess = 0;
        }
      }
    }
    return -1;
  }
  /**
   * Emit a named entity that was not terminated with a semicolon.
   *
   * @returns The number of characters consumed.
   */
  emitNotTerminatedNamedEntity() {
    var _a2;
    const { result, decodeTree } = this;
    const valueLength = (decodeTree[result] & BinTrieFlags.VALUE_LENGTH) >> 14;
    this.emitNamedEntityData(result, valueLength, this.consumed);
    (_a2 = this.errors) === null || _a2 === void 0 ? void 0 : _a2.missingSemicolonAfterCharacterReference();
    return this.consumed;
  }
  /**
   * Emit a named entity.
   *
   * @param result The index of the entity in the decode tree.
   * @param valueLength The number of bytes in the entity.
   * @param consumed The number of characters consumed.
   *
   * @returns The number of characters consumed.
   */
  emitNamedEntityData(result, valueLength, consumed) {
    const { decodeTree } = this;
    this.emitCodePoint(valueLength === 1 ? decodeTree[result] & ~BinTrieFlags.VALUE_LENGTH : decodeTree[result + 1], consumed);
    if (valueLength === 3) {
      this.emitCodePoint(decodeTree[result + 2], consumed);
    }
    return consumed;
  }
  /**
   * Signal to the parser that the end of the input was reached.
   *
   * Remaining data will be emitted and relevant errors will be produced.
   *
   * @returns The number of characters consumed.
   */
  end() {
    var _a2;
    switch (this.state) {
      case EntityDecoderState.NamedEntity: {
        return this.result !== 0 && (this.decodeMode !== DecodingMode.Attribute || this.result === this.treeIndex) ? this.emitNotTerminatedNamedEntity() : 0;
      }
      // Otherwise, emit a numeric entity if we have one.
      case EntityDecoderState.NumericDecimal: {
        return this.emitNumericEntity(0, 2);
      }
      case EntityDecoderState.NumericHex: {
        return this.emitNumericEntity(0, 3);
      }
      case EntityDecoderState.NumericStart: {
        (_a2 = this.errors) === null || _a2 === void 0 ? void 0 : _a2.absenceOfDigitsInNumericCharacterReference(this.consumed);
        return 0;
      }
      case EntityDecoderState.EntityStart: {
        return 0;
      }
    }
  }
};
function determineBranch(decodeTree, current, nodeIndex, char) {
  const branchCount = (current & BinTrieFlags.BRANCH_LENGTH) >> 7;
  const jumpOffset = current & BinTrieFlags.JUMP_TABLE;
  if (branchCount === 0) {
    return jumpOffset !== 0 && char === jumpOffset ? nodeIndex : -1;
  }
  if (jumpOffset) {
    const value2 = char - jumpOffset;
    return value2 < 0 || value2 >= branchCount ? -1 : decodeTree[nodeIndex + value2] - 1;
  }
  let lo = nodeIndex;
  let hi = lo + branchCount - 1;
  while (lo <= hi) {
    const mid = lo + hi >>> 1;
    const midValue = decodeTree[mid];
    if (midValue < char) {
      lo = mid + 1;
    } else if (midValue > char) {
      hi = mid - 1;
    } else {
      return decodeTree[mid + branchCount];
    }
  }
  return -1;
}
var CharCodes;
(function(CharCodes2) {
  CharCodes2[CharCodes2["Tab"] = 9] = "Tab";
  CharCodes2[CharCodes2["NewLine"] = 10] = "NewLine";
  CharCodes2[CharCodes2["FormFeed"] = 12] = "FormFeed";
  CharCodes2[CharCodes2["CarriageReturn"] = 13] = "CarriageReturn";
  CharCodes2[CharCodes2["Space"] = 32] = "Space";
  CharCodes2[CharCodes2["ExclamationMark"] = 33] = "ExclamationMark";
  CharCodes2[CharCodes2["Number"] = 35] = "Number";
  CharCodes2[CharCodes2["Amp"] = 38] = "Amp";
  CharCodes2[CharCodes2["SingleQuote"] = 39] = "SingleQuote";
  CharCodes2[CharCodes2["DoubleQuote"] = 34] = "DoubleQuote";
  CharCodes2[CharCodes2["Dash"] = 45] = "Dash";
  CharCodes2[CharCodes2["Slash"] = 47] = "Slash";
  CharCodes2[CharCodes2["Zero"] = 48] = "Zero";
  CharCodes2[CharCodes2["Nine"] = 57] = "Nine";
  CharCodes2[CharCodes2["Semi"] = 59] = "Semi";
  CharCodes2[CharCodes2["Lt"] = 60] = "Lt";
  CharCodes2[CharCodes2["Eq"] = 61] = "Eq";
  CharCodes2[CharCodes2["Gt"] = 62] = "Gt";
  CharCodes2[CharCodes2["Questionmark"] = 63] = "Questionmark";
  CharCodes2[CharCodes2["UpperA"] = 65] = "UpperA";
  CharCodes2[CharCodes2["LowerA"] = 97] = "LowerA";
  CharCodes2[CharCodes2["UpperF"] = 70] = "UpperF";
  CharCodes2[CharCodes2["LowerF"] = 102] = "LowerF";
  CharCodes2[CharCodes2["UpperZ"] = 90] = "UpperZ";
  CharCodes2[CharCodes2["LowerZ"] = 122] = "LowerZ";
  CharCodes2[CharCodes2["LowerX"] = 120] = "LowerX";
  CharCodes2[CharCodes2["OpeningSquareBracket"] = 91] = "OpeningSquareBracket";
})(CharCodes || (CharCodes = {}));
var State;
(function(State2) {
  State2[State2["Text"] = 1] = "Text";
  State2[State2["BeforeTagName"] = 2] = "BeforeTagName";
  State2[State2["InTagName"] = 3] = "InTagName";
  State2[State2["InSelfClosingTag"] = 4] = "InSelfClosingTag";
  State2[State2["BeforeClosingTagName"] = 5] = "BeforeClosingTagName";
  State2[State2["InClosingTagName"] = 6] = "InClosingTagName";
  State2[State2["AfterClosingTagName"] = 7] = "AfterClosingTagName";
  State2[State2["BeforeAttributeName"] = 8] = "BeforeAttributeName";
  State2[State2["InAttributeName"] = 9] = "InAttributeName";
  State2[State2["AfterAttributeName"] = 10] = "AfterAttributeName";
  State2[State2["BeforeAttributeValue"] = 11] = "BeforeAttributeValue";
  State2[State2["InAttributeValueDq"] = 12] = "InAttributeValueDq";
  State2[State2["InAttributeValueSq"] = 13] = "InAttributeValueSq";
  State2[State2["InAttributeValueNq"] = 14] = "InAttributeValueNq";
  State2[State2["BeforeDeclaration"] = 15] = "BeforeDeclaration";
  State2[State2["InDeclaration"] = 16] = "InDeclaration";
  State2[State2["InProcessingInstruction"] = 17] = "InProcessingInstruction";
  State2[State2["BeforeComment"] = 18] = "BeforeComment";
  State2[State2["CDATASequence"] = 19] = "CDATASequence";
  State2[State2["InSpecialComment"] = 20] = "InSpecialComment";
  State2[State2["InCommentLike"] = 21] = "InCommentLike";
  State2[State2["BeforeSpecialS"] = 22] = "BeforeSpecialS";
  State2[State2["BeforeSpecialT"] = 23] = "BeforeSpecialT";
  State2[State2["SpecialStartSequence"] = 24] = "SpecialStartSequence";
  State2[State2["InSpecialTag"] = 25] = "InSpecialTag";
  State2[State2["InEntity"] = 26] = "InEntity";
})(State || (State = {}));
function isWhitespace$1(c) {
  return c === CharCodes.Space || c === CharCodes.NewLine || c === CharCodes.Tab || c === CharCodes.FormFeed || c === CharCodes.CarriageReturn;
}
function isEndOfTagSection(c) {
  return c === CharCodes.Slash || c === CharCodes.Gt || isWhitespace$1(c);
}
function isASCIIAlpha(c) {
  return c >= CharCodes.LowerA && c <= CharCodes.LowerZ || c >= CharCodes.UpperA && c <= CharCodes.UpperZ;
}
var QuoteType;
(function(QuoteType2) {
  QuoteType2[QuoteType2["NoValue"] = 0] = "NoValue";
  QuoteType2[QuoteType2["Unquoted"] = 1] = "Unquoted";
  QuoteType2[QuoteType2["Single"] = 2] = "Single";
  QuoteType2[QuoteType2["Double"] = 3] = "Double";
})(QuoteType || (QuoteType = {}));
var Sequences = {
  Cdata: new Uint8Array([67, 68, 65, 84, 65, 91]),
  // CDATA[
  CdataEnd: new Uint8Array([93, 93, 62]),
  // ]]>
  CommentEnd: new Uint8Array([45, 45, 62]),
  // `-->`
  ScriptEnd: new Uint8Array([60, 47, 115, 99, 114, 105, 112, 116]),
  // `</script`
  StyleEnd: new Uint8Array([60, 47, 115, 116, 121, 108, 101]),
  // `</style`
  TitleEnd: new Uint8Array([60, 47, 116, 105, 116, 108, 101]),
  // `</title`
  TextareaEnd: new Uint8Array([
    60,
    47,
    116,
    101,
    120,
    116,
    97,
    114,
    101,
    97
  ]),
  // `</textarea`
  XmpEnd: new Uint8Array([60, 47, 120, 109, 112])
  // `</xmp`
};
var Tokenizer = class {
  constructor({ xmlMode = false, decodeEntities = true }, cbs) {
    this.cbs = cbs;
    this.state = State.Text;
    this.buffer = "";
    this.sectionStart = 0;
    this.index = 0;
    this.entityStart = 0;
    this.baseState = State.Text;
    this.isSpecial = false;
    this.running = true;
    this.offset = 0;
    this.currentSequence = void 0;
    this.sequenceIndex = 0;
    this.xmlMode = xmlMode;
    this.decodeEntities = decodeEntities;
    this.entityDecoder = new EntityDecoder(xmlMode ? xmlDecodeTree : htmlDecodeTree, (cp, consumed) => this.emitCodePoint(cp, consumed));
  }
  reset() {
    this.state = State.Text;
    this.buffer = "";
    this.sectionStart = 0;
    this.index = 0;
    this.baseState = State.Text;
    this.currentSequence = void 0;
    this.running = true;
    this.offset = 0;
  }
  write(chunk) {
    this.offset += this.buffer.length;
    this.buffer = chunk;
    this.parse();
  }
  end() {
    if (this.running)
      this.finish();
  }
  pause() {
    this.running = false;
  }
  resume() {
    this.running = true;
    if (this.index < this.buffer.length + this.offset) {
      this.parse();
    }
  }
  stateText(c) {
    if (c === CharCodes.Lt || !this.decodeEntities && this.fastForwardTo(CharCodes.Lt)) {
      if (this.index > this.sectionStart) {
        this.cbs.ontext(this.sectionStart, this.index);
      }
      this.state = State.BeforeTagName;
      this.sectionStart = this.index;
    } else if (this.decodeEntities && c === CharCodes.Amp) {
      this.startEntity();
    }
  }
  stateSpecialStartSequence(c) {
    const isEnd = this.sequenceIndex === this.currentSequence.length;
    const isMatch = isEnd ? (
      // If we are at the end of the sequence, make sure the tag name has ended
      isEndOfTagSection(c)
    ) : (
      // Otherwise, do a case-insensitive comparison
      (c | 32) === this.currentSequence[this.sequenceIndex]
    );
    if (!isMatch) {
      this.isSpecial = false;
    } else if (!isEnd) {
      this.sequenceIndex++;
      return;
    }
    this.sequenceIndex = 0;
    this.state = State.InTagName;
    this.stateInTagName(c);
  }
  /** Look for an end tag. For <title> tags, also decode entities. */
  stateInSpecialTag(c) {
    if (this.sequenceIndex === this.currentSequence.length) {
      if (c === CharCodes.Gt || isWhitespace$1(c)) {
        const endOfText = this.index - this.currentSequence.length;
        if (this.sectionStart < endOfText) {
          const actualIndex = this.index;
          this.index = endOfText;
          this.cbs.ontext(this.sectionStart, endOfText);
          this.index = actualIndex;
        }
        this.isSpecial = false;
        this.sectionStart = endOfText + 2;
        this.stateInClosingTagName(c);
        return;
      }
      this.sequenceIndex = 0;
    }
    if ((c | 32) === this.currentSequence[this.sequenceIndex]) {
      this.sequenceIndex += 1;
    } else if (this.sequenceIndex === 0) {
      if (this.currentSequence === Sequences.TitleEnd) {
        if (this.decodeEntities && c === CharCodes.Amp) {
          this.startEntity();
        }
      } else if (this.fastForwardTo(CharCodes.Lt)) {
        this.sequenceIndex = 1;
      }
    } else {
      this.sequenceIndex = Number(c === CharCodes.Lt);
    }
  }
  stateCDATASequence(c) {
    if (c === Sequences.Cdata[this.sequenceIndex]) {
      if (++this.sequenceIndex === Sequences.Cdata.length) {
        this.state = State.InCommentLike;
        this.currentSequence = Sequences.CdataEnd;
        this.sequenceIndex = 0;
        this.sectionStart = this.index + 1;
      }
    } else {
      this.sequenceIndex = 0;
      this.state = State.InDeclaration;
      this.stateInDeclaration(c);
    }
  }
  /**
   * When we wait for one specific character, we can speed things up
   * by skipping through the buffer until we find it.
   *
   * @returns Whether the character was found.
   */
  fastForwardTo(c) {
    while (++this.index < this.buffer.length + this.offset) {
      if (this.buffer.charCodeAt(this.index - this.offset) === c) {
        return true;
      }
    }
    this.index = this.buffer.length + this.offset - 1;
    return false;
  }
  /**
   * Comments and CDATA end with `-->` and `]]>`.
   *
   * Their common qualities are:
   * - Their end sequences have a distinct character they start with.
   * - That character is then repeated, so we have to check multiple repeats.
   * - All characters but the start character of the sequence can be skipped.
   */
  stateInCommentLike(c) {
    if (c === this.currentSequence[this.sequenceIndex]) {
      if (++this.sequenceIndex === this.currentSequence.length) {
        if (this.currentSequence === Sequences.CdataEnd) {
          this.cbs.oncdata(this.sectionStart, this.index, 2);
        } else {
          this.cbs.oncomment(this.sectionStart, this.index, 2);
        }
        this.sequenceIndex = 0;
        this.sectionStart = this.index + 1;
        this.state = State.Text;
      }
    } else if (this.sequenceIndex === 0) {
      if (this.fastForwardTo(this.currentSequence[0])) {
        this.sequenceIndex = 1;
      }
    } else if (c !== this.currentSequence[this.sequenceIndex - 1]) {
      this.sequenceIndex = 0;
    }
  }
  /**
   * HTML only allows ASCII alpha characters (a-z and A-Z) at the beginning of a tag name.
   *
   * XML allows a lot more characters here (@see https://www.w3.org/TR/REC-xml/#NT-NameStartChar).
   * We allow anything that wouldn't end the tag.
   */
  isTagStartChar(c) {
    return this.xmlMode ? !isEndOfTagSection(c) : isASCIIAlpha(c);
  }
  startSpecial(sequence, offset) {
    this.isSpecial = true;
    this.currentSequence = sequence;
    this.sequenceIndex = offset;
    this.state = State.SpecialStartSequence;
  }
  stateBeforeTagName(c) {
    if (c === CharCodes.ExclamationMark) {
      this.state = State.BeforeDeclaration;
      this.sectionStart = this.index + 1;
    } else if (c === CharCodes.Questionmark) {
      this.state = State.InProcessingInstruction;
      this.sectionStart = this.index + 1;
    } else if (this.isTagStartChar(c)) {
      const lower = c | 32;
      this.sectionStart = this.index;
      if (this.xmlMode) {
        this.state = State.InTagName;
      } else if (lower === Sequences.ScriptEnd[2]) {
        this.state = State.BeforeSpecialS;
      } else if (lower === Sequences.TitleEnd[2] || lower === Sequences.XmpEnd[2]) {
        this.state = State.BeforeSpecialT;
      } else {
        this.state = State.InTagName;
      }
    } else if (c === CharCodes.Slash) {
      this.state = State.BeforeClosingTagName;
    } else {
      this.state = State.Text;
      this.stateText(c);
    }
  }
  stateInTagName(c) {
    if (isEndOfTagSection(c)) {
      this.cbs.onopentagname(this.sectionStart, this.index);
      this.sectionStart = -1;
      this.state = State.BeforeAttributeName;
      this.stateBeforeAttributeName(c);
    }
  }
  stateBeforeClosingTagName(c) {
    if (isWhitespace$1(c)) ;
    else if (c === CharCodes.Gt) {
      this.state = State.Text;
    } else {
      this.state = this.isTagStartChar(c) ? State.InClosingTagName : State.InSpecialComment;
      this.sectionStart = this.index;
    }
  }
  stateInClosingTagName(c) {
    if (c === CharCodes.Gt || isWhitespace$1(c)) {
      this.cbs.onclosetag(this.sectionStart, this.index);
      this.sectionStart = -1;
      this.state = State.AfterClosingTagName;
      this.stateAfterClosingTagName(c);
    }
  }
  stateAfterClosingTagName(c) {
    if (c === CharCodes.Gt || this.fastForwardTo(CharCodes.Gt)) {
      this.state = State.Text;
      this.sectionStart = this.index + 1;
    }
  }
  stateBeforeAttributeName(c) {
    if (c === CharCodes.Gt) {
      this.cbs.onopentagend(this.index);
      if (this.isSpecial) {
        this.state = State.InSpecialTag;
        this.sequenceIndex = 0;
      } else {
        this.state = State.Text;
      }
      this.sectionStart = this.index + 1;
    } else if (c === CharCodes.Slash) {
      this.state = State.InSelfClosingTag;
    } else if (!isWhitespace$1(c)) {
      this.state = State.InAttributeName;
      this.sectionStart = this.index;
    }
  }
  stateInSelfClosingTag(c) {
    if (c === CharCodes.Gt) {
      this.cbs.onselfclosingtag(this.index);
      this.state = State.Text;
      this.sectionStart = this.index + 1;
      this.isSpecial = false;
    } else if (!isWhitespace$1(c)) {
      this.state = State.BeforeAttributeName;
      this.stateBeforeAttributeName(c);
    }
  }
  stateInAttributeName(c) {
    if (c === CharCodes.Eq || isEndOfTagSection(c)) {
      this.cbs.onattribname(this.sectionStart, this.index);
      this.sectionStart = this.index;
      this.state = State.AfterAttributeName;
      this.stateAfterAttributeName(c);
    }
  }
  stateAfterAttributeName(c) {
    if (c === CharCodes.Eq) {
      this.state = State.BeforeAttributeValue;
    } else if (c === CharCodes.Slash || c === CharCodes.Gt) {
      this.cbs.onattribend(QuoteType.NoValue, this.sectionStart);
      this.sectionStart = -1;
      this.state = State.BeforeAttributeName;
      this.stateBeforeAttributeName(c);
    } else if (!isWhitespace$1(c)) {
      this.cbs.onattribend(QuoteType.NoValue, this.sectionStart);
      this.state = State.InAttributeName;
      this.sectionStart = this.index;
    }
  }
  stateBeforeAttributeValue(c) {
    if (c === CharCodes.DoubleQuote) {
      this.state = State.InAttributeValueDq;
      this.sectionStart = this.index + 1;
    } else if (c === CharCodes.SingleQuote) {
      this.state = State.InAttributeValueSq;
      this.sectionStart = this.index + 1;
    } else if (!isWhitespace$1(c)) {
      this.sectionStart = this.index;
      this.state = State.InAttributeValueNq;
      this.stateInAttributeValueNoQuotes(c);
    }
  }
  handleInAttributeValue(c, quote) {
    if (c === quote || !this.decodeEntities && this.fastForwardTo(quote)) {
      this.cbs.onattribdata(this.sectionStart, this.index);
      this.sectionStart = -1;
      this.cbs.onattribend(quote === CharCodes.DoubleQuote ? QuoteType.Double : QuoteType.Single, this.index + 1);
      this.state = State.BeforeAttributeName;
    } else if (this.decodeEntities && c === CharCodes.Amp) {
      this.startEntity();
    }
  }
  stateInAttributeValueDoubleQuotes(c) {
    this.handleInAttributeValue(c, CharCodes.DoubleQuote);
  }
  stateInAttributeValueSingleQuotes(c) {
    this.handleInAttributeValue(c, CharCodes.SingleQuote);
  }
  stateInAttributeValueNoQuotes(c) {
    if (isWhitespace$1(c) || c === CharCodes.Gt) {
      this.cbs.onattribdata(this.sectionStart, this.index);
      this.sectionStart = -1;
      this.cbs.onattribend(QuoteType.Unquoted, this.index);
      this.state = State.BeforeAttributeName;
      this.stateBeforeAttributeName(c);
    } else if (this.decodeEntities && c === CharCodes.Amp) {
      this.startEntity();
    }
  }
  stateBeforeDeclaration(c) {
    if (c === CharCodes.OpeningSquareBracket) {
      this.state = State.CDATASequence;
      this.sequenceIndex = 0;
    } else {
      this.state = c === CharCodes.Dash ? State.BeforeComment : State.InDeclaration;
    }
  }
  stateInDeclaration(c) {
    if (c === CharCodes.Gt || this.fastForwardTo(CharCodes.Gt)) {
      this.cbs.ondeclaration(this.sectionStart, this.index);
      this.state = State.Text;
      this.sectionStart = this.index + 1;
    }
  }
  stateInProcessingInstruction(c) {
    if (c === CharCodes.Gt || this.fastForwardTo(CharCodes.Gt)) {
      this.cbs.onprocessinginstruction(this.sectionStart, this.index);
      this.state = State.Text;
      this.sectionStart = this.index + 1;
    }
  }
  stateBeforeComment(c) {
    if (c === CharCodes.Dash) {
      this.state = State.InCommentLike;
      this.currentSequence = Sequences.CommentEnd;
      this.sequenceIndex = 2;
      this.sectionStart = this.index + 1;
    } else {
      this.state = State.InDeclaration;
    }
  }
  stateInSpecialComment(c) {
    if (c === CharCodes.Gt || this.fastForwardTo(CharCodes.Gt)) {
      this.cbs.oncomment(this.sectionStart, this.index, 0);
      this.state = State.Text;
      this.sectionStart = this.index + 1;
    }
  }
  stateBeforeSpecialS(c) {
    const lower = c | 32;
    if (lower === Sequences.ScriptEnd[3]) {
      this.startSpecial(Sequences.ScriptEnd, 4);
    } else if (lower === Sequences.StyleEnd[3]) {
      this.startSpecial(Sequences.StyleEnd, 4);
    } else {
      this.state = State.InTagName;
      this.stateInTagName(c);
    }
  }
  stateBeforeSpecialT(c) {
    const lower = c | 32;
    switch (lower) {
      case Sequences.TitleEnd[3]: {
        this.startSpecial(Sequences.TitleEnd, 4);
        break;
      }
      case Sequences.TextareaEnd[3]: {
        this.startSpecial(Sequences.TextareaEnd, 4);
        break;
      }
      case Sequences.XmpEnd[3]: {
        this.startSpecial(Sequences.XmpEnd, 4);
        break;
      }
      default: {
        this.state = State.InTagName;
        this.stateInTagName(c);
      }
    }
  }
  startEntity() {
    this.baseState = this.state;
    this.state = State.InEntity;
    this.entityStart = this.index;
    this.entityDecoder.startEntity(this.xmlMode ? DecodingMode.Strict : this.baseState === State.Text || this.baseState === State.InSpecialTag ? DecodingMode.Legacy : DecodingMode.Attribute);
  }
  stateInEntity() {
    const length = this.entityDecoder.write(this.buffer, this.index - this.offset);
    if (length >= 0) {
      this.state = this.baseState;
      if (length === 0) {
        this.index = this.entityStart;
      }
    } else {
      this.index = this.offset + this.buffer.length - 1;
    }
  }
  /**
   * Remove data that has already been consumed from the buffer.
   */
  cleanup() {
    if (this.running && this.sectionStart !== this.index) {
      if (this.state === State.Text || this.state === State.InSpecialTag && this.sequenceIndex === 0) {
        this.cbs.ontext(this.sectionStart, this.index);
        this.sectionStart = this.index;
      } else if (this.state === State.InAttributeValueDq || this.state === State.InAttributeValueSq || this.state === State.InAttributeValueNq) {
        this.cbs.onattribdata(this.sectionStart, this.index);
        this.sectionStart = this.index;
      }
    }
  }
  shouldContinue() {
    return this.index < this.buffer.length + this.offset && this.running;
  }
  /**
   * Iterates through the buffer, calling the function corresponding to the current state.
   *
   * States that are more likely to be hit are higher up, as a performance improvement.
   */
  parse() {
    while (this.shouldContinue()) {
      const c = this.buffer.charCodeAt(this.index - this.offset);
      switch (this.state) {
        case State.Text: {
          this.stateText(c);
          break;
        }
        case State.SpecialStartSequence: {
          this.stateSpecialStartSequence(c);
          break;
        }
        case State.InSpecialTag: {
          this.stateInSpecialTag(c);
          break;
        }
        case State.CDATASequence: {
          this.stateCDATASequence(c);
          break;
        }
        case State.InAttributeValueDq: {
          this.stateInAttributeValueDoubleQuotes(c);
          break;
        }
        case State.InAttributeName: {
          this.stateInAttributeName(c);
          break;
        }
        case State.InCommentLike: {
          this.stateInCommentLike(c);
          break;
        }
        case State.InSpecialComment: {
          this.stateInSpecialComment(c);
          break;
        }
        case State.BeforeAttributeName: {
          this.stateBeforeAttributeName(c);
          break;
        }
        case State.InTagName: {
          this.stateInTagName(c);
          break;
        }
        case State.InClosingTagName: {
          this.stateInClosingTagName(c);
          break;
        }
        case State.BeforeTagName: {
          this.stateBeforeTagName(c);
          break;
        }
        case State.AfterAttributeName: {
          this.stateAfterAttributeName(c);
          break;
        }
        case State.InAttributeValueSq: {
          this.stateInAttributeValueSingleQuotes(c);
          break;
        }
        case State.BeforeAttributeValue: {
          this.stateBeforeAttributeValue(c);
          break;
        }
        case State.BeforeClosingTagName: {
          this.stateBeforeClosingTagName(c);
          break;
        }
        case State.AfterClosingTagName: {
          this.stateAfterClosingTagName(c);
          break;
        }
        case State.BeforeSpecialS: {
          this.stateBeforeSpecialS(c);
          break;
        }
        case State.BeforeSpecialT: {
          this.stateBeforeSpecialT(c);
          break;
        }
        case State.InAttributeValueNq: {
          this.stateInAttributeValueNoQuotes(c);
          break;
        }
        case State.InSelfClosingTag: {
          this.stateInSelfClosingTag(c);
          break;
        }
        case State.InDeclaration: {
          this.stateInDeclaration(c);
          break;
        }
        case State.BeforeDeclaration: {
          this.stateBeforeDeclaration(c);
          break;
        }
        case State.BeforeComment: {
          this.stateBeforeComment(c);
          break;
        }
        case State.InProcessingInstruction: {
          this.stateInProcessingInstruction(c);
          break;
        }
        case State.InEntity: {
          this.stateInEntity();
          break;
        }
      }
      this.index++;
    }
    this.cleanup();
  }
  finish() {
    if (this.state === State.InEntity) {
      this.entityDecoder.end();
      this.state = this.baseState;
    }
    this.handleTrailingData();
    this.cbs.onend();
  }
  /** Handle any trailing data. */
  handleTrailingData() {
    const endIndex = this.buffer.length + this.offset;
    if (this.sectionStart >= endIndex) {
      return;
    }
    if (this.state === State.InCommentLike) {
      if (this.currentSequence === Sequences.CdataEnd) {
        this.cbs.oncdata(this.sectionStart, endIndex, 0);
      } else {
        this.cbs.oncomment(this.sectionStart, endIndex, 0);
      }
    } else if (this.state === State.InTagName || this.state === State.BeforeAttributeName || this.state === State.BeforeAttributeValue || this.state === State.AfterAttributeName || this.state === State.InAttributeName || this.state === State.InAttributeValueSq || this.state === State.InAttributeValueDq || this.state === State.InAttributeValueNq || this.state === State.InClosingTagName) ;
    else {
      this.cbs.ontext(this.sectionStart, endIndex);
    }
  }
  emitCodePoint(cp, consumed) {
    if (this.baseState !== State.Text && this.baseState !== State.InSpecialTag) {
      if (this.sectionStart < this.entityStart) {
        this.cbs.onattribdata(this.sectionStart, this.entityStart);
      }
      this.sectionStart = this.entityStart + consumed;
      this.index = this.sectionStart - 1;
      this.cbs.onattribentity(cp);
    } else {
      if (this.sectionStart < this.entityStart) {
        this.cbs.ontext(this.sectionStart, this.entityStart);
      }
      this.sectionStart = this.entityStart + consumed;
      this.index = this.sectionStart - 1;
      this.cbs.ontextentity(cp, this.sectionStart);
    }
  }
};
var formTags = /* @__PURE__ */ new Set([
  "input",
  "option",
  "optgroup",
  "select",
  "button",
  "datalist",
  "textarea"
]);
var pTag = /* @__PURE__ */ new Set(["p"]);
var tableSectionTags = /* @__PURE__ */ new Set(["thead", "tbody"]);
var ddtTags = /* @__PURE__ */ new Set(["dd", "dt"]);
var rtpTags = /* @__PURE__ */ new Set(["rt", "rp"]);
var openImpliesClose = /* @__PURE__ */ new Map([
  ["tr", /* @__PURE__ */ new Set(["tr", "th", "td"])],
  ["th", /* @__PURE__ */ new Set(["th"])],
  ["td", /* @__PURE__ */ new Set(["thead", "th", "td"])],
  ["body", /* @__PURE__ */ new Set(["head", "link", "script"])],
  ["li", /* @__PURE__ */ new Set(["li"])],
  ["p", pTag],
  ["h1", pTag],
  ["h2", pTag],
  ["h3", pTag],
  ["h4", pTag],
  ["h5", pTag],
  ["h6", pTag],
  ["select", formTags],
  ["input", formTags],
  ["output", formTags],
  ["button", formTags],
  ["datalist", formTags],
  ["textarea", formTags],
  ["option", /* @__PURE__ */ new Set(["option"])],
  ["optgroup", /* @__PURE__ */ new Set(["optgroup", "option"])],
  ["dd", ddtTags],
  ["dt", ddtTags],
  ["address", pTag],
  ["article", pTag],
  ["aside", pTag],
  ["blockquote", pTag],
  ["details", pTag],
  ["div", pTag],
  ["dl", pTag],
  ["fieldset", pTag],
  ["figcaption", pTag],
  ["figure", pTag],
  ["footer", pTag],
  ["form", pTag],
  ["header", pTag],
  ["hr", pTag],
  ["main", pTag],
  ["nav", pTag],
  ["ol", pTag],
  ["pre", pTag],
  ["section", pTag],
  ["table", pTag],
  ["ul", pTag],
  ["rt", rtpTags],
  ["rp", rtpTags],
  ["tbody", tableSectionTags],
  ["tfoot", tableSectionTags]
]);
var voidElements$1 = /* @__PURE__ */ new Set([
  "area",
  "base",
  "basefont",
  "br",
  "col",
  "command",
  "embed",
  "frame",
  "hr",
  "img",
  "input",
  "isindex",
  "keygen",
  "link",
  "meta",
  "param",
  "source",
  "track",
  "wbr"
]);
var foreignContextElements = /* @__PURE__ */ new Set(["math", "svg"]);
var htmlIntegrationElements = /* @__PURE__ */ new Set([
  "mi",
  "mo",
  "mn",
  "ms",
  "mtext",
  "annotation-xml",
  "foreignobject",
  "desc",
  "title"
]);
var reNameEnd = /\s|\//;
var Parser$1 = class Parser {
  constructor(cbs, options = {}) {
    var _a2, _b, _c, _d, _e, _f;
    this.options = options;
    this.startIndex = 0;
    this.endIndex = 0;
    this.openTagStart = 0;
    this.tagname = "";
    this.attribname = "";
    this.attribvalue = "";
    this.attribs = null;
    this.stack = [];
    this.buffers = [];
    this.bufferOffset = 0;
    this.writeIndex = 0;
    this.ended = false;
    this.cbs = cbs !== null && cbs !== void 0 ? cbs : {};
    this.htmlMode = !this.options.xmlMode;
    this.lowerCaseTagNames = (_a2 = options.lowerCaseTags) !== null && _a2 !== void 0 ? _a2 : this.htmlMode;
    this.lowerCaseAttributeNames = (_b = options.lowerCaseAttributeNames) !== null && _b !== void 0 ? _b : this.htmlMode;
    this.recognizeSelfClosing = (_c = options.recognizeSelfClosing) !== null && _c !== void 0 ? _c : !this.htmlMode;
    this.tokenizer = new ((_d = options.Tokenizer) !== null && _d !== void 0 ? _d : Tokenizer)(this.options, this);
    this.foreignContext = [!this.htmlMode];
    (_f = (_e = this.cbs).onparserinit) === null || _f === void 0 ? void 0 : _f.call(_e, this);
  }
  // Tokenizer event handlers
  /** @internal */
  ontext(start, endIndex) {
    var _a2, _b;
    const data = this.getSlice(start, endIndex);
    this.endIndex = endIndex - 1;
    (_b = (_a2 = this.cbs).ontext) === null || _b === void 0 ? void 0 : _b.call(_a2, data);
    this.startIndex = endIndex;
  }
  /** @internal */
  ontextentity(cp, endIndex) {
    var _a2, _b;
    this.endIndex = endIndex - 1;
    (_b = (_a2 = this.cbs).ontext) === null || _b === void 0 ? void 0 : _b.call(_a2, fromCodePoint(cp));
    this.startIndex = endIndex;
  }
  /**
   * Checks if the current tag is a void element. Override this if you want
   * to specify your own additional void elements.
   */
  isVoidElement(name) {
    return this.htmlMode && voidElements$1.has(name);
  }
  /** @internal */
  onopentagname(start, endIndex) {
    this.endIndex = endIndex;
    let name = this.getSlice(start, endIndex);
    if (this.lowerCaseTagNames) {
      name = name.toLowerCase();
    }
    this.emitOpenTag(name);
  }
  emitOpenTag(name) {
    var _a2, _b, _c, _d;
    this.openTagStart = this.startIndex;
    this.tagname = name;
    const impliesClose = this.htmlMode && openImpliesClose.get(name);
    if (impliesClose) {
      while (this.stack.length > 0 && impliesClose.has(this.stack[0])) {
        const element = this.stack.shift();
        (_b = (_a2 = this.cbs).onclosetag) === null || _b === void 0 ? void 0 : _b.call(_a2, element, true);
      }
    }
    if (!this.isVoidElement(name)) {
      this.stack.unshift(name);
      if (this.htmlMode) {
        if (foreignContextElements.has(name)) {
          this.foreignContext.unshift(true);
        } else if (htmlIntegrationElements.has(name)) {
          this.foreignContext.unshift(false);
        }
      }
    }
    (_d = (_c = this.cbs).onopentagname) === null || _d === void 0 ? void 0 : _d.call(_c, name);
    if (this.cbs.onopentag)
      this.attribs = {};
  }
  endOpenTag(isImplied) {
    var _a2, _b;
    this.startIndex = this.openTagStart;
    if (this.attribs) {
      (_b = (_a2 = this.cbs).onopentag) === null || _b === void 0 ? void 0 : _b.call(_a2, this.tagname, this.attribs, isImplied);
      this.attribs = null;
    }
    if (this.cbs.onclosetag && this.isVoidElement(this.tagname)) {
      this.cbs.onclosetag(this.tagname, true);
    }
    this.tagname = "";
  }
  /** @internal */
  onopentagend(endIndex) {
    this.endIndex = endIndex;
    this.endOpenTag(false);
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  onclosetag(start, endIndex) {
    var _a2, _b, _c, _d, _e, _f, _g, _h;
    this.endIndex = endIndex;
    let name = this.getSlice(start, endIndex);
    if (this.lowerCaseTagNames) {
      name = name.toLowerCase();
    }
    if (this.htmlMode && (foreignContextElements.has(name) || htmlIntegrationElements.has(name))) {
      this.foreignContext.shift();
    }
    if (!this.isVoidElement(name)) {
      const pos = this.stack.indexOf(name);
      if (pos !== -1) {
        for (let index2 = 0; index2 <= pos; index2++) {
          const element = this.stack.shift();
          (_b = (_a2 = this.cbs).onclosetag) === null || _b === void 0 ? void 0 : _b.call(_a2, element, index2 !== pos);
        }
      } else if (this.htmlMode && name === "p") {
        this.emitOpenTag("p");
        this.closeCurrentTag(true);
      }
    } else if (this.htmlMode && name === "br") {
      (_d = (_c = this.cbs).onopentagname) === null || _d === void 0 ? void 0 : _d.call(_c, "br");
      (_f = (_e = this.cbs).onopentag) === null || _f === void 0 ? void 0 : _f.call(_e, "br", {}, true);
      (_h = (_g = this.cbs).onclosetag) === null || _h === void 0 ? void 0 : _h.call(_g, "br", false);
    }
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  onselfclosingtag(endIndex) {
    this.endIndex = endIndex;
    if (this.recognizeSelfClosing || this.foreignContext[0]) {
      this.closeCurrentTag(false);
      this.startIndex = endIndex + 1;
    } else {
      this.onopentagend(endIndex);
    }
  }
  closeCurrentTag(isOpenImplied) {
    var _a2, _b;
    const name = this.tagname;
    this.endOpenTag(isOpenImplied);
    if (this.stack[0] === name) {
      (_b = (_a2 = this.cbs).onclosetag) === null || _b === void 0 ? void 0 : _b.call(_a2, name, !isOpenImplied);
      this.stack.shift();
    }
  }
  /** @internal */
  onattribname(start, endIndex) {
    this.startIndex = start;
    const name = this.getSlice(start, endIndex);
    this.attribname = this.lowerCaseAttributeNames ? name.toLowerCase() : name;
  }
  /** @internal */
  onattribdata(start, endIndex) {
    this.attribvalue += this.getSlice(start, endIndex);
  }
  /** @internal */
  onattribentity(cp) {
    this.attribvalue += fromCodePoint(cp);
  }
  /** @internal */
  onattribend(quote, endIndex) {
    var _a2, _b;
    this.endIndex = endIndex;
    (_b = (_a2 = this.cbs).onattribute) === null || _b === void 0 ? void 0 : _b.call(_a2, this.attribname, this.attribvalue, quote === QuoteType.Double ? '"' : quote === QuoteType.Single ? "'" : quote === QuoteType.NoValue ? void 0 : null);
    if (this.attribs && !Object.prototype.hasOwnProperty.call(this.attribs, this.attribname)) {
      this.attribs[this.attribname] = this.attribvalue;
    }
    this.attribvalue = "";
  }
  getInstructionName(value2) {
    const index2 = value2.search(reNameEnd);
    let name = index2 < 0 ? value2 : value2.substr(0, index2);
    if (this.lowerCaseTagNames) {
      name = name.toLowerCase();
    }
    return name;
  }
  /** @internal */
  ondeclaration(start, endIndex) {
    this.endIndex = endIndex;
    const value2 = this.getSlice(start, endIndex);
    if (this.cbs.onprocessinginstruction) {
      const name = this.getInstructionName(value2);
      this.cbs.onprocessinginstruction(`!${name}`, `!${value2}`);
    }
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  onprocessinginstruction(start, endIndex) {
    this.endIndex = endIndex;
    const value2 = this.getSlice(start, endIndex);
    if (this.cbs.onprocessinginstruction) {
      const name = this.getInstructionName(value2);
      this.cbs.onprocessinginstruction(`?${name}`, `?${value2}`);
    }
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  oncomment(start, endIndex, offset) {
    var _a2, _b, _c, _d;
    this.endIndex = endIndex;
    (_b = (_a2 = this.cbs).oncomment) === null || _b === void 0 ? void 0 : _b.call(_a2, this.getSlice(start, endIndex - offset));
    (_d = (_c = this.cbs).oncommentend) === null || _d === void 0 ? void 0 : _d.call(_c);
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  oncdata(start, endIndex, offset) {
    var _a2, _b, _c, _d, _e, _f, _g, _h, _j, _k;
    this.endIndex = endIndex;
    const value2 = this.getSlice(start, endIndex - offset);
    if (!this.htmlMode || this.options.recognizeCDATA) {
      (_b = (_a2 = this.cbs).oncdatastart) === null || _b === void 0 ? void 0 : _b.call(_a2);
      (_d = (_c = this.cbs).ontext) === null || _d === void 0 ? void 0 : _d.call(_c, value2);
      (_f = (_e = this.cbs).oncdataend) === null || _f === void 0 ? void 0 : _f.call(_e);
    } else {
      (_h = (_g = this.cbs).oncomment) === null || _h === void 0 ? void 0 : _h.call(_g, `[CDATA[${value2}]]`);
      (_k = (_j = this.cbs).oncommentend) === null || _k === void 0 ? void 0 : _k.call(_j);
    }
    this.startIndex = endIndex + 1;
  }
  /** @internal */
  onend() {
    var _a2, _b;
    if (this.cbs.onclosetag) {
      this.endIndex = this.startIndex;
      for (let index2 = 0; index2 < this.stack.length; index2++) {
        this.cbs.onclosetag(this.stack[index2], true);
      }
    }
    (_b = (_a2 = this.cbs).onend) === null || _b === void 0 ? void 0 : _b.call(_a2);
  }
  /**
   * Resets the parser to a blank state, ready to parse a new HTML document
   */
  reset() {
    var _a2, _b, _c, _d;
    (_b = (_a2 = this.cbs).onreset) === null || _b === void 0 ? void 0 : _b.call(_a2);
    this.tokenizer.reset();
    this.tagname = "";
    this.attribname = "";
    this.attribs = null;
    this.stack.length = 0;
    this.startIndex = 0;
    this.endIndex = 0;
    (_d = (_c = this.cbs).onparserinit) === null || _d === void 0 ? void 0 : _d.call(_c, this);
    this.buffers.length = 0;
    this.foreignContext.length = 0;
    this.foreignContext.unshift(!this.htmlMode);
    this.bufferOffset = 0;
    this.writeIndex = 0;
    this.ended = false;
  }
  /**
   * Resets the parser, then parses a complete document and
   * pushes it to the handler.
   *
   * @param data Document to parse.
   */
  parseComplete(data) {
    this.reset();
    this.end(data);
  }
  getSlice(start, end) {
    while (start - this.bufferOffset >= this.buffers[0].length) {
      this.shiftBuffer();
    }
    let slice = this.buffers[0].slice(start - this.bufferOffset, end - this.bufferOffset);
    while (end - this.bufferOffset > this.buffers[0].length) {
      this.shiftBuffer();
      slice += this.buffers[0].slice(0, end - this.bufferOffset);
    }
    return slice;
  }
  shiftBuffer() {
    this.bufferOffset += this.buffers[0].length;
    this.writeIndex--;
    this.buffers.shift();
  }
  /**
   * Parses a chunk of data and calls the corresponding callbacks.
   *
   * @param chunk Chunk to parse.
   */
  write(chunk) {
    var _a2, _b;
    if (this.ended) {
      (_b = (_a2 = this.cbs).onerror) === null || _b === void 0 ? void 0 : _b.call(_a2, new Error(".write() after done!"));
      return;
    }
    this.buffers.push(chunk);
    if (this.tokenizer.running) {
      this.tokenizer.write(chunk);
      this.writeIndex++;
    }
  }
  /**
   * Parses the end of the buffer and clears the stack, calls onend.
   *
   * @param chunk Optional final chunk to parse.
   */
  end(chunk) {
    var _a2, _b;
    if (this.ended) {
      (_b = (_a2 = this.cbs).onerror) === null || _b === void 0 ? void 0 : _b.call(_a2, new Error(".end() after done!"));
      return;
    }
    if (chunk)
      this.write(chunk);
    this.ended = true;
    this.tokenizer.end();
  }
  /**
   * Pauses parsing. The parser won't emit events until `resume` is called.
   */
  pause() {
    this.tokenizer.pause();
  }
  /**
   * Resumes parsing after `pause` was called.
   */
  resume() {
    this.tokenizer.resume();
    while (this.tokenizer.running && this.writeIndex < this.buffers.length) {
      this.tokenizer.write(this.buffers[this.writeIndex++]);
    }
    if (this.ended)
      this.tokenizer.end();
  }
  /**
   * Alias of `write`, for backwards compatibility.
   *
   * @param chunk Chunk to parse.
   * @deprecated
   */
  parseChunk(chunk) {
    this.write(chunk);
  }
  /**
   * Alias of `end`, for backwards compatibility.
   *
   * @param chunk Optional final chunk to parse.
   * @deprecated
   */
  done(chunk) {
    this.end(chunk);
  }
};
var ElementType;
(function(ElementType2) {
  ElementType2["Root"] = "root";
  ElementType2["Text"] = "text";
  ElementType2["Directive"] = "directive";
  ElementType2["Comment"] = "comment";
  ElementType2["Script"] = "script";
  ElementType2["Style"] = "style";
  ElementType2["Tag"] = "tag";
  ElementType2["CDATA"] = "cdata";
  ElementType2["Doctype"] = "doctype";
})(ElementType || (ElementType = {}));
function isTag$2(elem) {
  return elem.type === ElementType.Tag || elem.type === ElementType.Script || elem.type === ElementType.Style;
}
var Root = ElementType.Root;
var Text$3 = ElementType.Text;
var Directive = ElementType.Directive;
var Comment$3 = ElementType.Comment;
var Script = ElementType.Script;
var Style = ElementType.Style;
var Tag = ElementType.Tag;
var CDATA$1 = ElementType.CDATA;
var Doctype = ElementType.Doctype;
var index = /* @__PURE__ */ Object.freeze({
  __proto__: null,
  CDATA: CDATA$1,
  Comment: Comment$3,
  Directive,
  Doctype,
  get ElementType() {
    return ElementType;
  },
  Root,
  Script,
  Style,
  Tag,
  Text: Text$3,
  isTag: isTag$2
});
var Node$2 = class Node {
  constructor() {
    this.parent = null;
    this.prev = null;
    this.next = null;
    this.startIndex = null;
    this.endIndex = null;
  }
  // Read-write aliases for properties
  /**
   * Same as {@link parent}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get parentNode() {
    return this.parent;
  }
  set parentNode(parent) {
    this.parent = parent;
  }
  /**
   * Same as {@link prev}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get previousSibling() {
    return this.prev;
  }
  set previousSibling(prev) {
    this.prev = prev;
  }
  /**
   * Same as {@link next}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get nextSibling() {
    return this.next;
  }
  set nextSibling(next) {
    this.next = next;
  }
  /**
   * Clone this node, and optionally its children.
   *
   * @param recursive Clone child nodes as well.
   * @returns A clone of the node.
   */
  cloneNode(recursive = false) {
    return cloneNode(this, recursive);
  }
};
var DataNode = class extends Node$2 {
  /**
   * @param data The content of the data node
   */
  constructor(data) {
    super();
    this.data = data;
  }
  /**
   * Same as {@link data}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get nodeValue() {
    return this.data;
  }
  set nodeValue(data) {
    this.data = data;
  }
};
var Text$2 = class Text extends DataNode {
  constructor() {
    super(...arguments);
    this.type = ElementType.Text;
  }
  get nodeType() {
    return 3;
  }
};
var Comment$2 = class Comment extends DataNode {
  constructor() {
    super(...arguments);
    this.type = ElementType.Comment;
  }
  get nodeType() {
    return 8;
  }
};
var ProcessingInstruction = class extends DataNode {
  constructor(name, data) {
    super(data);
    this.name = name;
    this.type = ElementType.Directive;
  }
  get nodeType() {
    return 1;
  }
};
var NodeWithChildren = class extends Node$2 {
  /**
   * @param children Children of the node. Only certain node types can have children.
   */
  constructor(children) {
    super();
    this.children = children;
  }
  // Aliases
  /** First child of the node. */
  get firstChild() {
    var _a2;
    return (_a2 = this.children[0]) !== null && _a2 !== void 0 ? _a2 : null;
  }
  /** Last child of the node. */
  get lastChild() {
    return this.children.length > 0 ? this.children[this.children.length - 1] : null;
  }
  /**
   * Same as {@link children}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get childNodes() {
    return this.children;
  }
  set childNodes(children) {
    this.children = children;
  }
};
var CDATA = class extends NodeWithChildren {
  constructor() {
    super(...arguments);
    this.type = ElementType.CDATA;
  }
  get nodeType() {
    return 4;
  }
};
var Document$2 = class Document extends NodeWithChildren {
  constructor() {
    super(...arguments);
    this.type = ElementType.Root;
  }
  get nodeType() {
    return 9;
  }
};
var Element$2 = class Element extends NodeWithChildren {
  /**
   * @param name Name of the tag, eg. `div`, `span`.
   * @param attribs Object mapping attribute names to attribute values.
   * @param children Children of the node.
   */
  constructor(name, attribs, children = [], type = name === "script" ? ElementType.Script : name === "style" ? ElementType.Style : ElementType.Tag) {
    super(children);
    this.name = name;
    this.attribs = attribs;
    this.type = type;
  }
  get nodeType() {
    return 1;
  }
  // DOM Level 1 aliases
  /**
   * Same as {@link name}.
   * [DOM spec](https://dom.spec.whatwg.org)-compatible alias.
   */
  get tagName() {
    return this.name;
  }
  set tagName(name) {
    this.name = name;
  }
  get attributes() {
    return Object.keys(this.attribs).map((name) => {
      var _a2, _b;
      return {
        name,
        value: this.attribs[name],
        namespace: (_a2 = this["x-attribsNamespace"]) === null || _a2 === void 0 ? void 0 : _a2[name],
        prefix: (_b = this["x-attribsPrefix"]) === null || _b === void 0 ? void 0 : _b[name]
      };
    });
  }
};
function isTag$1(node) {
  return isTag$2(node);
}
function isCDATA(node) {
  return node.type === ElementType.CDATA;
}
function isText(node) {
  return node.type === ElementType.Text;
}
function isComment(node) {
  return node.type === ElementType.Comment;
}
function isDirective(node) {
  return node.type === ElementType.Directive;
}
function isDocument(node) {
  return node.type === ElementType.Root;
}
function hasChildren(node) {
  return Object.prototype.hasOwnProperty.call(node, "children");
}
function cloneNode(node, recursive = false) {
  let result;
  if (isText(node)) {
    result = new Text$2(node.data);
  } else if (isComment(node)) {
    result = new Comment$2(node.data);
  } else if (isTag$1(node)) {
    const children = recursive ? cloneChildren(node.children) : [];
    const clone2 = new Element$2(node.name, { ...node.attribs }, children);
    children.forEach((child) => child.parent = clone2);
    if (node.namespace != null) {
      clone2.namespace = node.namespace;
    }
    if (node["x-attribsNamespace"]) {
      clone2["x-attribsNamespace"] = { ...node["x-attribsNamespace"] };
    }
    if (node["x-attribsPrefix"]) {
      clone2["x-attribsPrefix"] = { ...node["x-attribsPrefix"] };
    }
    result = clone2;
  } else if (isCDATA(node)) {
    const children = recursive ? cloneChildren(node.children) : [];
    const clone2 = new CDATA(children);
    children.forEach((child) => child.parent = clone2);
    result = clone2;
  } else if (isDocument(node)) {
    const children = recursive ? cloneChildren(node.children) : [];
    const clone2 = new Document$2(children);
    children.forEach((child) => child.parent = clone2);
    if (node["x-mode"]) {
      clone2["x-mode"] = node["x-mode"];
    }
    result = clone2;
  } else if (isDirective(node)) {
    const instruction = new ProcessingInstruction(node.name, node.data);
    if (node["x-name"] != null) {
      instruction["x-name"] = node["x-name"];
      instruction["x-publicId"] = node["x-publicId"];
      instruction["x-systemId"] = node["x-systemId"];
    }
    result = instruction;
  } else {
    throw new Error(`Not implemented yet: ${node.type}`);
  }
  result.startIndex = node.startIndex;
  result.endIndex = node.endIndex;
  if (node.sourceCodeLocation != null) {
    result.sourceCodeLocation = node.sourceCodeLocation;
  }
  return result;
}
function cloneChildren(childs) {
  const children = childs.map((child) => cloneNode(child, true));
  for (let i = 1; i < children.length; i++) {
    children[i].prev = children[i - 1];
    children[i - 1].next = children[i];
  }
  return children;
}
var defaultOpts = {
  withStartIndices: false,
  withEndIndices: false,
  xmlMode: false
};
var DomHandler = class {
  /**
   * @param callback Called once parsing has completed.
   * @param options Settings for the handler.
   * @param elementCB Callback whenever a tag is closed.
   */
  constructor(callback, options, elementCB) {
    this.dom = [];
    this.root = new Document$2(this.dom);
    this.done = false;
    this.tagStack = [this.root];
    this.lastNode = null;
    this.parser = null;
    if (typeof options === "function") {
      elementCB = options;
      options = defaultOpts;
    }
    if (typeof callback === "object") {
      options = callback;
      callback = void 0;
    }
    this.callback = callback !== null && callback !== void 0 ? callback : null;
    this.options = options !== null && options !== void 0 ? options : defaultOpts;
    this.elementCB = elementCB !== null && elementCB !== void 0 ? elementCB : null;
  }
  onparserinit(parser) {
    this.parser = parser;
  }
  // Resets the handler back to starting state
  onreset() {
    this.dom = [];
    this.root = new Document$2(this.dom);
    this.done = false;
    this.tagStack = [this.root];
    this.lastNode = null;
    this.parser = null;
  }
  // Signals the handler that parsing is done
  onend() {
    if (this.done)
      return;
    this.done = true;
    this.parser = null;
    this.handleCallback(null);
  }
  onerror(error) {
    this.handleCallback(error);
  }
  onclosetag() {
    this.lastNode = null;
    const elem = this.tagStack.pop();
    if (this.options.withEndIndices) {
      elem.endIndex = this.parser.endIndex;
    }
    if (this.elementCB)
      this.elementCB(elem);
  }
  onopentag(name, attribs) {
    const type = this.options.xmlMode ? ElementType.Tag : void 0;
    const element = new Element$2(name, attribs, void 0, type);
    this.addNode(element);
    this.tagStack.push(element);
  }
  ontext(data) {
    const { lastNode } = this;
    if (lastNode && lastNode.type === ElementType.Text) {
      lastNode.data += data;
      if (this.options.withEndIndices) {
        lastNode.endIndex = this.parser.endIndex;
      }
    } else {
      const node = new Text$2(data);
      this.addNode(node);
      this.lastNode = node;
    }
  }
  oncomment(data) {
    if (this.lastNode && this.lastNode.type === ElementType.Comment) {
      this.lastNode.data += data;
      return;
    }
    const node = new Comment$2(data);
    this.addNode(node);
    this.lastNode = node;
  }
  oncommentend() {
    this.lastNode = null;
  }
  oncdatastart() {
    const text = new Text$2("");
    const node = new CDATA([text]);
    this.addNode(node);
    text.parent = node;
    this.lastNode = text;
  }
  oncdataend() {
    this.lastNode = null;
  }
  onprocessinginstruction(name, data) {
    const node = new ProcessingInstruction(name, data);
    this.addNode(node);
  }
  handleCallback(error) {
    if (typeof this.callback === "function") {
      this.callback(error, this.dom);
    } else if (error) {
      throw error;
    }
  }
  addNode(node) {
    const parent = this.tagStack[this.tagStack.length - 1];
    const previousSibling2 = parent.children[parent.children.length - 1];
    if (this.options.withStartIndices) {
      node.startIndex = this.parser.startIndex;
    }
    if (this.options.withEndIndices) {
      node.endIndex = this.parser.endIndex;
    }
    parent.children.push(node);
    if (previousSibling2) {
      node.prev = previousSibling2;
      previousSibling2.next = node;
    }
    node.parent = parent;
    this.lastNode = null;
  }
};
var xmlReplacer = /["&'<>$\x80-\uFFFF]/g;
var xmlCodeMap = /* @__PURE__ */ new Map([
  [34, "&quot;"],
  [38, "&amp;"],
  [39, "&apos;"],
  [60, "&lt;"],
  [62, "&gt;"]
]);
var getCodePoint = (
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
  String.prototype.codePointAt != null ? (str, index2) => str.codePointAt(index2) : (
    // http://mathiasbynens.be/notes/javascript-encoding#surrogate-formulae
    (c, index2) => (c.charCodeAt(index2) & 64512) === 55296 ? (c.charCodeAt(index2) - 55296) * 1024 + c.charCodeAt(index2 + 1) - 56320 + 65536 : c.charCodeAt(index2)
  )
);
function encodeXML(str) {
  let ret = "";
  let lastIdx = 0;
  let match;
  while ((match = xmlReplacer.exec(str)) !== null) {
    const i = match.index;
    const char = str.charCodeAt(i);
    const next = xmlCodeMap.get(char);
    if (next !== void 0) {
      ret += str.substring(lastIdx, i) + next;
      lastIdx = i + 1;
    } else {
      ret += `${str.substring(lastIdx, i)}&#x${getCodePoint(str, i).toString(16)};`;
      lastIdx = xmlReplacer.lastIndex += Number((char & 64512) === 55296);
    }
  }
  return ret + str.substr(lastIdx);
}
function getEscaper(regex, map) {
  return function escape2(data) {
    let match;
    let lastIdx = 0;
    let result = "";
    while (match = regex.exec(data)) {
      if (lastIdx !== match.index) {
        result += data.substring(lastIdx, match.index);
      }
      result += map.get(match[0].charCodeAt(0));
      lastIdx = match.index + 1;
    }
    return result + data.substring(lastIdx);
  };
}
var escapeAttribute = getEscaper(/["&\u00A0]/g, /* @__PURE__ */ new Map([
  [34, "&quot;"],
  [38, "&amp;"],
  [160, "&nbsp;"]
]));
var escapeText = getEscaper(/[&<>\u00A0]/g, /* @__PURE__ */ new Map([
  [38, "&amp;"],
  [60, "&lt;"],
  [62, "&gt;"],
  [160, "&nbsp;"]
]));
var elementNames = new Map([
  "altGlyph",
  "altGlyphDef",
  "altGlyphItem",
  "animateColor",
  "animateMotion",
  "animateTransform",
  "clipPath",
  "feBlend",
  "feColorMatrix",
  "feComponentTransfer",
  "feComposite",
  "feConvolveMatrix",
  "feDiffuseLighting",
  "feDisplacementMap",
  "feDistantLight",
  "feDropShadow",
  "feFlood",
  "feFuncA",
  "feFuncB",
  "feFuncG",
  "feFuncR",
  "feGaussianBlur",
  "feImage",
  "feMerge",
  "feMergeNode",
  "feMorphology",
  "feOffset",
  "fePointLight",
  "feSpecularLighting",
  "feSpotLight",
  "feTile",
  "feTurbulence",
  "foreignObject",
  "glyphRef",
  "linearGradient",
  "radialGradient",
  "textPath"
].map((val) => [val.toLowerCase(), val]));
var attributeNames = new Map([
  "definitionURL",
  "attributeName",
  "attributeType",
  "baseFrequency",
  "baseProfile",
  "calcMode",
  "clipPathUnits",
  "diffuseConstant",
  "edgeMode",
  "filterUnits",
  "glyphRef",
  "gradientTransform",
  "gradientUnits",
  "kernelMatrix",
  "kernelUnitLength",
  "keyPoints",
  "keySplines",
  "keyTimes",
  "lengthAdjust",
  "limitingConeAngle",
  "markerHeight",
  "markerUnits",
  "markerWidth",
  "maskContentUnits",
  "maskUnits",
  "numOctaves",
  "pathLength",
  "patternContentUnits",
  "patternTransform",
  "patternUnits",
  "pointsAtX",
  "pointsAtY",
  "pointsAtZ",
  "preserveAlpha",
  "preserveAspectRatio",
  "primitiveUnits",
  "refX",
  "refY",
  "repeatCount",
  "repeatDur",
  "requiredExtensions",
  "requiredFeatures",
  "specularConstant",
  "specularExponent",
  "spreadMethod",
  "startOffset",
  "stdDeviation",
  "stitchTiles",
  "surfaceScale",
  "systemLanguage",
  "tableValues",
  "targetX",
  "targetY",
  "textLength",
  "viewBox",
  "viewTarget",
  "xChannelSelector",
  "yChannelSelector",
  "zoomAndPan"
].map((val) => [val.toLowerCase(), val]));
var unencodedElements = /* @__PURE__ */ new Set([
  "style",
  "script",
  "xmp",
  "iframe",
  "noembed",
  "noframes",
  "plaintext",
  "noscript"
]);
function replaceQuotes(value2) {
  return value2.replace(/"/g, "&quot;");
}
function formatAttributes(attributes2, opts) {
  var _a2;
  if (!attributes2)
    return;
  const encode = ((_a2 = opts.encodeEntities) !== null && _a2 !== void 0 ? _a2 : opts.decodeEntities) === false ? replaceQuotes : opts.xmlMode || opts.encodeEntities !== "utf8" ? encodeXML : escapeAttribute;
  return Object.keys(attributes2).map((key2) => {
    var _a3, _b;
    const value2 = (_a3 = attributes2[key2]) !== null && _a3 !== void 0 ? _a3 : "";
    if (opts.xmlMode === "foreign") {
      key2 = (_b = attributeNames.get(key2)) !== null && _b !== void 0 ? _b : key2;
    }
    if (!opts.emptyAttrs && !opts.xmlMode && value2 === "") {
      return key2;
    }
    return `${key2}="${encode(value2)}"`;
  }).join(" ");
}
var singleTag = /* @__PURE__ */ new Set([
  "area",
  "base",
  "basefont",
  "br",
  "col",
  "command",
  "embed",
  "frame",
  "hr",
  "img",
  "input",
  "isindex",
  "keygen",
  "link",
  "meta",
  "param",
  "source",
  "track",
  "wbr"
]);
function render(node, options = {}) {
  const nodes = "length" in node ? node : [node];
  let output = "";
  for (let i = 0; i < nodes.length; i++) {
    output += renderNode(nodes[i], options);
  }
  return output;
}
function renderNode(node, options) {
  switch (node.type) {
    case Root:
      return render(node.children, options);
    // @ts-expect-error We don't use `Doctype` yet
    case Doctype:
    case Directive:
      return renderDirective(node);
    case Comment$3:
      return renderComment(node);
    case CDATA$1:
      return renderCdata(node);
    case Script:
    case Style:
    case Tag:
      return renderTag(node, options);
    case Text$3:
      return renderText(node, options);
  }
}
var foreignModeIntegrationPoints = /* @__PURE__ */ new Set([
  "mi",
  "mo",
  "mn",
  "ms",
  "mtext",
  "annotation-xml",
  "foreignObject",
  "desc",
  "title"
]);
var foreignElements = /* @__PURE__ */ new Set(["svg", "math"]);
function renderTag(elem, opts) {
  var _a2;
  if (opts.xmlMode === "foreign") {
    elem.name = (_a2 = elementNames.get(elem.name)) !== null && _a2 !== void 0 ? _a2 : elem.name;
    if (elem.parent && foreignModeIntegrationPoints.has(elem.parent.name)) {
      opts = { ...opts, xmlMode: false };
    }
  }
  if (!opts.xmlMode && foreignElements.has(elem.name)) {
    opts = { ...opts, xmlMode: "foreign" };
  }
  let tag = `<${elem.name}`;
  const attribs = formatAttributes(elem.attribs, opts);
  if (attribs) {
    tag += ` ${attribs}`;
  }
  if (elem.children.length === 0 && (opts.xmlMode ? (
    // In XML mode or foreign mode, and user hasn't explicitly turned off self-closing tags
    opts.selfClosingTags !== false
  ) : (
    // User explicitly asked for self-closing tags, even in HTML mode
    opts.selfClosingTags && singleTag.has(elem.name)
  ))) {
    if (!opts.xmlMode)
      tag += " ";
    tag += "/>";
  } else {
    tag += ">";
    if (elem.children.length > 0) {
      tag += render(elem.children, opts);
    }
    if (opts.xmlMode || !singleTag.has(elem.name)) {
      tag += `</${elem.name}>`;
    }
  }
  return tag;
}
function renderDirective(elem) {
  return `<${elem.data}>`;
}
function renderText(elem, opts) {
  var _a2;
  let data = elem.data || "";
  if (((_a2 = opts.encodeEntities) !== null && _a2 !== void 0 ? _a2 : opts.decodeEntities) !== false && !(!opts.xmlMode && elem.parent && unencodedElements.has(elem.parent.name))) {
    data = opts.xmlMode || opts.encodeEntities !== "utf8" ? encodeXML(data) : escapeText(data);
  }
  return data;
}
function renderCdata(elem) {
  return `<![CDATA[${elem.children[0].data}]]>`;
}
function renderComment(elem) {
  return `<!--${elem.data}-->`;
}
function getOuterHTML(node, options) {
  return render(node, options);
}
function getInnerHTML(node, options) {
  return hasChildren(node) ? node.children.map((node2) => getOuterHTML(node2, options)).join("") : "";
}
function getText$1(node) {
  if (Array.isArray(node))
    return node.map(getText$1).join("");
  if (isTag$1(node))
    return node.name === "br" ? "\n" : getText$1(node.children);
  if (isCDATA(node))
    return getText$1(node.children);
  if (isText(node))
    return node.data;
  return "";
}
function textContent(node) {
  if (Array.isArray(node))
    return node.map(textContent).join("");
  if (hasChildren(node) && !isComment(node)) {
    return textContent(node.children);
  }
  if (isText(node))
    return node.data;
  return "";
}
function innerText(node) {
  if (Array.isArray(node))
    return node.map(innerText).join("");
  if (hasChildren(node) && (node.type === ElementType.Tag || isCDATA(node))) {
    return innerText(node.children);
  }
  if (isText(node))
    return node.data;
  return "";
}
function getChildren$1(elem) {
  return hasChildren(elem) ? elem.children : [];
}
function getParent$1(elem) {
  return elem.parent || null;
}
function getSiblings$1(elem) {
  const parent = getParent$1(elem);
  if (parent != null)
    return getChildren$1(parent);
  const siblings = [elem];
  let { prev, next } = elem;
  while (prev != null) {
    siblings.unshift(prev);
    ({ prev } = prev);
  }
  while (next != null) {
    siblings.push(next);
    ({ next } = next);
  }
  return siblings;
}
function getAttributeValue$1(elem, name) {
  var _a2;
  return (_a2 = elem.attribs) === null || _a2 === void 0 ? void 0 : _a2[name];
}
function hasAttrib$1(elem, name) {
  return elem.attribs != null && Object.prototype.hasOwnProperty.call(elem.attribs, name) && elem.attribs[name] != null;
}
function getName$1(elem) {
  return elem.name;
}
function nextElementSibling$1(elem) {
  let { next } = elem;
  while (next !== null && !isTag$1(next))
    ({ next } = next);
  return next;
}
function prevElementSibling(elem) {
  let { prev } = elem;
  while (prev !== null && !isTag$1(prev))
    ({ prev } = prev);
  return prev;
}
function removeElement(elem) {
  if (elem.prev)
    elem.prev.next = elem.next;
  if (elem.next)
    elem.next.prev = elem.prev;
  if (elem.parent) {
    const childs = elem.parent.children;
    const childsIndex = childs.lastIndexOf(elem);
    if (childsIndex >= 0) {
      childs.splice(childsIndex, 1);
    }
  }
  elem.next = null;
  elem.prev = null;
  elem.parent = null;
}
function replaceElement(elem, replacement) {
  const prev = replacement.prev = elem.prev;
  if (prev) {
    prev.next = replacement;
  }
  const next = replacement.next = elem.next;
  if (next) {
    next.prev = replacement;
  }
  const parent = replacement.parent = elem.parent;
  if (parent) {
    const childs = parent.children;
    childs[childs.lastIndexOf(elem)] = replacement;
    elem.parent = null;
  }
}
function appendChild(parent, child) {
  removeElement(child);
  child.next = null;
  child.parent = parent;
  if (parent.children.push(child) > 1) {
    const sibling = parent.children[parent.children.length - 2];
    sibling.next = child;
    child.prev = sibling;
  } else {
    child.prev = null;
  }
}
function append$2(elem, next) {
  removeElement(next);
  const { parent } = elem;
  const currNext = elem.next;
  next.next = currNext;
  next.prev = elem;
  elem.next = next;
  next.parent = parent;
  if (currNext) {
    currNext.prev = next;
    if (parent) {
      const childs = parent.children;
      childs.splice(childs.lastIndexOf(currNext), 0, next);
    }
  } else if (parent) {
    parent.children.push(next);
  }
}
function prependChild(parent, child) {
  removeElement(child);
  child.parent = parent;
  child.prev = null;
  if (parent.children.unshift(child) !== 1) {
    const sibling = parent.children[1];
    sibling.prev = child;
    child.next = sibling;
  } else {
    child.next = null;
  }
}
function prepend(elem, prev) {
  removeElement(prev);
  const { parent } = elem;
  if (parent) {
    const childs = parent.children;
    childs.splice(childs.indexOf(elem), 0, prev);
  }
  if (elem.prev) {
    elem.prev.next = prev;
  }
  prev.parent = parent;
  prev.prev = elem.prev;
  prev.next = elem;
  elem.prev = prev;
}
function filter(test, node, recurse = true, limit = Infinity) {
  return find(test, Array.isArray(node) ? node : [node], recurse, limit);
}
function find(test, nodes, recurse, limit) {
  const result = [];
  const nodeStack = [Array.isArray(nodes) ? nodes : [nodes]];
  const indexStack = [0];
  for (; ; ) {
    if (indexStack[0] >= nodeStack[0].length) {
      if (indexStack.length === 1) {
        return result;
      }
      nodeStack.shift();
      indexStack.shift();
      continue;
    }
    const elem = nodeStack[0][indexStack[0]++];
    if (test(elem)) {
      result.push(elem);
      if (--limit <= 0)
        return result;
    }
    if (recurse && hasChildren(elem) && elem.children.length > 0) {
      indexStack.unshift(0);
      nodeStack.unshift(elem.children);
    }
  }
}
function findOneChild(test, nodes) {
  return nodes.find(test);
}
function findOne$1(test, nodes, recurse = true) {
  const searchedNodes = Array.isArray(nodes) ? nodes : [nodes];
  for (let i = 0; i < searchedNodes.length; i++) {
    const node = searchedNodes[i];
    if (isTag$1(node) && test(node)) {
      return node;
    }
    if (recurse && hasChildren(node) && node.children.length > 0) {
      const found = findOne$1(test, node.children, true);
      if (found)
        return found;
    }
  }
  return null;
}
function existsOne$1(test, nodes) {
  return (Array.isArray(nodes) ? nodes : [nodes]).some((node) => isTag$1(node) && test(node) || hasChildren(node) && existsOne$1(test, node.children));
}
function findAll$1(test, nodes) {
  const result = [];
  const nodeStack = [Array.isArray(nodes) ? nodes : [nodes]];
  const indexStack = [0];
  for (; ; ) {
    if (indexStack[0] >= nodeStack[0].length) {
      if (nodeStack.length === 1) {
        return result;
      }
      nodeStack.shift();
      indexStack.shift();
      continue;
    }
    const elem = nodeStack[0][indexStack[0]++];
    if (isTag$1(elem) && test(elem))
      result.push(elem);
    if (hasChildren(elem) && elem.children.length > 0) {
      indexStack.unshift(0);
      nodeStack.unshift(elem.children);
    }
  }
}
var Checks = {
  tag_name(name) {
    if (typeof name === "function") {
      return (elem) => isTag$1(elem) && name(elem.name);
    } else if (name === "*") {
      return isTag$1;
    }
    return (elem) => isTag$1(elem) && elem.name === name;
  },
  tag_type(type) {
    if (typeof type === "function") {
      return (elem) => type(elem.type);
    }
    return (elem) => elem.type === type;
  },
  tag_contains(data) {
    if (typeof data === "function") {
      return (elem) => isText(elem) && data(elem.data);
    }
    return (elem) => isText(elem) && elem.data === data;
  }
};
function getAttribCheck(attrib, value2) {
  if (typeof value2 === "function") {
    return (elem) => isTag$1(elem) && value2(elem.attribs[attrib]);
  }
  return (elem) => isTag$1(elem) && elem.attribs[attrib] === value2;
}
function combineFuncs(a, b) {
  return (elem) => a(elem) || b(elem);
}
function compileTest(options) {
  const funcs = Object.keys(options).map((key2) => {
    const value2 = options[key2];
    return Object.prototype.hasOwnProperty.call(Checks, key2) ? Checks[key2](value2) : getAttribCheck(key2, value2);
  });
  return funcs.length === 0 ? null : funcs.reduce(combineFuncs);
}
function testElement(options, node) {
  const test = compileTest(options);
  return test ? test(node) : true;
}
function getElements(options, nodes, recurse, limit = Infinity) {
  const test = compileTest(options);
  return test ? filter(test, nodes, recurse, limit) : [];
}
function getElementById(id2, nodes, recurse = true) {
  if (!Array.isArray(nodes))
    nodes = [nodes];
  return findOne$1(getAttribCheck("id", id2), nodes, recurse);
}
function getElementsByTagName(tagName2, nodes, recurse = true, limit = Infinity) {
  return filter(Checks["tag_name"](tagName2), nodes, recurse, limit);
}
function getElementsByClassName(className, nodes, recurse = true, limit = Infinity) {
  return filter(getAttribCheck("class", className), nodes, recurse, limit);
}
function getElementsByTagType(type, nodes, recurse = true, limit = Infinity) {
  return filter(Checks["tag_type"](type), nodes, recurse, limit);
}
function removeSubsets$1(nodes) {
  let idx = nodes.length;
  while (--idx >= 0) {
    const node = nodes[idx];
    if (idx > 0 && nodes.lastIndexOf(node, idx - 1) >= 0) {
      nodes.splice(idx, 1);
      continue;
    }
    for (let ancestor = node.parent; ancestor; ancestor = ancestor.parent) {
      if (nodes.includes(ancestor)) {
        nodes.splice(idx, 1);
        break;
      }
    }
  }
  return nodes;
}
var DocumentPosition;
(function(DocumentPosition2) {
  DocumentPosition2[DocumentPosition2["DISCONNECTED"] = 1] = "DISCONNECTED";
  DocumentPosition2[DocumentPosition2["PRECEDING"] = 2] = "PRECEDING";
  DocumentPosition2[DocumentPosition2["FOLLOWING"] = 4] = "FOLLOWING";
  DocumentPosition2[DocumentPosition2["CONTAINS"] = 8] = "CONTAINS";
  DocumentPosition2[DocumentPosition2["CONTAINED_BY"] = 16] = "CONTAINED_BY";
})(DocumentPosition || (DocumentPosition = {}));
function compareDocumentPosition(nodeA, nodeB) {
  const aParents = [];
  const bParents = [];
  if (nodeA === nodeB) {
    return 0;
  }
  let current = hasChildren(nodeA) ? nodeA : nodeA.parent;
  while (current) {
    aParents.unshift(current);
    current = current.parent;
  }
  current = hasChildren(nodeB) ? nodeB : nodeB.parent;
  while (current) {
    bParents.unshift(current);
    current = current.parent;
  }
  const maxIdx = Math.min(aParents.length, bParents.length);
  let idx = 0;
  while (idx < maxIdx && aParents[idx] === bParents[idx]) {
    idx++;
  }
  if (idx === 0) {
    return DocumentPosition.DISCONNECTED;
  }
  const sharedParent = aParents[idx - 1];
  const siblings = sharedParent.children;
  const aSibling = aParents[idx];
  const bSibling = bParents[idx];
  if (siblings.indexOf(aSibling) > siblings.indexOf(bSibling)) {
    if (sharedParent === nodeB) {
      return DocumentPosition.FOLLOWING | DocumentPosition.CONTAINED_BY;
    }
    return DocumentPosition.FOLLOWING;
  }
  if (sharedParent === nodeA) {
    return DocumentPosition.PRECEDING | DocumentPosition.CONTAINS;
  }
  return DocumentPosition.PRECEDING;
}
function uniqueSort(nodes) {
  nodes = nodes.filter((node, i, arr) => !arr.includes(node, i + 1));
  nodes.sort((a, b) => {
    const relative = compareDocumentPosition(a, b);
    if (relative & DocumentPosition.PRECEDING) {
      return -1;
    } else if (relative & DocumentPosition.FOLLOWING) {
      return 1;
    }
    return 0;
  });
  return nodes;
}
function getFeed(doc) {
  const feedRoot = getOneElement(isValidFeed, doc);
  return !feedRoot ? null : feedRoot.name === "feed" ? getAtomFeed(feedRoot) : getRssFeed(feedRoot);
}
function getAtomFeed(feedRoot) {
  var _a2;
  const childs = feedRoot.children;
  const feed = {
    type: "atom",
    items: getElementsByTagName("entry", childs).map((item) => {
      var _a3;
      const { children } = item;
      const entry = { media: getMediaElements(children) };
      addConditionally(entry, "id", "id", children);
      addConditionally(entry, "title", "title", children);
      const href2 = (_a3 = getOneElement("link", children)) === null || _a3 === void 0 ? void 0 : _a3.attribs["href"];
      if (href2) {
        entry.link = href2;
      }
      const description = fetch2("summary", children) || fetch2("content", children);
      if (description) {
        entry.description = description;
      }
      const pubDate = fetch2("updated", children);
      if (pubDate) {
        entry.pubDate = new Date(pubDate);
      }
      return entry;
    })
  };
  addConditionally(feed, "id", "id", childs);
  addConditionally(feed, "title", "title", childs);
  const href = (_a2 = getOneElement("link", childs)) === null || _a2 === void 0 ? void 0 : _a2.attribs["href"];
  if (href) {
    feed.link = href;
  }
  addConditionally(feed, "description", "subtitle", childs);
  const updated = fetch2("updated", childs);
  if (updated) {
    feed.updated = new Date(updated);
  }
  addConditionally(feed, "author", "email", childs, true);
  return feed;
}
function getRssFeed(feedRoot) {
  var _a2, _b;
  const childs = (_b = (_a2 = getOneElement("channel", feedRoot.children)) === null || _a2 === void 0 ? void 0 : _a2.children) !== null && _b !== void 0 ? _b : [];
  const feed = {
    type: feedRoot.name.substr(0, 3),
    id: "",
    items: getElementsByTagName("item", feedRoot.children).map((item) => {
      const { children } = item;
      const entry = { media: getMediaElements(children) };
      addConditionally(entry, "id", "guid", children);
      addConditionally(entry, "title", "title", children);
      addConditionally(entry, "link", "link", children);
      addConditionally(entry, "description", "description", children);
      const pubDate = fetch2("pubDate", children) || fetch2("dc:date", children);
      if (pubDate)
        entry.pubDate = new Date(pubDate);
      return entry;
    })
  };
  addConditionally(feed, "title", "title", childs);
  addConditionally(feed, "link", "link", childs);
  addConditionally(feed, "description", "description", childs);
  const updated = fetch2("lastBuildDate", childs);
  if (updated) {
    feed.updated = new Date(updated);
  }
  addConditionally(feed, "author", "managingEditor", childs, true);
  return feed;
}
var MEDIA_KEYS_STRING = ["url", "type", "lang"];
var MEDIA_KEYS_INT = [
  "fileSize",
  "bitrate",
  "framerate",
  "samplingrate",
  "channels",
  "duration",
  "height",
  "width"
];
function getMediaElements(where) {
  return getElementsByTagName("media:content", where).map((elem) => {
    const { attribs } = elem;
    const media = {
      medium: attribs["medium"],
      isDefault: !!attribs["isDefault"]
    };
    for (const attrib of MEDIA_KEYS_STRING) {
      if (attribs[attrib]) {
        media[attrib] = attribs[attrib];
      }
    }
    for (const attrib of MEDIA_KEYS_INT) {
      if (attribs[attrib]) {
        media[attrib] = parseInt(attribs[attrib], 10);
      }
    }
    if (attribs["expression"]) {
      media.expression = attribs["expression"];
    }
    return media;
  });
}
function getOneElement(tagName2, node) {
  return getElementsByTagName(tagName2, node, true, 1)[0];
}
function fetch2(tagName2, where, recurse = false) {
  return textContent(getElementsByTagName(tagName2, where, recurse, 1)).trim();
}
function addConditionally(obj, prop2, tagName2, where, recurse = false) {
  const val = fetch2(tagName2, where, recurse);
  if (val)
    obj[prop2] = val;
}
function isValidFeed(value2) {
  return value2 === "rss" || value2 === "feed" || value2 === "rdf:RDF";
}
var DomUtils = /* @__PURE__ */ Object.freeze({
  __proto__: null,
  get DocumentPosition() {
    return DocumentPosition;
  },
  append: append$2,
  appendChild,
  compareDocumentPosition,
  existsOne: existsOne$1,
  filter,
  find,
  findAll: findAll$1,
  findOne: findOne$1,
  findOneChild,
  getAttributeValue: getAttributeValue$1,
  getChildren: getChildren$1,
  getElementById,
  getElements,
  getElementsByClassName,
  getElementsByTagName,
  getElementsByTagType,
  getFeed,
  getInnerHTML,
  getName: getName$1,
  getOuterHTML,
  getParent: getParent$1,
  getSiblings: getSiblings$1,
  getText: getText$1,
  hasAttrib: hasAttrib$1,
  hasChildren,
  innerText,
  isCDATA,
  isComment,
  isDocument,
  isTag: isTag$1,
  isText,
  nextElementSibling: nextElementSibling$1,
  prepend,
  prependChild,
  prevElementSibling,
  removeElement,
  removeSubsets: removeSubsets$1,
  replaceElement,
  testElement,
  textContent,
  uniqueSort
});
function parseDocument(data, options) {
  const handler2 = new DomHandler(void 0, options);
  new Parser$1(handler2, options).end(data);
  return handler2.root;
}
function parseDOM(data, options) {
  return parseDocument(data, options).children;
}
function createDocumentStream(callback, options, elementCallback) {
  const handler2 = new DomHandler((error) => callback(error, handler2.root), options, elementCallback);
  return new Parser$1(handler2, options);
}
function createDomStream(callback, options, elementCallback) {
  const handler2 = new DomHandler(callback, options, elementCallback);
  return new Parser$1(handler2, options);
}
var parseFeedDefaultOptions = { xmlMode: true };
function parseFeed(feed, options = parseFeedDefaultOptions) {
  return getFeed(parseDOM(feed, options));
}
var HTMLParser2 = /* @__PURE__ */ Object.freeze({
  __proto__: null,
  DefaultHandler: DomHandler,
  DomHandler,
  DomUtils,
  ElementType: index,
  Parser: Parser$1,
  get QuoteType() {
    return QuoteType;
  },
  Tokenizer,
  createDocumentStream,
  createDomStream,
  getFeed,
  parseDOM,
  parseDocument,
  parseFeed
});
var NODE_END = -1;
var ELEMENT_NODE = 1;
var ATTRIBUTE_NODE = 2;
var TEXT_NODE = 3;
var CDATA_SECTION_NODE = 4;
var COMMENT_NODE = 8;
var DOCUMENT_NODE = 9;
var DOCUMENT_TYPE_NODE = 10;
var DOCUMENT_FRAGMENT_NODE = 11;
var BLOCK_ELEMENTS = /* @__PURE__ */ new Set(["ARTICLE", "ASIDE", "BLOCKQUOTE", "BODY", "BR", "BUTTON", "CANVAS", "CAPTION", "COL", "COLGROUP", "DD", "DIV", "DL", "DT", "EMBED", "FIELDSET", "FIGCAPTION", "FIGURE", "FOOTER", "FORM", "H1", "H2", "H3", "H4", "H5", "H6", "LI", "UL", "OL", "P"]);
var SHOW_ALL = -1;
var SHOW_ELEMENT = 1;
var SHOW_TEXT = 4;
var SHOW_CDATA_SECTION = 8;
var SHOW_COMMENT = 128;
var DOCUMENT_POSITION_DISCONNECTED = 1;
var DOCUMENT_POSITION_PRECEDING = 2;
var DOCUMENT_POSITION_FOLLOWING = 4;
var DOCUMENT_POSITION_CONTAINS = 8;
var DOCUMENT_POSITION_CONTAINED_BY = 16;
var DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC = 32;
var SVG_NAMESPACE = "http://www.w3.org/2000/svg";
var {
  assign,
  create: create$1,
  defineProperties,
  entries,
  keys,
  setPrototypeOf
} = Object;
var $String = String;
var getEnd = (node) => node.nodeType === ELEMENT_NODE ? node[END] : node;
var ignoreCase = ({ ownerDocument }) => ownerDocument[MIME].ignoreCase;
var knownAdjacent = (prev, next) => {
  prev[NEXT] = next;
  next[PREV] = prev;
};
var knownBoundaries = (prev, current, next) => {
  knownAdjacent(prev, current);
  knownAdjacent(getEnd(current), next);
};
var knownSegment = (prev, start, end, next) => {
  knownAdjacent(prev, start);
  knownAdjacent(getEnd(end), next);
};
var knownSiblings = (prev, current, next) => {
  knownAdjacent(prev, current);
  knownAdjacent(current, next);
};
var localCase = ({ localName, ownerDocument }) => {
  return ownerDocument[MIME].ignoreCase ? localName.toUpperCase() : localName;
};
var setAdjacent = (prev, next) => {
  if (prev)
    prev[NEXT] = next;
  if (next)
    next[PREV] = prev;
};
var htmlToFragment = (ownerDocument, html) => {
  const fragment = ownerDocument.createDocumentFragment();
  const elem = ownerDocument.createElement("");
  elem.innerHTML = html;
  const { firstChild, lastChild } = elem;
  if (firstChild) {
    knownSegment(fragment, firstChild, lastChild, fragment[END]);
    let child = firstChild;
    do {
      child.parentNode = fragment;
    } while (child !== lastChild && (child = getEnd(child)[NEXT]));
  }
  return fragment;
};
var shadowRoots = /* @__PURE__ */ new WeakMap();
var reactive = false;
var Classes = /* @__PURE__ */ new WeakMap();
var customElements = /* @__PURE__ */ new WeakMap();
var attributeChangedCallback$1 = (element, attributeName, oldValue, newValue) => {
  if (reactive && customElements.has(element) && element.attributeChangedCallback && element.constructor.observedAttributes.includes(attributeName)) {
    element.attributeChangedCallback(attributeName, oldValue, newValue);
  }
};
var createTrigger = (method, isConnected2) => (element) => {
  if (customElements.has(element)) {
    const info = customElements.get(element);
    if (info.connected !== isConnected2 && element.isConnected === isConnected2) {
      info.connected = isConnected2;
      if (method in element)
        element[method]();
    }
  }
};
var triggerConnected = createTrigger("connectedCallback", true);
var connectedCallback = (element) => {
  if (reactive) {
    triggerConnected(element);
    if (shadowRoots.has(element))
      element = shadowRoots.get(element).shadowRoot;
    let { [NEXT]: next, [END]: end } = element;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE)
        triggerConnected(next);
      next = next[NEXT];
    }
  }
};
var triggerDisconnected = createTrigger("disconnectedCallback", false);
var disconnectedCallback = (element) => {
  if (reactive) {
    triggerDisconnected(element);
    if (shadowRoots.has(element))
      element = shadowRoots.get(element).shadowRoot;
    let { [NEXT]: next, [END]: end } = element;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE)
        triggerDisconnected(next);
      next = next[NEXT];
    }
  }
};
var CustomElementRegistry = class {
  /**
   * @param {Document} ownerDocument
   */
  constructor(ownerDocument) {
    this.ownerDocument = ownerDocument;
    this.registry = /* @__PURE__ */ new Map();
    this.waiting = /* @__PURE__ */ new Map();
    this.active = false;
  }
  /**
   * @param {string} localName the custom element definition name
   * @param {Function} Class the custom element **Class** definition
   * @param {object?} options the optional object with an `extends` property
   */
  define(localName, Class, options = {}) {
    const { ownerDocument, registry, waiting } = this;
    if (registry.has(localName))
      throw new Error("unable to redefine " + localName);
    if (Classes.has(Class))
      throw new Error("unable to redefine the same class: " + Class);
    this.active = reactive = true;
    const { extends: extend } = options;
    Classes.set(Class, {
      ownerDocument,
      options: { is: extend ? localName : "" },
      localName: extend || localName
    });
    const check = extend ? (element) => {
      return element.localName === extend && element.getAttribute("is") === localName;
    } : (element) => element.localName === localName;
    registry.set(localName, { Class, check });
    if (waiting.has(localName)) {
      for (const resolve3 of waiting.get(localName))
        resolve3(Class);
      waiting.delete(localName);
    }
    ownerDocument.querySelectorAll(
      extend ? `${extend}[is="${localName}"]` : localName
    ).forEach(this.upgrade, this);
  }
  /**
   * @param {Element} element
   */
  upgrade(element) {
    if (customElements.has(element))
      return;
    const { ownerDocument, registry } = this;
    const ce = element.getAttribute("is") || element.localName;
    if (registry.has(ce)) {
      const { Class, check } = registry.get(ce);
      if (check(element)) {
        const { attributes: attributes2, isConnected: isConnected2 } = element;
        for (const attr of attributes2)
          element.removeAttributeNode(attr);
        const values = entries(element);
        for (const [key2] of values)
          delete element[key2];
        setPrototypeOf(element, Class.prototype);
        ownerDocument[UPGRADE] = { element, values };
        new Class(ownerDocument, ce);
        customElements.set(element, { connected: isConnected2 });
        for (const attr of attributes2)
          element.setAttributeNode(attr);
        if (isConnected2 && element.connectedCallback)
          element.connectedCallback();
      }
    }
  }
  /**
   * @param {string} localName the custom element definition name
   */
  whenDefined(localName) {
    const { registry, waiting } = this;
    return new Promise((resolve3) => {
      if (registry.has(localName))
        resolve3(registry.get(localName).Class);
      else {
        if (!waiting.has(localName))
          waiting.set(localName, []);
        waiting.get(localName).push(resolve3);
      }
    });
  }
  /**
   * @param {string} localName the custom element definition name
   * @returns {Function?} the custom element **Class**, if any
   */
  get(localName) {
    const info = this.registry.get(localName);
    return info && info.Class;
  }
  /**
   * @param {Function} Class **Class** of custom element
   * @returns {string?} found tag name or null
   */
  getName(Class) {
    if (Classes.has(Class)) {
      const { localName } = Classes.get(Class);
      return localName;
    }
    return null;
  }
};
var { Parser: Parser2 } = HTMLParser2;
var append$1 = (self, node, active) => {
  const end = self[END];
  node.parentNode = self;
  knownBoundaries(end[PREV], node, end);
  if (active && node.nodeType === ELEMENT_NODE)
    connectedCallback(node);
  return node;
};
var attribute = (element, end, attribute2, value2, active) => {
  attribute2[VALUE] = value2;
  attribute2.ownerElement = element;
  knownSiblings(end[PREV], attribute2, end);
  if (attribute2.name === "class")
    element.className = value2;
  if (active)
    attributeChangedCallback$1(element, attribute2.name, null, value2);
};
var parseFromString = (document, isHTML, markupLanguage) => {
  const { active, registry } = document[CUSTOM_ELEMENTS];
  let node = document;
  let ownerSVGElement = null;
  let parsingCData = false;
  const content = new Parser2({
    // <!DOCTYPE ...>
    onprocessinginstruction(name, data) {
      if (name.toLowerCase() === "!doctype")
        document.doctype = data.slice(name.length).trim();
    },
    // <tagName>
    onopentag(name, attributes2) {
      let create2 = true;
      if (isHTML) {
        if (ownerSVGElement) {
          node = append$1(node, document.createElementNS(SVG_NAMESPACE, name), active);
          node.ownerSVGElement = ownerSVGElement;
          create2 = false;
        } else if (name === "svg" || name === "SVG") {
          ownerSVGElement = document.createElementNS(SVG_NAMESPACE, name);
          node = append$1(node, ownerSVGElement, active);
          create2 = false;
        } else if (active) {
          const ce = name.includes("-") ? name : attributes2.is || "";
          if (ce && registry.has(ce)) {
            const { Class } = registry.get(ce);
            node = append$1(node, new Class(), active);
            delete attributes2.is;
            create2 = false;
          }
        }
      }
      if (create2)
        node = append$1(node, document.createElement(name), false);
      let end = node[END];
      for (const name2 of keys(attributes2))
        attribute(node, end, document.createAttribute(name2), attributes2[name2], active);
    },
    // #text, #comment
    oncomment(data) {
      append$1(node, document.createComment(data), active);
    },
    ontext(text) {
      if (parsingCData) {
        append$1(node, document.createCDATASection(text), active);
      } else {
        append$1(node, document.createTextNode(text), active);
      }
    },
    // #cdata
    oncdatastart() {
      parsingCData = true;
    },
    oncdataend() {
      parsingCData = false;
    },
    // </tagName>
    onclosetag() {
      if (isHTML && node === ownerSVGElement)
        ownerSVGElement = null;
      node = node.parentNode;
    }
  }, {
    lowerCaseAttributeNames: false,
    decodeEntities: true,
    xmlMode: !isHTML
  });
  content.write(markupLanguage);
  content.end();
  return document;
};
var htmlClasses = /* @__PURE__ */ new Map();
var registerHTMLClass = (names, Class) => {
  for (const name of [].concat(names)) {
    htmlClasses.set(name, Class);
    htmlClasses.set(name.toUpperCase(), Class);
  }
};
var loopSegment = ({ [NEXT]: next, [END]: end }, json2) => {
  while (next !== end) {
    switch (next.nodeType) {
      case ATTRIBUTE_NODE:
        attrAsJSON(next, json2);
        break;
      case TEXT_NODE:
      case COMMENT_NODE:
      case CDATA_SECTION_NODE:
        characterDataAsJSON(next, json2);
        break;
      case ELEMENT_NODE:
        elementAsJSON(next, json2);
        next = getEnd(next);
        break;
      case DOCUMENT_TYPE_NODE:
        documentTypeAsJSON(next, json2);
        break;
    }
    next = next[NEXT];
  }
  const last = json2.length - 1;
  const value2 = json2[last];
  if (typeof value2 === "number" && value2 < 0)
    json2[last] += NODE_END;
  else
    json2.push(NODE_END);
};
var attrAsJSON = (attr, json2) => {
  json2.push(ATTRIBUTE_NODE, attr.name);
  const value2 = attr[VALUE].trim();
  if (value2)
    json2.push(value2);
};
var characterDataAsJSON = (node, json2) => {
  const value2 = node[VALUE];
  if (value2.trim())
    json2.push(node.nodeType, value2);
};
var nonElementAsJSON = (node, json2) => {
  json2.push(node.nodeType);
  loopSegment(node, json2);
};
var documentTypeAsJSON = ({ name, publicId, systemId }, json2) => {
  json2.push(DOCUMENT_TYPE_NODE, name);
  if (publicId)
    json2.push(publicId);
  if (systemId)
    json2.push(systemId);
};
var elementAsJSON = (element, json2) => {
  json2.push(ELEMENT_NODE, element.localName);
  loopSegment(element, json2);
};
var createRecord = (type, target, element, addedNodes, removedNodes, attributeName, oldValue) => ({
  type,
  target,
  addedNodes,
  removedNodes,
  attributeName,
  oldValue,
  previousSibling: element?.previousSibling || null,
  nextSibling: element?.nextSibling || null
});
var queueAttribute = (observer, target, attributeName, attributeFilter, attributeOldValue, oldValue) => {
  if (!attributeFilter || attributeFilter.includes(attributeName)) {
    const { callback, records, scheduled } = observer;
    records.push(createRecord(
      "attributes",
      target,
      null,
      [],
      [],
      attributeName,
      attributeOldValue ? oldValue : void 0
    ));
    if (!scheduled) {
      observer.scheduled = true;
      Promise.resolve().then(() => {
        observer.scheduled = false;
        callback(records.splice(0), observer);
      });
    }
  }
};
var attributeChangedCallback = (element, attributeName, oldValue) => {
  const { ownerDocument } = element;
  const { active, observers } = ownerDocument[MUTATION_OBSERVER];
  if (active) {
    for (const observer of observers) {
      for (const [
        target,
        {
          childList,
          subtree,
          attributes: attributes2,
          attributeFilter,
          attributeOldValue
        }
      ] of observer.nodes) {
        if (childList) {
          if (subtree && (target === ownerDocument || target.contains(element)) || !subtree && target.children.includes(element)) {
            queueAttribute(
              observer,
              element,
              attributeName,
              attributeFilter,
              attributeOldValue,
              oldValue
            );
            break;
          }
        } else if (attributes2 && target === element) {
          queueAttribute(
            observer,
            element,
            attributeName,
            attributeFilter,
            attributeOldValue,
            oldValue
          );
          break;
        }
      }
    }
  }
};
var moCallback = (element, parentNode) => {
  const { ownerDocument } = element;
  const { active, observers } = ownerDocument[MUTATION_OBSERVER];
  if (active) {
    for (const observer of observers) {
      for (const [target, { subtree, childList, characterData }] of observer.nodes) {
        if (childList) {
          if (parentNode && (target === parentNode || /* c8 ignore next */
          subtree && target.contains(parentNode)) || !parentNode && (subtree && (target === ownerDocument || /* c8 ignore next */
          target.contains(element)) || !subtree && target[characterData ? "childNodes" : "children"].includes(element))) {
            const { callback, records, scheduled } = observer;
            records.push(createRecord(
              "childList",
              target,
              element,
              parentNode ? [] : [element],
              parentNode ? [element] : []
            ));
            if (!scheduled) {
              observer.scheduled = true;
              Promise.resolve().then(() => {
                observer.scheduled = false;
                callback(records.splice(0), observer);
              });
            }
            break;
          }
        }
      }
    }
  }
};
var MutationObserverClass = class {
  constructor(ownerDocument) {
    const observers = /* @__PURE__ */ new Set();
    this.observers = observers;
    this.active = false;
    this.class = class MutationObserver {
      constructor(callback) {
        this.callback = callback;
        this.nodes = /* @__PURE__ */ new Map();
        this.records = [];
        this.scheduled = false;
      }
      disconnect() {
        this.records.splice(0);
        this.nodes.clear();
        observers.delete(this);
        ownerDocument[MUTATION_OBSERVER].active = !!observers.size;
      }
      /**
       * @param {Element} target
       * @param {MutationObserverInit} options
       */
      observe(target, options = {
        subtree: false,
        childList: false,
        attributes: false,
        attributeFilter: null,
        attributeOldValue: false,
        characterData: false
        // TODO: not implemented yet
        // characterDataOldValue: false
      }) {
        if ("attributeOldValue" in options || "attributeFilter" in options)
          options.attributes = true;
        options.childList = !!options.childList;
        options.subtree = !!options.subtree;
        this.nodes.set(target, options);
        observers.add(this);
        ownerDocument[MUTATION_OBSERVER].active = true;
      }
      /**
       * @returns {MutationRecord[]}
       */
      takeRecords() {
        return this.records.splice(0);
      }
    };
  }
};
var emptyAttributes = /* @__PURE__ */ new Set([
  "allowfullscreen",
  "allowpaymentrequest",
  "async",
  "autofocus",
  "autoplay",
  "checked",
  "class",
  "contenteditable",
  "controls",
  "default",
  "defer",
  "disabled",
  "draggable",
  "formnovalidate",
  "hidden",
  "id",
  "ismap",
  "itemscope",
  "loop",
  "multiple",
  "muted",
  "nomodule",
  "novalidate",
  "open",
  "playsinline",
  "readonly",
  "required",
  "reversed",
  "selected",
  "style",
  "truespeed"
]);
var setAttribute = (element, attribute2) => {
  const { [VALUE]: value2, name } = attribute2;
  attribute2.ownerElement = element;
  knownSiblings(element, attribute2, element[NEXT]);
  if (name === "class")
    element.className = value2;
  attributeChangedCallback(element, name, null);
  attributeChangedCallback$1(element, name, null, value2);
};
var removeAttribute = (element, attribute2) => {
  const { [VALUE]: value2, name } = attribute2;
  knownAdjacent(attribute2[PREV], attribute2[NEXT]);
  attribute2.ownerElement = attribute2[PREV] = attribute2[NEXT] = null;
  if (name === "class")
    element[CLASS_LIST] = null;
  attributeChangedCallback(element, name, value2);
  attributeChangedCallback$1(element, name, value2, null);
};
var booleanAttribute = {
  get(element, name) {
    return element.hasAttribute(name);
  },
  set(element, name, value2) {
    if (value2)
      element.setAttribute(name, "");
    else
      element.removeAttribute(name);
  }
};
var numericAttribute = {
  get(element, name) {
    return parseFloat(element.getAttribute(name) || 0);
  },
  set(element, name, value2) {
    element.setAttribute(name, value2);
  }
};
var stringAttribute = {
  get(element, name) {
    return element.getAttribute(name) || "";
  },
  set(element, name, value2) {
    element.setAttribute(name, value2);
  }
};
var wm = /* @__PURE__ */ new WeakMap();
function dispatch(event, listener) {
  if (typeof listener === "function")
    listener.call(event.target, event);
  else
    listener.handleEvent(event);
  return event._stopImmediatePropagationFlag;
}
function invokeListeners({ currentTarget, target }) {
  const map = wm.get(currentTarget);
  if (map && map.has(this.type)) {
    const listeners = map.get(this.type);
    if (currentTarget === target) {
      this.eventPhase = this.AT_TARGET;
    } else {
      this.eventPhase = this.BUBBLING_PHASE;
    }
    this.currentTarget = currentTarget;
    this.target = target;
    for (const [listener, options] of listeners) {
      if (options && options.once)
        listeners.delete(listener);
      if (dispatch(this, listener))
        break;
    }
    delete this.currentTarget;
    delete this.target;
    return this.cancelBubble;
  }
}
var DOMEventTarget = class {
  constructor() {
    wm.set(this, /* @__PURE__ */ new Map());
  }
  /**
   * @protected
   */
  _getParent() {
    return null;
  }
  addEventListener(type, listener, options) {
    const map = wm.get(this);
    if (!map.has(type))
      map.set(type, /* @__PURE__ */ new Map());
    map.get(type).set(listener, options);
  }
  removeEventListener(type, listener) {
    const map = wm.get(this);
    if (map.has(type)) {
      const listeners = map.get(type);
      if (listeners.delete(listener) && !listeners.size)
        map.delete(type);
    }
  }
  dispatchEvent(event) {
    let node = this;
    event.eventPhase = event.CAPTURING_PHASE;
    while (node) {
      if (node.dispatchEvent)
        event._path.push({ currentTarget: node, target: this });
      node = event.bubbles && node._getParent && node._getParent();
    }
    event._path.some(invokeListeners, event);
    event._path = [];
    event.eventPhase = event.NONE;
    return !event.defaultPrevented;
  }
};
var NodeList = class extends Array {
  item(i) {
    return i < this.length ? this[i] : null;
  }
};
var getParentNodeCount = ({ parentNode }) => {
  let count = 0;
  while (parentNode) {
    count++;
    parentNode = parentNode.parentNode;
  }
  return count;
};
var Node$1 = class Node2 extends DOMEventTarget {
  static get ELEMENT_NODE() {
    return ELEMENT_NODE;
  }
  static get ATTRIBUTE_NODE() {
    return ATTRIBUTE_NODE;
  }
  static get TEXT_NODE() {
    return TEXT_NODE;
  }
  static get CDATA_SECTION_NODE() {
    return CDATA_SECTION_NODE;
  }
  static get COMMENT_NODE() {
    return COMMENT_NODE;
  }
  static get DOCUMENT_NODE() {
    return DOCUMENT_NODE;
  }
  static get DOCUMENT_FRAGMENT_NODE() {
    return DOCUMENT_FRAGMENT_NODE;
  }
  static get DOCUMENT_TYPE_NODE() {
    return DOCUMENT_TYPE_NODE;
  }
  constructor(ownerDocument, localName, nodeType) {
    super();
    this.ownerDocument = ownerDocument;
    this.localName = localName;
    this.nodeType = nodeType;
    this.parentNode = null;
    this[NEXT] = null;
    this[PREV] = null;
  }
  get ELEMENT_NODE() {
    return ELEMENT_NODE;
  }
  get ATTRIBUTE_NODE() {
    return ATTRIBUTE_NODE;
  }
  get TEXT_NODE() {
    return TEXT_NODE;
  }
  get CDATA_SECTION_NODE() {
    return CDATA_SECTION_NODE;
  }
  get COMMENT_NODE() {
    return COMMENT_NODE;
  }
  get DOCUMENT_NODE() {
    return DOCUMENT_NODE;
  }
  get DOCUMENT_FRAGMENT_NODE() {
    return DOCUMENT_FRAGMENT_NODE;
  }
  get DOCUMENT_TYPE_NODE() {
    return DOCUMENT_TYPE_NODE;
  }
  get baseURI() {
    const ownerDocument = this.nodeType === DOCUMENT_NODE ? this : this.ownerDocument;
    if (ownerDocument) {
      const base = ownerDocument.querySelector("base");
      if (base)
        return base.getAttribute("href");
      const { location } = ownerDocument.defaultView;
      if (location)
        return location.href;
    }
    return null;
  }
  /* c8 ignore start */
  // mixin: node
  get isConnected() {
    return false;
  }
  get nodeName() {
    return this.localName;
  }
  get parentElement() {
    return null;
  }
  get previousSibling() {
    return null;
  }
  get previousElementSibling() {
    return null;
  }
  get nextSibling() {
    return null;
  }
  get nextElementSibling() {
    return null;
  }
  get childNodes() {
    return new NodeList();
  }
  get firstChild() {
    return null;
  }
  get lastChild() {
    return null;
  }
  // default values
  get nodeValue() {
    return null;
  }
  set nodeValue(value2) {
  }
  get textContent() {
    return null;
  }
  set textContent(value2) {
  }
  normalize() {
  }
  cloneNode() {
    return null;
  }
  contains() {
    return false;
  }
  /**
   * Inserts a node before a reference node as a child of this parent node.
   * @param {Node} newNode The node to be inserted.
   * @param {Node} referenceNode The node before which newNode is inserted. If this is null, then newNode is inserted at the end of node's child nodes.
   * @returns The added child
   */
  // eslint-disable-next-line no-unused-vars
  insertBefore(newNode, referenceNode) {
    return newNode;
  }
  /**
   * Adds a node to the end of the list of children of this node.
   * @param {Node} child The node to append to the given parent node.
   * @returns The appended child.
   */
  appendChild(child) {
    return child;
  }
  /**
   * Replaces a child node within this node
   * @param {Node} newChild The new node to replace oldChild.
   * @param {Node} oldChild The child to be replaced.
   * @returns The replaced Node. This is the same node as oldChild.
   */
  replaceChild(newChild, oldChild) {
    return oldChild;
  }
  /**
   * Removes a child node from the DOM.
   * @param {Node} child A Node that is the child node to be removed from the DOM.
   * @returns The removed node.
   */
  removeChild(child) {
    return child;
  }
  toString() {
    return "";
  }
  /* c8 ignore stop */
  hasChildNodes() {
    return !!this.lastChild;
  }
  isSameNode(node) {
    return this === node;
  }
  // TODO: attributes?
  compareDocumentPosition(target) {
    let result = 0;
    if (this !== target) {
      let self = getParentNodeCount(this);
      let other = getParentNodeCount(target);
      if (self < other) {
        result += DOCUMENT_POSITION_FOLLOWING;
        if (this.contains(target))
          result += DOCUMENT_POSITION_CONTAINED_BY;
      } else if (other < self) {
        result += DOCUMENT_POSITION_PRECEDING;
        if (target.contains(this))
          result += DOCUMENT_POSITION_CONTAINS;
      } else if (self && other) {
        const { childNodes } = this.parentNode;
        if (childNodes.indexOf(this) < childNodes.indexOf(target))
          result += DOCUMENT_POSITION_FOLLOWING;
        else
          result += DOCUMENT_POSITION_PRECEDING;
      }
      if (!self || !other) {
        result += DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
        result += DOCUMENT_POSITION_DISCONNECTED;
      }
    }
    return result;
  }
  isEqualNode(node) {
    if (this === node)
      return true;
    if (this.nodeType === node.nodeType) {
      switch (this.nodeType) {
        case DOCUMENT_NODE:
        case DOCUMENT_FRAGMENT_NODE: {
          const aNodes = this.childNodes;
          const bNodes = node.childNodes;
          return aNodes.length === bNodes.length && aNodes.every((node2, i) => node2.isEqualNode(bNodes[i]));
        }
      }
      return this.toString() === node.toString();
    }
    return false;
  }
  /**
   * @protected
   */
  _getParent() {
    return this.parentNode;
  }
  /**
   * Calling it on an element inside a standard web page will return an HTMLDocument object representing the entire page (or <iframe>).
   * Calling it on an element inside a shadow DOM will return the associated ShadowRoot.
   * @return {ShadowRoot | HTMLDocument}
   */
  getRootNode() {
    let root = this;
    while (root.parentNode)
      root = root.parentNode;
    return root;
  }
};
var { replace } = "";
var ca = /[<>&\xA0]/g;
var esca = {
  "\xA0": "&#160;",
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;"
};
var pe = (m) => esca[m];
var escape = (es) => replace.call(es, ca, pe);
var QUOTE = /"/g;
var Attr$1 = class Attr extends Node$1 {
  constructor(ownerDocument, name, value2 = "") {
    super(ownerDocument, name, ATTRIBUTE_NODE);
    this.ownerElement = null;
    this.name = $String(name);
    this[VALUE] = $String(value2);
    this[CHANGED] = false;
  }
  get value() {
    return this[VALUE];
  }
  set value(newValue) {
    const { [VALUE]: oldValue, name, ownerElement } = this;
    this[VALUE] = $String(newValue);
    this[CHANGED] = true;
    if (ownerElement) {
      attributeChangedCallback(ownerElement, name, oldValue);
      attributeChangedCallback$1(ownerElement, name, oldValue, this[VALUE]);
    }
  }
  cloneNode() {
    const { ownerDocument, name, [VALUE]: value2 } = this;
    return new Attr(ownerDocument, name, value2);
  }
  toString() {
    const { name, [VALUE]: value2 } = this;
    if (emptyAttributes.has(name) && !value2) {
      return ignoreCase(this) ? name : `${name}=""`;
    }
    const escapedValue = (ignoreCase(this) ? value2 : escape(value2)).replace(QUOTE, "&quot;");
    return `${name}="${escapedValue}"`;
  }
  toJSON() {
    const json2 = [];
    attrAsJSON(this, json2);
    return json2;
  }
};
var isConnected = ({ ownerDocument, parentNode }) => {
  while (parentNode) {
    if (parentNode === ownerDocument)
      return true;
    parentNode = parentNode.parentNode || parentNode.host;
  }
  return false;
};
var parentElement = ({ parentNode }) => {
  if (parentNode) {
    switch (parentNode.nodeType) {
      case DOCUMENT_NODE:
      case DOCUMENT_FRAGMENT_NODE:
        return null;
    }
  }
  return parentNode;
};
var previousSibling = ({ [PREV]: prev }) => {
  switch (prev ? prev.nodeType : 0) {
    case NODE_END:
      return prev[START];
    case TEXT_NODE:
    case COMMENT_NODE:
    case CDATA_SECTION_NODE:
      return prev;
  }
  return null;
};
var nextSibling = (node) => {
  const next = getEnd(node)[NEXT];
  return next && (next.nodeType === NODE_END ? null : next);
};
var nextElementSibling = (node) => {
  let next = nextSibling(node);
  while (next && next.nodeType !== ELEMENT_NODE)
    next = nextSibling(next);
  return next;
};
var previousElementSibling = (node) => {
  let prev = previousSibling(node);
  while (prev && prev.nodeType !== ELEMENT_NODE)
    prev = previousSibling(prev);
  return prev;
};
var asFragment = (ownerDocument, nodes) => {
  const fragment = ownerDocument.createDocumentFragment();
  fragment.append(...nodes);
  return fragment;
};
var before = (node, nodes) => {
  const { ownerDocument, parentNode } = node;
  if (parentNode)
    parentNode.insertBefore(
      asFragment(ownerDocument, nodes),
      node
    );
};
var after = (node, nodes) => {
  const { ownerDocument, parentNode } = node;
  if (parentNode)
    parentNode.insertBefore(
      asFragment(ownerDocument, nodes),
      getEnd(node)[NEXT]
    );
};
var replaceWith = (node, nodes) => {
  const { ownerDocument, parentNode } = node;
  if (parentNode) {
    if (nodes.includes(node))
      replaceWith(node, [node = node.cloneNode()]);
    parentNode.insertBefore(
      asFragment(ownerDocument, nodes),
      node
    );
    node.remove();
  }
};
var remove = (prev, current, next) => {
  const { parentNode, nodeType } = current;
  if (prev || next) {
    setAdjacent(prev, next);
    current[PREV] = null;
    getEnd(current)[NEXT] = null;
  }
  if (parentNode) {
    current.parentNode = null;
    moCallback(current, parentNode);
    if (nodeType === ELEMENT_NODE)
      disconnectedCallback(current);
  }
};
var CharacterData$1 = class CharacterData extends Node$1 {
  constructor(ownerDocument, localName, nodeType, data) {
    super(ownerDocument, localName, nodeType);
    this[VALUE] = $String(data);
  }
  // <Mixins>
  get isConnected() {
    return isConnected(this);
  }
  get parentElement() {
    return parentElement(this);
  }
  get previousSibling() {
    return previousSibling(this);
  }
  get nextSibling() {
    return nextSibling(this);
  }
  get previousElementSibling() {
    return previousElementSibling(this);
  }
  get nextElementSibling() {
    return nextElementSibling(this);
  }
  before(...nodes) {
    before(this, nodes);
  }
  after(...nodes) {
    after(this, nodes);
  }
  replaceWith(...nodes) {
    replaceWith(this, nodes);
  }
  remove() {
    remove(this[PREV], this, this[NEXT]);
  }
  // </Mixins>
  // CharacterData only
  /* c8 ignore start */
  get data() {
    return this[VALUE];
  }
  set data(value2) {
    this[VALUE] = $String(value2);
    moCallback(this, this.parentNode);
  }
  get nodeValue() {
    return this.data;
  }
  set nodeValue(value2) {
    this.data = value2;
  }
  get textContent() {
    return this.data;
  }
  set textContent(value2) {
    this.data = value2;
  }
  get length() {
    return this.data.length;
  }
  substringData(offset, count) {
    return this.data.substr(offset, count);
  }
  appendData(data) {
    this.data += data;
  }
  insertData(offset, data) {
    const { data: t } = this;
    this.data = t.slice(0, offset) + data + t.slice(offset);
  }
  deleteData(offset, count) {
    const { data: t } = this;
    this.data = t.slice(0, offset) + t.slice(offset + count);
  }
  replaceData(offset, count, data) {
    const { data: t } = this;
    this.data = t.slice(0, offset) + data + t.slice(offset + count);
  }
  /* c8 ignore stop */
  toJSON() {
    const json2 = [];
    characterDataAsJSON(this, json2);
    return json2;
  }
};
var CDATASection$1 = class CDATASection extends CharacterData$1 {
  constructor(ownerDocument, data = "") {
    super(ownerDocument, "#cdatasection", CDATA_SECTION_NODE, data);
  }
  cloneNode() {
    const { ownerDocument, [VALUE]: data } = this;
    return new CDATASection(ownerDocument, data);
  }
  toString() {
    return `<![CDATA[${this[VALUE]}]]>`;
  }
};
var Comment$1 = class Comment2 extends CharacterData$1 {
  constructor(ownerDocument, data = "") {
    super(ownerDocument, "#comment", COMMENT_NODE, data);
  }
  cloneNode() {
    const { ownerDocument, [VALUE]: data } = this;
    return new Comment2(ownerDocument, data);
  }
  toString() {
    return `<!--${this[VALUE]}-->`;
  }
};
function getDefaultExportFromCjs(x) {
  return x && x.__esModule && Object.prototype.hasOwnProperty.call(x, "default") ? x["default"] : x;
}
var boolbase$1;
var hasRequiredBoolbase;
function requireBoolbase() {
  if (hasRequiredBoolbase) return boolbase$1;
  hasRequiredBoolbase = 1;
  boolbase$1 = {
    trueFunc: function trueFunc() {
      return true;
    },
    falseFunc: function falseFunc() {
      return false;
    }
  };
  return boolbase$1;
}
var boolbaseExports = requireBoolbase();
var boolbase = /* @__PURE__ */ getDefaultExportFromCjs(boolbaseExports);
var SelectorType;
(function(SelectorType2) {
  SelectorType2["Attribute"] = "attribute";
  SelectorType2["Pseudo"] = "pseudo";
  SelectorType2["PseudoElement"] = "pseudo-element";
  SelectorType2["Tag"] = "tag";
  SelectorType2["Universal"] = "universal";
  SelectorType2["Adjacent"] = "adjacent";
  SelectorType2["Child"] = "child";
  SelectorType2["Descendant"] = "descendant";
  SelectorType2["Parent"] = "parent";
  SelectorType2["Sibling"] = "sibling";
  SelectorType2["ColumnCombinator"] = "column-combinator";
})(SelectorType || (SelectorType = {}));
var AttributeAction;
(function(AttributeAction2) {
  AttributeAction2["Any"] = "any";
  AttributeAction2["Element"] = "element";
  AttributeAction2["End"] = "end";
  AttributeAction2["Equals"] = "equals";
  AttributeAction2["Exists"] = "exists";
  AttributeAction2["Hyphen"] = "hyphen";
  AttributeAction2["Not"] = "not";
  AttributeAction2["Start"] = "start";
})(AttributeAction || (AttributeAction = {}));
var reName = /^[^\\#]?(?:\\(?:[\da-f]{1,6}\s?|.)|[\w\-\u00b0-\uFFFF])+/;
var reEscape = /\\([\da-f]{1,6}\s?|(\s)|.)/gi;
var actionTypes = /* @__PURE__ */ new Map([
  [126, AttributeAction.Element],
  [94, AttributeAction.Start],
  [36, AttributeAction.End],
  [42, AttributeAction.Any],
  [33, AttributeAction.Not],
  [124, AttributeAction.Hyphen]
]);
var unpackPseudos = /* @__PURE__ */ new Set([
  "has",
  "not",
  "matches",
  "is",
  "where",
  "host",
  "host-context"
]);
function isTraversal$1(selector) {
  switch (selector.type) {
    case SelectorType.Adjacent:
    case SelectorType.Child:
    case SelectorType.Descendant:
    case SelectorType.Parent:
    case SelectorType.Sibling:
    case SelectorType.ColumnCombinator:
      return true;
    default:
      return false;
  }
}
var stripQuotesFromPseudos = /* @__PURE__ */ new Set(["contains", "icontains"]);
function funescape(_, escaped, escapedWhitespace) {
  const high = parseInt(escaped, 16) - 65536;
  return high !== high || escapedWhitespace ? escaped : high < 0 ? (
    // BMP codepoint
    String.fromCharCode(high + 65536)
  ) : (
    // Supplemental Plane codepoint (surrogate pair)
    String.fromCharCode(high >> 10 | 55296, high & 1023 | 56320)
  );
}
function unescapeCSS(str) {
  return str.replace(reEscape, funescape);
}
function isQuote(c) {
  return c === 39 || c === 34;
}
function isWhitespace(c) {
  return c === 32 || c === 9 || c === 10 || c === 12 || c === 13;
}
function parse$3(selector) {
  const subselects2 = [];
  const endIndex = parseSelector(subselects2, `${selector}`, 0);
  if (endIndex < selector.length) {
    throw new Error(`Unmatched selector: ${selector.slice(endIndex)}`);
  }
  return subselects2;
}
function parseSelector(subselects2, selector, selectorIndex) {
  let tokens = [];
  function getName2(offset) {
    const match = selector.slice(selectorIndex + offset).match(reName);
    if (!match) {
      throw new Error(`Expected name, found ${selector.slice(selectorIndex)}`);
    }
    const [name] = match;
    selectorIndex += offset + name.length;
    return unescapeCSS(name);
  }
  function stripWhitespace(offset) {
    selectorIndex += offset;
    while (selectorIndex < selector.length && isWhitespace(selector.charCodeAt(selectorIndex))) {
      selectorIndex++;
    }
  }
  function readValueWithParenthesis() {
    selectorIndex += 1;
    const start = selectorIndex;
    let counter = 1;
    for (; counter > 0 && selectorIndex < selector.length; selectorIndex++) {
      if (selector.charCodeAt(selectorIndex) === 40 && !isEscaped(selectorIndex)) {
        counter++;
      } else if (selector.charCodeAt(selectorIndex) === 41 && !isEscaped(selectorIndex)) {
        counter--;
      }
    }
    if (counter) {
      throw new Error("Parenthesis not matched");
    }
    return unescapeCSS(selector.slice(start, selectorIndex - 1));
  }
  function isEscaped(pos) {
    let slashCount = 0;
    while (selector.charCodeAt(--pos) === 92)
      slashCount++;
    return (slashCount & 1) === 1;
  }
  function ensureNotTraversal() {
    if (tokens.length > 0 && isTraversal$1(tokens[tokens.length - 1])) {
      throw new Error("Did not expect successive traversals.");
    }
  }
  function addTraversal(type) {
    if (tokens.length > 0 && tokens[tokens.length - 1].type === SelectorType.Descendant) {
      tokens[tokens.length - 1].type = type;
      return;
    }
    ensureNotTraversal();
    tokens.push({ type });
  }
  function addSpecialAttribute(name, action) {
    tokens.push({
      type: SelectorType.Attribute,
      name,
      action,
      value: getName2(1),
      namespace: null,
      ignoreCase: "quirks"
    });
  }
  function finalizeSubselector() {
    if (tokens.length && tokens[tokens.length - 1].type === SelectorType.Descendant) {
      tokens.pop();
    }
    if (tokens.length === 0) {
      throw new Error("Empty sub-selector");
    }
    subselects2.push(tokens);
  }
  stripWhitespace(0);
  if (selector.length === selectorIndex) {
    return selectorIndex;
  }
  loop: while (selectorIndex < selector.length) {
    const firstChar = selector.charCodeAt(selectorIndex);
    switch (firstChar) {
      // Whitespace
      case 32:
      case 9:
      case 10:
      case 12:
      case 13: {
        if (tokens.length === 0 || tokens[0].type !== SelectorType.Descendant) {
          ensureNotTraversal();
          tokens.push({ type: SelectorType.Descendant });
        }
        stripWhitespace(1);
        break;
      }
      // Traversals
      case 62: {
        addTraversal(SelectorType.Child);
        stripWhitespace(1);
        break;
      }
      case 60: {
        addTraversal(SelectorType.Parent);
        stripWhitespace(1);
        break;
      }
      case 126: {
        addTraversal(SelectorType.Sibling);
        stripWhitespace(1);
        break;
      }
      case 43: {
        addTraversal(SelectorType.Adjacent);
        stripWhitespace(1);
        break;
      }
      // Special attribute selectors: .class, #id
      case 46: {
        addSpecialAttribute("class", AttributeAction.Element);
        break;
      }
      case 35: {
        addSpecialAttribute("id", AttributeAction.Equals);
        break;
      }
      case 91: {
        stripWhitespace(1);
        let name;
        let namespace = null;
        if (selector.charCodeAt(selectorIndex) === 124) {
          name = getName2(1);
        } else if (selector.startsWith("*|", selectorIndex)) {
          namespace = "*";
          name = getName2(2);
        } else {
          name = getName2(0);
          if (selector.charCodeAt(selectorIndex) === 124 && selector.charCodeAt(selectorIndex + 1) !== 61) {
            namespace = name;
            name = getName2(1);
          }
        }
        stripWhitespace(0);
        let action = AttributeAction.Exists;
        const possibleAction = actionTypes.get(selector.charCodeAt(selectorIndex));
        if (possibleAction) {
          action = possibleAction;
          if (selector.charCodeAt(selectorIndex + 1) !== 61) {
            throw new Error("Expected `=`");
          }
          stripWhitespace(2);
        } else if (selector.charCodeAt(selectorIndex) === 61) {
          action = AttributeAction.Equals;
          stripWhitespace(1);
        }
        let value2 = "";
        let ignoreCase2 = null;
        if (action !== "exists") {
          if (isQuote(selector.charCodeAt(selectorIndex))) {
            const quote = selector.charCodeAt(selectorIndex);
            let sectionEnd = selectorIndex + 1;
            while (sectionEnd < selector.length && (selector.charCodeAt(sectionEnd) !== quote || isEscaped(sectionEnd))) {
              sectionEnd += 1;
            }
            if (selector.charCodeAt(sectionEnd) !== quote) {
              throw new Error("Attribute value didn't end");
            }
            value2 = unescapeCSS(selector.slice(selectorIndex + 1, sectionEnd));
            selectorIndex = sectionEnd + 1;
          } else {
            const valueStart = selectorIndex;
            while (selectorIndex < selector.length && (!isWhitespace(selector.charCodeAt(selectorIndex)) && selector.charCodeAt(selectorIndex) !== 93 || isEscaped(selectorIndex))) {
              selectorIndex += 1;
            }
            value2 = unescapeCSS(selector.slice(valueStart, selectorIndex));
          }
          stripWhitespace(0);
          const forceIgnore = selector.charCodeAt(selectorIndex) | 32;
          if (forceIgnore === 115) {
            ignoreCase2 = false;
            stripWhitespace(1);
          } else if (forceIgnore === 105) {
            ignoreCase2 = true;
            stripWhitespace(1);
          }
        }
        if (selector.charCodeAt(selectorIndex) !== 93) {
          throw new Error("Attribute selector didn't terminate");
        }
        selectorIndex += 1;
        const attributeSelector = {
          type: SelectorType.Attribute,
          name,
          action,
          value: value2,
          namespace,
          ignoreCase: ignoreCase2
        };
        tokens.push(attributeSelector);
        break;
      }
      case 58: {
        if (selector.charCodeAt(selectorIndex + 1) === 58) {
          tokens.push({
            type: SelectorType.PseudoElement,
            name: getName2(2).toLowerCase(),
            data: selector.charCodeAt(selectorIndex) === 40 ? readValueWithParenthesis() : null
          });
          continue;
        }
        const name = getName2(1).toLowerCase();
        let data = null;
        if (selector.charCodeAt(selectorIndex) === 40) {
          if (unpackPseudos.has(name)) {
            if (isQuote(selector.charCodeAt(selectorIndex + 1))) {
              throw new Error(`Pseudo-selector ${name} cannot be quoted`);
            }
            data = [];
            selectorIndex = parseSelector(data, selector, selectorIndex + 1);
            if (selector.charCodeAt(selectorIndex) !== 41) {
              throw new Error(`Missing closing parenthesis in :${name} (${selector})`);
            }
            selectorIndex += 1;
          } else {
            data = readValueWithParenthesis();
            if (stripQuotesFromPseudos.has(name)) {
              const quot = data.charCodeAt(0);
              if (quot === data.charCodeAt(data.length - 1) && isQuote(quot)) {
                data = data.slice(1, -1);
              }
            }
            data = unescapeCSS(data);
          }
        }
        tokens.push({ type: SelectorType.Pseudo, name, data });
        break;
      }
      case 44: {
        finalizeSubselector();
        tokens = [];
        stripWhitespace(1);
        break;
      }
      default: {
        if (selector.startsWith("/*", selectorIndex)) {
          const endIndex = selector.indexOf("*/", selectorIndex + 2);
          if (endIndex < 0) {
            throw new Error("Comment was not terminated");
          }
          selectorIndex = endIndex + 2;
          if (tokens.length === 0) {
            stripWhitespace(0);
          }
          break;
        }
        let namespace = null;
        let name;
        if (firstChar === 42) {
          selectorIndex += 1;
          name = "*";
        } else if (firstChar === 124) {
          name = "";
          if (selector.charCodeAt(selectorIndex + 1) === 124) {
            addTraversal(SelectorType.ColumnCombinator);
            stripWhitespace(2);
            break;
          }
        } else if (reName.test(selector.slice(selectorIndex))) {
          name = getName2(0);
        } else {
          break loop;
        }
        if (selector.charCodeAt(selectorIndex) === 124 && selector.charCodeAt(selectorIndex + 1) !== 124) {
          namespace = name;
          if (selector.charCodeAt(selectorIndex + 1) === 42) {
            name = "*";
            selectorIndex += 2;
          } else {
            name = getName2(1);
          }
        }
        tokens.push(name === "*" ? { type: SelectorType.Universal, namespace } : { type: SelectorType.Tag, name, namespace });
      }
    }
  }
  finalizeSubselector();
  return selectorIndex;
}
var procedure = /* @__PURE__ */ new Map([
  [SelectorType.Universal, 50],
  [SelectorType.Tag, 30],
  [SelectorType.Attribute, 1],
  [SelectorType.Pseudo, 0]
]);
function isTraversal(token) {
  return !procedure.has(token.type);
}
var attributes = /* @__PURE__ */ new Map([
  [AttributeAction.Exists, 10],
  [AttributeAction.Equals, 8],
  [AttributeAction.Not, 7],
  [AttributeAction.Start, 6],
  [AttributeAction.End, 6],
  [AttributeAction.Any, 5]
]);
function sortByProcedure(arr) {
  const procs = arr.map(getProcedure);
  for (let i = 1; i < arr.length; i++) {
    const procNew = procs[i];
    if (procNew < 0)
      continue;
    for (let j = i - 1; j >= 0 && procNew < procs[j]; j--) {
      const token = arr[j + 1];
      arr[j + 1] = arr[j];
      arr[j] = token;
      procs[j + 1] = procs[j];
      procs[j] = procNew;
    }
  }
}
function getProcedure(token) {
  var _a2, _b;
  let proc = (_a2 = procedure.get(token.type)) !== null && _a2 !== void 0 ? _a2 : -1;
  if (token.type === SelectorType.Attribute) {
    proc = (_b = attributes.get(token.action)) !== null && _b !== void 0 ? _b : 4;
    if (token.action === AttributeAction.Equals && token.name === "id") {
      proc = 9;
    }
    if (token.ignoreCase) {
      proc >>= 1;
    }
  } else if (token.type === SelectorType.Pseudo) {
    if (!token.data) {
      proc = 3;
    } else if (token.name === "has" || token.name === "contains") {
      proc = 0;
    } else if (Array.isArray(token.data)) {
      proc = Math.min(...token.data.map((d) => Math.min(...d.map(getProcedure))));
      if (proc < 0) {
        proc = 0;
      }
    } else {
      proc = 2;
    }
  }
  return proc;
}
var reChars = /[-[\]{}()*+?.,\\^$|#\s]/g;
function escapeRegex(value2) {
  return value2.replace(reChars, "\\$&");
}
var caseInsensitiveAttributes = /* @__PURE__ */ new Set([
  "accept",
  "accept-charset",
  "align",
  "alink",
  "axis",
  "bgcolor",
  "charset",
  "checked",
  "clear",
  "codetype",
  "color",
  "compact",
  "declare",
  "defer",
  "dir",
  "direction",
  "disabled",
  "enctype",
  "face",
  "frame",
  "hreflang",
  "http-equiv",
  "lang",
  "language",
  "link",
  "media",
  "method",
  "multiple",
  "nohref",
  "noresize",
  "noshade",
  "nowrap",
  "readonly",
  "rel",
  "rev",
  "rules",
  "scope",
  "scrolling",
  "selected",
  "shape",
  "target",
  "text",
  "type",
  "valign",
  "valuetype",
  "vlink"
]);
function shouldIgnoreCase(selector, options) {
  return typeof selector.ignoreCase === "boolean" ? selector.ignoreCase : selector.ignoreCase === "quirks" ? !!options.quirksMode : !options.xmlMode && caseInsensitiveAttributes.has(selector.name);
}
var attributeRules = {
  equals(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name } = data;
    let { value: value2 } = data;
    if (shouldIgnoreCase(data, options)) {
      value2 = value2.toLowerCase();
      return (elem) => {
        const attr = adapter2.getAttributeValue(elem, name);
        return attr != null && attr.length === value2.length && attr.toLowerCase() === value2 && next(elem);
      };
    }
    return (elem) => adapter2.getAttributeValue(elem, name) === value2 && next(elem);
  },
  hyphen(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name } = data;
    let { value: value2 } = data;
    const len = value2.length;
    if (shouldIgnoreCase(data, options)) {
      value2 = value2.toLowerCase();
      return function hyphenIC(elem) {
        const attr = adapter2.getAttributeValue(elem, name);
        return attr != null && (attr.length === len || attr.charAt(len) === "-") && attr.substr(0, len).toLowerCase() === value2 && next(elem);
      };
    }
    return function hyphen(elem) {
      const attr = adapter2.getAttributeValue(elem, name);
      return attr != null && (attr.length === len || attr.charAt(len) === "-") && attr.substr(0, len) === value2 && next(elem);
    };
  },
  element(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name, value: value2 } = data;
    if (/\s/.test(value2)) {
      return boolbase.falseFunc;
    }
    const regex = new RegExp(`(?:^|\\s)${escapeRegex(value2)}(?:$|\\s)`, shouldIgnoreCase(data, options) ? "i" : "");
    return function element(elem) {
      const attr = adapter2.getAttributeValue(elem, name);
      return attr != null && attr.length >= value2.length && regex.test(attr) && next(elem);
    };
  },
  exists(next, { name }, { adapter: adapter2 }) {
    return (elem) => adapter2.hasAttrib(elem, name) && next(elem);
  },
  start(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name } = data;
    let { value: value2 } = data;
    const len = value2.length;
    if (len === 0) {
      return boolbase.falseFunc;
    }
    if (shouldIgnoreCase(data, options)) {
      value2 = value2.toLowerCase();
      return (elem) => {
        const attr = adapter2.getAttributeValue(elem, name);
        return attr != null && attr.length >= len && attr.substr(0, len).toLowerCase() === value2 && next(elem);
      };
    }
    return (elem) => {
      var _a2;
      return !!((_a2 = adapter2.getAttributeValue(elem, name)) === null || _a2 === void 0 ? void 0 : _a2.startsWith(value2)) && next(elem);
    };
  },
  end(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name } = data;
    let { value: value2 } = data;
    const len = -value2.length;
    if (len === 0) {
      return boolbase.falseFunc;
    }
    if (shouldIgnoreCase(data, options)) {
      value2 = value2.toLowerCase();
      return (elem) => {
        var _a2;
        return ((_a2 = adapter2.getAttributeValue(elem, name)) === null || _a2 === void 0 ? void 0 : _a2.substr(len).toLowerCase()) === value2 && next(elem);
      };
    }
    return (elem) => {
      var _a2;
      return !!((_a2 = adapter2.getAttributeValue(elem, name)) === null || _a2 === void 0 ? void 0 : _a2.endsWith(value2)) && next(elem);
    };
  },
  any(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name, value: value2 } = data;
    if (value2 === "") {
      return boolbase.falseFunc;
    }
    if (shouldIgnoreCase(data, options)) {
      const regex = new RegExp(escapeRegex(value2), "i");
      return function anyIC(elem) {
        const attr = adapter2.getAttributeValue(elem, name);
        return attr != null && attr.length >= value2.length && regex.test(attr) && next(elem);
      };
    }
    return (elem) => {
      var _a2;
      return !!((_a2 = adapter2.getAttributeValue(elem, name)) === null || _a2 === void 0 ? void 0 : _a2.includes(value2)) && next(elem);
    };
  },
  not(next, data, options) {
    const { adapter: adapter2 } = options;
    const { name } = data;
    let { value: value2 } = data;
    if (value2 === "") {
      return (elem) => !!adapter2.getAttributeValue(elem, name) && next(elem);
    } else if (shouldIgnoreCase(data, options)) {
      value2 = value2.toLowerCase();
      return (elem) => {
        const attr = adapter2.getAttributeValue(elem, name);
        return (attr == null || attr.length !== value2.length || attr.toLowerCase() !== value2) && next(elem);
      };
    }
    return (elem) => adapter2.getAttributeValue(elem, name) !== value2 && next(elem);
  }
};
var whitespace = /* @__PURE__ */ new Set([9, 10, 12, 13, 32]);
var ZERO = "0".charCodeAt(0);
var NINE = "9".charCodeAt(0);
function parse$2(formula) {
  formula = formula.trim().toLowerCase();
  if (formula === "even") {
    return [2, 0];
  } else if (formula === "odd") {
    return [2, 1];
  }
  let idx = 0;
  let a = 0;
  let sign = readSign();
  let number2 = readNumber();
  if (idx < formula.length && formula.charAt(idx) === "n") {
    idx++;
    a = sign * (number2 !== null && number2 !== void 0 ? number2 : 1);
    skipWhitespace();
    if (idx < formula.length) {
      sign = readSign();
      skipWhitespace();
      number2 = readNumber();
    } else {
      sign = number2 = 0;
    }
  }
  if (number2 === null || idx < formula.length) {
    throw new Error(`n-th rule couldn't be parsed ('${formula}')`);
  }
  return [a, sign * number2];
  function readSign() {
    if (formula.charAt(idx) === "-") {
      idx++;
      return -1;
    }
    if (formula.charAt(idx) === "+") {
      idx++;
    }
    return 1;
  }
  function readNumber() {
    const start = idx;
    let value2 = 0;
    while (idx < formula.length && formula.charCodeAt(idx) >= ZERO && formula.charCodeAt(idx) <= NINE) {
      value2 = value2 * 10 + (formula.charCodeAt(idx) - ZERO);
      idx++;
    }
    return idx === start ? null : value2;
  }
  function skipWhitespace() {
    while (idx < formula.length && whitespace.has(formula.charCodeAt(idx))) {
      idx++;
    }
  }
}
function compile$2(parsed) {
  const a = parsed[0];
  const b = parsed[1] - 1;
  if (b < 0 && a <= 0)
    return boolbase.falseFunc;
  if (a === -1)
    return (index2) => index2 <= b;
  if (a === 0)
    return (index2) => index2 === b;
  if (a === 1)
    return b < 0 ? boolbase.trueFunc : (index2) => index2 >= b;
  const absA = Math.abs(a);
  const bMod = (b % absA + absA) % absA;
  return a > 1 ? (index2) => index2 >= b && index2 % absA === bMod : (index2) => index2 <= b && index2 % absA === bMod;
}
function nthCheck(formula) {
  return compile$2(parse$2(formula));
}
function getChildFunc(next, adapter2) {
  return (elem) => {
    const parent = adapter2.getParent(elem);
    return parent != null && adapter2.isTag(parent) && next(elem);
  };
}
var filters = {
  contains(next, text, { adapter: adapter2 }) {
    return function contains(elem) {
      return next(elem) && adapter2.getText(elem).includes(text);
    };
  },
  icontains(next, text, { adapter: adapter2 }) {
    const itext = text.toLowerCase();
    return function icontains(elem) {
      return next(elem) && adapter2.getText(elem).toLowerCase().includes(itext);
    };
  },
  // Location specific methods
  "nth-child"(next, rule, { adapter: adapter2, equals }) {
    const func = nthCheck(rule);
    if (func === boolbase.falseFunc)
      return boolbase.falseFunc;
    if (func === boolbase.trueFunc)
      return getChildFunc(next, adapter2);
    return function nthChild(elem) {
      const siblings = adapter2.getSiblings(elem);
      let pos = 0;
      for (let i = 0; i < siblings.length; i++) {
        if (equals(elem, siblings[i]))
          break;
        if (adapter2.isTag(siblings[i])) {
          pos++;
        }
      }
      return func(pos) && next(elem);
    };
  },
  "nth-last-child"(next, rule, { adapter: adapter2, equals }) {
    const func = nthCheck(rule);
    if (func === boolbase.falseFunc)
      return boolbase.falseFunc;
    if (func === boolbase.trueFunc)
      return getChildFunc(next, adapter2);
    return function nthLastChild(elem) {
      const siblings = adapter2.getSiblings(elem);
      let pos = 0;
      for (let i = siblings.length - 1; i >= 0; i--) {
        if (equals(elem, siblings[i]))
          break;
        if (adapter2.isTag(siblings[i])) {
          pos++;
        }
      }
      return func(pos) && next(elem);
    };
  },
  "nth-of-type"(next, rule, { adapter: adapter2, equals }) {
    const func = nthCheck(rule);
    if (func === boolbase.falseFunc)
      return boolbase.falseFunc;
    if (func === boolbase.trueFunc)
      return getChildFunc(next, adapter2);
    return function nthOfType(elem) {
      const siblings = adapter2.getSiblings(elem);
      let pos = 0;
      for (let i = 0; i < siblings.length; i++) {
        const currentSibling = siblings[i];
        if (equals(elem, currentSibling))
          break;
        if (adapter2.isTag(currentSibling) && adapter2.getName(currentSibling) === adapter2.getName(elem)) {
          pos++;
        }
      }
      return func(pos) && next(elem);
    };
  },
  "nth-last-of-type"(next, rule, { adapter: adapter2, equals }) {
    const func = nthCheck(rule);
    if (func === boolbase.falseFunc)
      return boolbase.falseFunc;
    if (func === boolbase.trueFunc)
      return getChildFunc(next, adapter2);
    return function nthLastOfType(elem) {
      const siblings = adapter2.getSiblings(elem);
      let pos = 0;
      for (let i = siblings.length - 1; i >= 0; i--) {
        const currentSibling = siblings[i];
        if (equals(elem, currentSibling))
          break;
        if (adapter2.isTag(currentSibling) && adapter2.getName(currentSibling) === adapter2.getName(elem)) {
          pos++;
        }
      }
      return func(pos) && next(elem);
    };
  },
  // TODO determine the actual root element
  root(next, _rule, { adapter: adapter2 }) {
    return (elem) => {
      const parent = adapter2.getParent(elem);
      return (parent == null || !adapter2.isTag(parent)) && next(elem);
    };
  },
  scope(next, rule, options, context) {
    const { equals } = options;
    if (!context || context.length === 0) {
      return filters["root"](next, rule, options);
    }
    if (context.length === 1) {
      return (elem) => equals(context[0], elem) && next(elem);
    }
    return (elem) => context.includes(elem) && next(elem);
  },
  hover: dynamicStatePseudo("isHovered"),
  visited: dynamicStatePseudo("isVisited"),
  active: dynamicStatePseudo("isActive")
};
function dynamicStatePseudo(name) {
  return function dynamicPseudo(next, _rule, { adapter: adapter2 }) {
    const func = adapter2[name];
    if (typeof func !== "function") {
      return boolbase.falseFunc;
    }
    return function active(elem) {
      return func(elem) && next(elem);
    };
  };
}
var pseudos = {
  empty(elem, { adapter: adapter2 }) {
    return !adapter2.getChildren(elem).some((elem2) => (
      // FIXME: `getText` call is potentially expensive.
      adapter2.isTag(elem2) || adapter2.getText(elem2) !== ""
    ));
  },
  "first-child"(elem, { adapter: adapter2, equals }) {
    if (adapter2.prevElementSibling) {
      return adapter2.prevElementSibling(elem) == null;
    }
    const firstChild = adapter2.getSiblings(elem).find((elem2) => adapter2.isTag(elem2));
    return firstChild != null && equals(elem, firstChild);
  },
  "last-child"(elem, { adapter: adapter2, equals }) {
    const siblings = adapter2.getSiblings(elem);
    for (let i = siblings.length - 1; i >= 0; i--) {
      if (equals(elem, siblings[i]))
        return true;
      if (adapter2.isTag(siblings[i]))
        break;
    }
    return false;
  },
  "first-of-type"(elem, { adapter: adapter2, equals }) {
    const siblings = adapter2.getSiblings(elem);
    const elemName = adapter2.getName(elem);
    for (let i = 0; i < siblings.length; i++) {
      const currentSibling = siblings[i];
      if (equals(elem, currentSibling))
        return true;
      if (adapter2.isTag(currentSibling) && adapter2.getName(currentSibling) === elemName) {
        break;
      }
    }
    return false;
  },
  "last-of-type"(elem, { adapter: adapter2, equals }) {
    const siblings = adapter2.getSiblings(elem);
    const elemName = adapter2.getName(elem);
    for (let i = siblings.length - 1; i >= 0; i--) {
      const currentSibling = siblings[i];
      if (equals(elem, currentSibling))
        return true;
      if (adapter2.isTag(currentSibling) && adapter2.getName(currentSibling) === elemName) {
        break;
      }
    }
    return false;
  },
  "only-of-type"(elem, { adapter: adapter2, equals }) {
    const elemName = adapter2.getName(elem);
    return adapter2.getSiblings(elem).every((sibling) => equals(elem, sibling) || !adapter2.isTag(sibling) || adapter2.getName(sibling) !== elemName);
  },
  "only-child"(elem, { adapter: adapter2, equals }) {
    return adapter2.getSiblings(elem).every((sibling) => equals(elem, sibling) || !adapter2.isTag(sibling));
  }
};
function verifyPseudoArgs(func, name, subselect, argIndex) {
  if (subselect === null) {
    if (func.length > argIndex) {
      throw new Error(`Pseudo-class :${name} requires an argument`);
    }
  } else if (func.length === argIndex) {
    throw new Error(`Pseudo-class :${name} doesn't have any arguments`);
  }
}
var aliases = {
  // Links
  "any-link": ":is(a, area, link)[href]",
  link: ":any-link:not(:visited)",
  // Forms
  // https://html.spec.whatwg.org/multipage/scripting.html#disabled-elements
  disabled: `:is(
        :is(button, input, select, textarea, optgroup, option)[disabled],
        optgroup[disabled] > option,
        fieldset[disabled]:not(fieldset[disabled] legend:first-of-type *)
    )`,
  enabled: ":not(:disabled)",
  checked: ":is(:is(input[type=radio], input[type=checkbox])[checked], option:selected)",
  required: ":is(input, select, textarea)[required]",
  optional: ":is(input, select, textarea):not([required])",
  // JQuery extensions
  // https://html.spec.whatwg.org/multipage/form-elements.html#concept-option-selectedness
  selected: "option:is([selected], select:not([multiple]):not(:has(> option[selected])) > :first-of-type)",
  checkbox: "[type=checkbox]",
  file: "[type=file]",
  password: "[type=password]",
  radio: "[type=radio]",
  reset: "[type=reset]",
  image: "[type=image]",
  submit: "[type=submit]",
  parent: ":not(:empty)",
  header: ":is(h1, h2, h3, h4, h5, h6)",
  button: ":is(button, input[type=button])",
  input: ":is(input, textarea, select, button)",
  text: "input:is(:not([type!='']), [type=text])"
};
var PLACEHOLDER_ELEMENT = {};
function ensureIsTag(next, adapter2) {
  if (next === boolbase.falseFunc)
    return boolbase.falseFunc;
  return (elem) => adapter2.isTag(elem) && next(elem);
}
function getNextSiblings(elem, adapter2) {
  const siblings = adapter2.getSiblings(elem);
  if (siblings.length <= 1)
    return [];
  const elemIndex = siblings.indexOf(elem);
  if (elemIndex < 0 || elemIndex === siblings.length - 1)
    return [];
  return siblings.slice(elemIndex + 1).filter(adapter2.isTag);
}
function copyOptions(options) {
  return {
    xmlMode: !!options.xmlMode,
    lowerCaseAttributeNames: !!options.lowerCaseAttributeNames,
    lowerCaseTags: !!options.lowerCaseTags,
    quirksMode: !!options.quirksMode,
    cacheResults: !!options.cacheResults,
    pseudos: options.pseudos,
    adapter: options.adapter,
    equals: options.equals
  };
}
var is$1 = (next, token, options, context, compileToken2) => {
  const func = compileToken2(token, copyOptions(options), context);
  return func === boolbase.trueFunc ? next : func === boolbase.falseFunc ? boolbase.falseFunc : (elem) => func(elem) && next(elem);
};
var subselects = {
  is: is$1,
  /**
   * `:matches` and `:where` are aliases for `:is`.
   */
  matches: is$1,
  where: is$1,
  not(next, token, options, context, compileToken2) {
    const func = compileToken2(token, copyOptions(options), context);
    return func === boolbase.falseFunc ? next : func === boolbase.trueFunc ? boolbase.falseFunc : (elem) => !func(elem) && next(elem);
  },
  has(next, subselect, options, _context, compileToken2) {
    const { adapter: adapter2 } = options;
    const opts = copyOptions(options);
    opts.relativeSelector = true;
    const context = subselect.some((s) => s.some(isTraversal)) ? (
      // Used as a placeholder. Will be replaced with the actual element.
      [PLACEHOLDER_ELEMENT]
    ) : void 0;
    const compiled = compileToken2(subselect, opts, context);
    if (compiled === boolbase.falseFunc)
      return boolbase.falseFunc;
    const hasElement = ensureIsTag(compiled, adapter2);
    if (context && compiled !== boolbase.trueFunc) {
      const { shouldTestNextSiblings = false } = compiled;
      return (elem) => {
        if (!next(elem))
          return false;
        context[0] = elem;
        const childs = adapter2.getChildren(elem);
        const nextElements = shouldTestNextSiblings ? [...childs, ...getNextSiblings(elem, adapter2)] : childs;
        return adapter2.existsOne(hasElement, nextElements);
      };
    }
    return (elem) => next(elem) && adapter2.existsOne(hasElement, adapter2.getChildren(elem));
  }
};
function compilePseudoSelector(next, selector, options, context, compileToken2) {
  var _a2;
  const { name, data } = selector;
  if (Array.isArray(data)) {
    if (!(name in subselects)) {
      throw new Error(`Unknown pseudo-class :${name}(${data})`);
    }
    return subselects[name](next, data, options, context, compileToken2);
  }
  const userPseudo = (_a2 = options.pseudos) === null || _a2 === void 0 ? void 0 : _a2[name];
  const stringPseudo = typeof userPseudo === "string" ? userPseudo : aliases[name];
  if (typeof stringPseudo === "string") {
    if (data != null) {
      throw new Error(`Pseudo ${name} doesn't have any arguments`);
    }
    const alias = parse$3(stringPseudo);
    return subselects["is"](next, alias, options, context, compileToken2);
  }
  if (typeof userPseudo === "function") {
    verifyPseudoArgs(userPseudo, name, data, 1);
    return (elem) => userPseudo(elem, data) && next(elem);
  }
  if (name in filters) {
    return filters[name](next, data, options, context);
  }
  if (name in pseudos) {
    const pseudo = pseudos[name];
    verifyPseudoArgs(pseudo, name, data, 2);
    return (elem) => pseudo(elem, options, data) && next(elem);
  }
  throw new Error(`Unknown pseudo-class :${name}`);
}
function getElementParent(node, adapter2) {
  const parent = adapter2.getParent(node);
  if (parent && adapter2.isTag(parent)) {
    return parent;
  }
  return null;
}
function compileGeneralSelector(next, selector, options, context, compileToken2) {
  const { adapter: adapter2, equals } = options;
  switch (selector.type) {
    case SelectorType.PseudoElement: {
      throw new Error("Pseudo-elements are not supported by css-select");
    }
    case SelectorType.ColumnCombinator: {
      throw new Error("Column combinators are not yet supported by css-select");
    }
    case SelectorType.Attribute: {
      if (selector.namespace != null) {
        throw new Error("Namespaced attributes are not yet supported by css-select");
      }
      if (!options.xmlMode || options.lowerCaseAttributeNames) {
        selector.name = selector.name.toLowerCase();
      }
      return attributeRules[selector.action](next, selector, options);
    }
    case SelectorType.Pseudo: {
      return compilePseudoSelector(next, selector, options, context, compileToken2);
    }
    // Tags
    case SelectorType.Tag: {
      if (selector.namespace != null) {
        throw new Error("Namespaced tag names are not yet supported by css-select");
      }
      let { name } = selector;
      if (!options.xmlMode || options.lowerCaseTags) {
        name = name.toLowerCase();
      }
      return function tag(elem) {
        return adapter2.getName(elem) === name && next(elem);
      };
    }
    // Traversal
    case SelectorType.Descendant: {
      if (options.cacheResults === false || typeof WeakSet === "undefined") {
        return function descendant(elem) {
          let current = elem;
          while (current = getElementParent(current, adapter2)) {
            if (next(current)) {
              return true;
            }
          }
          return false;
        };
      }
      const isFalseCache = /* @__PURE__ */ new WeakSet();
      return function cachedDescendant(elem) {
        let current = elem;
        while (current = getElementParent(current, adapter2)) {
          if (!isFalseCache.has(current)) {
            if (adapter2.isTag(current) && next(current)) {
              return true;
            }
            isFalseCache.add(current);
          }
        }
        return false;
      };
    }
    case "_flexibleDescendant": {
      return function flexibleDescendant(elem) {
        let current = elem;
        do {
          if (next(current))
            return true;
        } while (current = getElementParent(current, adapter2));
        return false;
      };
    }
    case SelectorType.Parent: {
      return function parent(elem) {
        return adapter2.getChildren(elem).some((elem2) => adapter2.isTag(elem2) && next(elem2));
      };
    }
    case SelectorType.Child: {
      return function child(elem) {
        const parent = adapter2.getParent(elem);
        return parent != null && adapter2.isTag(parent) && next(parent);
      };
    }
    case SelectorType.Sibling: {
      return function sibling(elem) {
        const siblings = adapter2.getSiblings(elem);
        for (let i = 0; i < siblings.length; i++) {
          const currentSibling = siblings[i];
          if (equals(elem, currentSibling))
            break;
          if (adapter2.isTag(currentSibling) && next(currentSibling)) {
            return true;
          }
        }
        return false;
      };
    }
    case SelectorType.Adjacent: {
      if (adapter2.prevElementSibling) {
        return function adjacent(elem) {
          const previous = adapter2.prevElementSibling(elem);
          return previous != null && next(previous);
        };
      }
      return function adjacent(elem) {
        const siblings = adapter2.getSiblings(elem);
        let lastElement;
        for (let i = 0; i < siblings.length; i++) {
          const currentSibling = siblings[i];
          if (equals(elem, currentSibling))
            break;
          if (adapter2.isTag(currentSibling)) {
            lastElement = currentSibling;
          }
        }
        return !!lastElement && next(lastElement);
      };
    }
    case SelectorType.Universal: {
      if (selector.namespace != null && selector.namespace !== "*") {
        throw new Error("Namespaced universal selectors are not yet supported by css-select");
      }
      return next;
    }
  }
}
function compile$1(selector, options, context) {
  const next = compileUnsafe(selector, options, context);
  return ensureIsTag(next, options.adapter);
}
function compileUnsafe(selector, options, context) {
  const token = typeof selector === "string" ? parse$3(selector) : selector;
  return compileToken(token, options, context);
}
function includesScopePseudo(t) {
  return t.type === SelectorType.Pseudo && (t.name === "scope" || Array.isArray(t.data) && t.data.some((data) => data.some(includesScopePseudo)));
}
var DESCENDANT_TOKEN = { type: SelectorType.Descendant };
var FLEXIBLE_DESCENDANT_TOKEN = {
  type: "_flexibleDescendant"
};
var SCOPE_TOKEN = {
  type: SelectorType.Pseudo,
  name: "scope",
  data: null
};
function absolutize(token, { adapter: adapter2 }, context) {
  const hasContext = !!(context === null || context === void 0 ? void 0 : context.every((e) => {
    const parent = adapter2.isTag(e) && adapter2.getParent(e);
    return e === PLACEHOLDER_ELEMENT || parent && adapter2.isTag(parent);
  }));
  for (const t of token) {
    if (t.length > 0 && isTraversal(t[0]) && t[0].type !== SelectorType.Descendant) ;
    else if (hasContext && !t.some(includesScopePseudo)) {
      t.unshift(DESCENDANT_TOKEN);
    } else {
      continue;
    }
    t.unshift(SCOPE_TOKEN);
  }
}
function compileToken(token, options, context) {
  var _a2;
  token.forEach(sortByProcedure);
  context = (_a2 = options.context) !== null && _a2 !== void 0 ? _a2 : context;
  const isArrayContext = Array.isArray(context);
  const finalContext = context && (Array.isArray(context) ? context : [context]);
  if (options.relativeSelector !== false) {
    absolutize(token, options, finalContext);
  } else if (token.some((t) => t.length > 0 && isTraversal(t[0]))) {
    throw new Error("Relative selectors are not allowed when the `relativeSelector` option is disabled");
  }
  let shouldTestNextSiblings = false;
  const query2 = token.map((rules) => {
    if (rules.length >= 2) {
      const [first, second] = rules;
      if (first.type !== SelectorType.Pseudo || first.name !== "scope") ;
      else if (isArrayContext && second.type === SelectorType.Descendant) {
        rules[1] = FLEXIBLE_DESCENDANT_TOKEN;
      } else if (second.type === SelectorType.Adjacent || second.type === SelectorType.Sibling) {
        shouldTestNextSiblings = true;
      }
    }
    return compileRules(rules, options, finalContext);
  }).reduce(reduceRules, boolbase.falseFunc);
  query2.shouldTestNextSiblings = shouldTestNextSiblings;
  return query2;
}
function compileRules(rules, options, context) {
  var _a2;
  return rules.reduce((previous, rule) => previous === boolbase.falseFunc ? boolbase.falseFunc : compileGeneralSelector(previous, rule, options, context, compileToken), (_a2 = options.rootFunc) !== null && _a2 !== void 0 ? _a2 : boolbase.trueFunc);
}
function reduceRules(a, b) {
  if (b === boolbase.falseFunc || a === boolbase.trueFunc) {
    return a;
  }
  if (a === boolbase.falseFunc || b === boolbase.trueFunc) {
    return b;
  }
  return function combine(elem) {
    return a(elem) || b(elem);
  };
}
var defaultEquals = (a, b) => a === b;
var defaultOptions = {
  adapter: DomUtils,
  equals: defaultEquals
};
function convertOptionFormats(options) {
  var _a2, _b, _c, _d;
  const opts = options !== null && options !== void 0 ? options : defaultOptions;
  (_a2 = opts.adapter) !== null && _a2 !== void 0 ? _a2 : opts.adapter = DomUtils;
  (_b = opts.equals) !== null && _b !== void 0 ? _b : opts.equals = (_d = (_c = opts.adapter) === null || _c === void 0 ? void 0 : _c.equals) !== null && _d !== void 0 ? _d : defaultEquals;
  return opts;
}
function wrapCompile(func) {
  return function addAdapter(selector, options, context) {
    const opts = convertOptionFormats(options);
    return func(selector, opts, context);
  };
}
var compile = wrapCompile(compile$1);
function is(elem, query2, options) {
  const opts = convertOptionFormats(options);
  return (typeof query2 === "function" ? query2 : compile$1(query2, opts))(elem);
}
var { isArray } = Array;
var isTag = ({ nodeType }) => nodeType === ELEMENT_NODE;
var existsOne = (test, elements) => elements.some(
  (element) => isTag(element) && (test(element) || existsOne(test, getChildren(element)))
);
var getAttributeValue = (element, name) => name === "class" ? element.classList.value : element.getAttribute(name);
var getChildren = ({ childNodes }) => childNodes;
var getName = (element) => {
  const { localName } = element;
  return ignoreCase(element) ? localName.toLowerCase() : localName;
};
var getParent = ({ parentNode }) => parentNode;
var getSiblings = (element) => {
  const { parentNode } = element;
  return parentNode ? getChildren(parentNode) : element;
};
var getText = (node) => {
  if (isArray(node))
    return node.map(getText).join("");
  if (isTag(node))
    return getText(getChildren(node));
  if (node.nodeType === TEXT_NODE)
    return node.data;
  return "";
};
var hasAttrib = (element, name) => element.hasAttribute(name);
var removeSubsets = (nodes) => {
  let { length } = nodes;
  while (length--) {
    const node = nodes[length];
    if (length && -1 < nodes.lastIndexOf(node, length - 1)) {
      nodes.splice(length, 1);
      continue;
    }
    for (let { parentNode } = node; parentNode; parentNode = parentNode.parentNode) {
      if (nodes.includes(parentNode)) {
        nodes.splice(length, 1);
        break;
      }
    }
  }
  return nodes;
};
var findAll = (test, nodes) => {
  const matches2 = [];
  for (const node of nodes) {
    if (isTag(node)) {
      if (test(node))
        matches2.push(node);
      matches2.push(...findAll(test, getChildren(node)));
    }
  }
  return matches2;
};
var findOne = (test, nodes) => {
  for (let node of nodes)
    if (test(node) || (node = findOne(test, getChildren(node))))
      return node;
  return null;
};
var adapter = {
  isTag,
  existsOne,
  getAttributeValue,
  getChildren,
  getName,
  getParent,
  getSiblings,
  getText,
  hasAttrib,
  removeSubsets,
  findAll,
  findOne
};
var prepareMatch = (element, selectors) => compile(
  selectors,
  {
    context: selectors.includes(":scope") ? element : void 0,
    xmlMode: !ignoreCase(element),
    adapter
  }
);
var matches = (element, selectors) => is(
  element,
  selectors,
  {
    strict: true,
    context: selectors.includes(":scope") ? element : void 0,
    xmlMode: !ignoreCase(element),
    adapter
  }
);
var Text$1 = class Text2 extends CharacterData$1 {
  constructor(ownerDocument, data = "") {
    super(ownerDocument, "#text", TEXT_NODE, data);
  }
  get wholeText() {
    const text = [];
    let { previousSibling: previousSibling2, nextSibling: nextSibling2 } = this;
    while (previousSibling2) {
      if (previousSibling2.nodeType === TEXT_NODE)
        text.unshift(previousSibling2[VALUE]);
      else
        break;
      previousSibling2 = previousSibling2.previousSibling;
    }
    text.push(this[VALUE]);
    while (nextSibling2) {
      if (nextSibling2.nodeType === TEXT_NODE)
        text.push(nextSibling2[VALUE]);
      else
        break;
      nextSibling2 = nextSibling2.nextSibling;
    }
    return text.join("");
  }
  cloneNode() {
    const { ownerDocument, [VALUE]: data } = this;
    return new Text2(ownerDocument, data);
  }
  toString() {
    return escape(this[VALUE]);
  }
};
var isNode = (node) => node instanceof Node$1;
var insert = (parentNode, child, nodes) => {
  const { ownerDocument } = parentNode;
  for (const node of nodes)
    parentNode.insertBefore(
      isNode(node) ? node : new Text$1(ownerDocument, node),
      child
    );
};
var ParentNode = class extends Node$1 {
  constructor(ownerDocument, localName, nodeType) {
    super(ownerDocument, localName, nodeType);
    this[PRIVATE] = null;
    this[NEXT] = this[END] = {
      [NEXT]: null,
      [PREV]: this,
      [START]: this,
      nodeType: NODE_END,
      ownerDocument: this.ownerDocument,
      parentNode: null
    };
  }
  get childNodes() {
    const childNodes = new NodeList();
    let { firstChild } = this;
    while (firstChild) {
      childNodes.push(firstChild);
      firstChild = nextSibling(firstChild);
    }
    return childNodes;
  }
  get children() {
    const children = new NodeList();
    let { firstElementChild } = this;
    while (firstElementChild) {
      children.push(firstElementChild);
      firstElementChild = nextElementSibling(firstElementChild);
    }
    return children;
  }
  /**
   * @returns {NodeStruct | null}
   */
  get firstChild() {
    let { [NEXT]: next, [END]: end } = this;
    while (next.nodeType === ATTRIBUTE_NODE)
      next = next[NEXT];
    return next === end ? null : next;
  }
  /**
   * @returns {NodeStruct | null}
   */
  get firstElementChild() {
    let { firstChild } = this;
    while (firstChild) {
      if (firstChild.nodeType === ELEMENT_NODE)
        return firstChild;
      firstChild = nextSibling(firstChild);
    }
    return null;
  }
  get lastChild() {
    const prev = this[END][PREV];
    switch (prev.nodeType) {
      case NODE_END:
        return prev[START];
      case ATTRIBUTE_NODE:
        return null;
    }
    return prev === this ? null : prev;
  }
  get lastElementChild() {
    let { lastChild } = this;
    while (lastChild) {
      if (lastChild.nodeType === ELEMENT_NODE)
        return lastChild;
      lastChild = previousSibling(lastChild);
    }
    return null;
  }
  get childElementCount() {
    return this.children.length;
  }
  prepend(...nodes) {
    insert(this, this.firstChild, nodes);
  }
  append(...nodes) {
    insert(this, this[END], nodes);
  }
  replaceChildren(...nodes) {
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end && next.nodeType === ATTRIBUTE_NODE)
      next = next[NEXT];
    while (next !== end) {
      const after2 = getEnd(next)[NEXT];
      next.remove();
      next = after2;
    }
    if (nodes.length)
      insert(this, end, nodes);
  }
  getElementsByClassName(className) {
    const elements = new NodeList();
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE && next.hasAttribute("class") && next.classList.has(className))
        elements.push(next);
      next = next[NEXT];
    }
    return elements;
  }
  getElementsByTagName(tagName2) {
    const elements = new NodeList();
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE && (next.localName === tagName2 || localCase(next) === tagName2))
        elements.push(next);
      next = next[NEXT];
    }
    return elements;
  }
  querySelector(selectors) {
    const matches2 = prepareMatch(this, selectors);
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE && matches2(next))
        return next;
      next = next.nodeType === ELEMENT_NODE && next.localName === "template" ? next[END] : next[NEXT];
    }
    return null;
  }
  querySelectorAll(selectors) {
    const matches2 = prepareMatch(this, selectors);
    const elements = new NodeList();
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE && matches2(next))
        elements.push(next);
      next = next.nodeType === ELEMENT_NODE && next.localName === "template" ? next[END] : next[NEXT];
    }
    return elements;
  }
  appendChild(node) {
    return this.insertBefore(node, this[END]);
  }
  contains(node) {
    let parentNode = node;
    while (parentNode && parentNode !== this)
      parentNode = parentNode.parentNode;
    return parentNode === this;
  }
  insertBefore(node, before2 = null) {
    if (node === before2)
      return node;
    if (node === this)
      throw new Error("unable to append a node to itself");
    const next = before2 || this[END];
    switch (node.nodeType) {
      case ELEMENT_NODE:
        node.remove();
        node.parentNode = this;
        knownBoundaries(next[PREV], node, next);
        moCallback(node, null);
        connectedCallback(node);
        break;
      case DOCUMENT_FRAGMENT_NODE: {
        let { [PRIVATE]: parentNode, firstChild, lastChild } = node;
        if (firstChild) {
          knownSegment(next[PREV], firstChild, lastChild, next);
          knownAdjacent(node, node[END]);
          if (parentNode)
            parentNode.replaceChildren();
          do {
            firstChild.parentNode = this;
            moCallback(firstChild, null);
            if (firstChild.nodeType === ELEMENT_NODE)
              connectedCallback(firstChild);
          } while (firstChild !== lastChild && (firstChild = nextSibling(firstChild)));
        }
        break;
      }
      case TEXT_NODE:
      case COMMENT_NODE:
      case CDATA_SECTION_NODE:
        node.remove();
      /* eslint no-fallthrough:0 */
      // this covers DOCUMENT_TYPE_NODE too
      default:
        node.parentNode = this;
        knownSiblings(next[PREV], node, next);
        moCallback(node, null);
        break;
    }
    return node;
  }
  normalize() {
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      const { [NEXT]: $next, [PREV]: $prev, nodeType } = next;
      if (nodeType === TEXT_NODE) {
        if (!next[VALUE])
          next.remove();
        else if ($prev && $prev.nodeType === TEXT_NODE) {
          $prev.textContent += next.textContent;
          next.remove();
        }
      }
      next = $next;
    }
  }
  removeChild(node) {
    if (node.parentNode !== this)
      throw new Error("node is not a child");
    node.remove();
    return node;
  }
  replaceChild(node, replaced) {
    const next = getEnd(replaced)[NEXT];
    replaced.remove();
    this.insertBefore(node, next);
    return replaced;
  }
};
var NonElementParentNode = class extends ParentNode {
  getElementById(id2) {
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === ELEMENT_NODE && next.id === id2)
        return next;
      next = next[NEXT];
    }
    return null;
  }
  cloneNode(deep) {
    const { ownerDocument, constructor } = this;
    const nonEPN = new constructor(ownerDocument);
    if (deep) {
      const { [END]: end } = nonEPN;
      for (const node of this.childNodes)
        nonEPN.insertBefore(node.cloneNode(deep), end);
    }
    return nonEPN;
  }
  toString() {
    const { childNodes, localName } = this;
    return `<${localName}>${childNodes.join("")}</${localName}>`;
  }
  toJSON() {
    const json2 = [];
    nonElementAsJSON(this, json2);
    return json2;
  }
};
var DocumentFragment$1 = class DocumentFragment extends NonElementParentNode {
  constructor(ownerDocument) {
    super(ownerDocument, "#document-fragment", DOCUMENT_FRAGMENT_NODE);
  }
};
var DocumentType$1 = class DocumentType extends Node$1 {
  constructor(ownerDocument, name, publicId = "", systemId = "") {
    super(ownerDocument, "#document-type", DOCUMENT_TYPE_NODE);
    this.name = name;
    this.publicId = publicId;
    this.systemId = systemId;
  }
  cloneNode() {
    const { ownerDocument, name, publicId, systemId } = this;
    return new DocumentType(ownerDocument, name, publicId, systemId);
  }
  toString() {
    const { name, publicId, systemId } = this;
    const hasPublic = 0 < publicId.length;
    const str = [name];
    if (hasPublic)
      str.push("PUBLIC", `"${publicId}"`);
    if (systemId.length) {
      if (!hasPublic)
        str.push("SYSTEM");
      str.push(`"${systemId}"`);
    }
    return `<!DOCTYPE ${str.join(" ")}>`;
  }
  toJSON() {
    const json2 = [];
    documentTypeAsJSON(this, json2);
    return json2;
  }
};
var getInnerHtml = (node) => node.childNodes.join("");
var setInnerHtml = (node, html) => {
  const { ownerDocument } = node;
  const { constructor } = ownerDocument;
  const document = new constructor();
  document[CUSTOM_ELEMENTS] = ownerDocument[CUSTOM_ELEMENTS];
  const { childNodes } = parseFromString(document, ignoreCase(node), html);
  node.replaceChildren(...childNodes.map(setOwnerDocument, ownerDocument));
};
function setOwnerDocument(node) {
  node.ownerDocument = this;
  switch (node.nodeType) {
    case ELEMENT_NODE:
    case DOCUMENT_FRAGMENT_NODE:
      node.childNodes.forEach(setOwnerDocument, this);
      break;
  }
  return node;
}
var uhyphen = (camel) => camel.replace(/(([A-Z0-9])([A-Z0-9][a-z]))|(([a-z0-9]+)([A-Z]))/g, "$2$5-$3$6").toLowerCase();
var refs$1 = /* @__PURE__ */ new WeakMap();
var key = (name) => `data-${uhyphen(name)}`;
var prop = (name) => name.slice(5).replace(/-([a-z])/g, (_, $1) => $1.toUpperCase());
var handler$2 = {
  get(dataset, name) {
    if (name in dataset)
      return refs$1.get(dataset).getAttribute(key(name));
  },
  set(dataset, name, value2) {
    dataset[name] = value2;
    refs$1.get(dataset).setAttribute(key(name), value2);
    return true;
  },
  deleteProperty(dataset, name) {
    if (name in dataset)
      refs$1.get(dataset).removeAttribute(key(name));
    return delete dataset[name];
  }
};
var DOMStringMap = class {
  /**
   * @param {Element} ref
   */
  constructor(ref) {
    for (const { name, value: value2 } of ref.attributes) {
      if (/^data-/.test(name))
        this[prop(name)] = value2;
    }
    refs$1.set(this, ref);
    return new Proxy(this, handler$2);
  }
};
setPrototypeOf(DOMStringMap.prototype, null);
var { add } = Set.prototype;
var addTokens = (self, tokens) => {
  for (const token of tokens) {
    if (token)
      add.call(self, token);
  }
};
var update = ({ [OWNER_ELEMENT]: ownerElement, value: value2 }) => {
  const attribute2 = ownerElement.getAttributeNode("class");
  if (attribute2)
    attribute2.value = value2;
  else
    setAttribute(
      ownerElement,
      new Attr$1(ownerElement.ownerDocument, "class", value2)
    );
};
var DOMTokenList = class extends Set {
  constructor(ownerElement) {
    super();
    this[OWNER_ELEMENT] = ownerElement;
    const attribute2 = ownerElement.getAttributeNode("class");
    if (attribute2)
      addTokens(this, attribute2.value.split(/\s+/));
  }
  get length() {
    return this.size;
  }
  get value() {
    return [...this].join(" ");
  }
  /**
   * @param  {...string} tokens
   */
  add(...tokens) {
    addTokens(this, tokens);
    update(this);
  }
  /**
   * @param {string} token
   */
  contains(token) {
    return this.has(token);
  }
  /**
   * @param  {...string} tokens
   */
  remove(...tokens) {
    for (const token of tokens)
      this.delete(token);
    update(this);
  }
  /**
   * @param {string} token
   * @param {boolean?} force
   */
  toggle(token, force) {
    if (this.has(token)) {
      if (force)
        return true;
      this.delete(token);
      update(this);
    } else if (force || arguments.length === 1) {
      super.add(token);
      update(this);
      return true;
    }
    return false;
  }
  /**
   * @param {string} token
   * @param {string} newToken
   */
  replace(token, newToken) {
    if (this.has(token)) {
      this.delete(token);
      super.add(newToken);
      update(this);
      return true;
    }
    return false;
  }
  /**
   * @param {string} token
   */
  supports() {
    return true;
  }
};
var refs = /* @__PURE__ */ new WeakMap();
var getKeys = (style) => [...style.keys()].filter((key2) => key2 !== PRIVATE);
var updateKeys = (style) => {
  const attr = refs.get(style).getAttributeNode("style");
  if (!attr || attr[CHANGED] || style.get(PRIVATE) !== attr) {
    style.clear();
    if (attr) {
      style.set(PRIVATE, attr);
      for (const rule of attr[VALUE].split(/\s*;\s*/)) {
        let [key2, ...rest] = rule.split(":");
        if (rest.length > 0) {
          key2 = key2.trim();
          const value2 = rest.join(":").trim();
          if (key2 && value2)
            style.set(key2, value2);
        }
      }
    }
  }
  return attr;
};
var handler$1 = {
  get(style, name) {
    if (name in prototype)
      return style[name];
    updateKeys(style);
    if (name === "length")
      return getKeys(style).length;
    if (/^\d+$/.test(name))
      return getKeys(style)[name];
    return style.get(uhyphen(name));
  },
  set(style, name, value2) {
    if (name === "cssText")
      style[name] = value2;
    else {
      let attr = updateKeys(style);
      if (value2 == null)
        style.delete(uhyphen(name));
      else
        style.set(uhyphen(name), value2);
      if (!attr) {
        const element = refs.get(style);
        attr = element.ownerDocument.createAttribute("style");
        element.setAttributeNode(attr);
        style.set(PRIVATE, attr);
      }
      attr[CHANGED] = false;
      attr[VALUE] = style.toString();
    }
    return true;
  }
};
var CSSStyleDeclaration$1 = class CSSStyleDeclaration extends Map {
  constructor(element) {
    super();
    refs.set(this, element);
    return new Proxy(this, handler$1);
  }
  get cssText() {
    return this.toString();
  }
  set cssText(value2) {
    refs.get(this).setAttribute("style", value2);
  }
  getPropertyValue(name) {
    const self = this[PRIVATE];
    return handler$1.get(self, name);
  }
  setProperty(name, value2) {
    const self = this[PRIVATE];
    handler$1.set(self, name, value2);
  }
  removeProperty(name) {
    const self = this[PRIVATE];
    handler$1.set(self, name, null);
  }
  [Symbol.iterator]() {
    const self = this[PRIVATE];
    updateKeys(self);
    const keys2 = getKeys(self);
    const { length } = keys2;
    let i = 0;
    return {
      next() {
        const done = i === length;
        return { done, value: done ? null : keys2[i++] };
      }
    };
  }
  get [PRIVATE]() {
    return this;
  }
  toString() {
    const self = this[PRIVATE];
    updateKeys(self);
    const cssText = [];
    self.forEach(push, cssText);
    return cssText.join(";");
  }
};
var { prototype } = CSSStyleDeclaration$1;
function push(value2, key2) {
  if (key2 !== PRIVATE)
    this.push(`${key2}:${value2}`);
}
var BUBBLING_PHASE = 3;
var AT_TARGET = 2;
var CAPTURING_PHASE = 1;
var NONE = 0;
function getCurrentTarget(ev) {
  return ev.currentTarget;
}
var GlobalEvent = class {
  static get BUBBLING_PHASE() {
    return BUBBLING_PHASE;
  }
  static get AT_TARGET() {
    return AT_TARGET;
  }
  static get CAPTURING_PHASE() {
    return CAPTURING_PHASE;
  }
  static get NONE() {
    return NONE;
  }
  constructor(type, eventInitDict = {}) {
    this.type = type;
    this.bubbles = !!eventInitDict.bubbles;
    this.cancelBubble = false;
    this._stopImmediatePropagationFlag = false;
    this.cancelable = !!eventInitDict.cancelable;
    this.eventPhase = this.NONE;
    this.timeStamp = Date.now();
    this.defaultPrevented = false;
    this.originalTarget = null;
    this.returnValue = null;
    this.srcElement = null;
    this.target = null;
    this._path = [];
  }
  get BUBBLING_PHASE() {
    return BUBBLING_PHASE;
  }
  get AT_TARGET() {
    return AT_TARGET;
  }
  get CAPTURING_PHASE() {
    return CAPTURING_PHASE;
  }
  get NONE() {
    return NONE;
  }
  preventDefault() {
    this.defaultPrevented = true;
  }
  // simplified implementation, should be https://dom.spec.whatwg.org/#dom-event-composedpath
  composedPath() {
    return this._path.map(getCurrentTarget);
  }
  stopPropagation() {
    this.cancelBubble = true;
  }
  stopImmediatePropagation() {
    this.stopPropagation();
    this._stopImmediatePropagationFlag = true;
  }
};
var NamedNodeMap = class extends Array {
  constructor(ownerElement) {
    super();
    this.ownerElement = ownerElement;
  }
  getNamedItem(name) {
    return this.ownerElement.getAttributeNode(name);
  }
  setNamedItem(attr) {
    this.ownerElement.setAttributeNode(attr);
    this.unshift(attr);
  }
  removeNamedItem(name) {
    const item = this.getNamedItem(name);
    this.ownerElement.removeAttribute(name);
    this.splice(this.indexOf(item), 1);
  }
  item(index2) {
    return index2 < this.length ? this[index2] : null;
  }
  /* c8 ignore start */
  getNamedItemNS(_, name) {
    return this.getNamedItem(name);
  }
  setNamedItemNS(_, attr) {
    return this.setNamedItem(attr);
  }
  removeNamedItemNS(_, name) {
    return this.removeNamedItem(name);
  }
  /* c8 ignore stop */
};
var ShadowRoot$1 = class ShadowRoot extends NonElementParentNode {
  constructor(host) {
    super(host.ownerDocument, "#shadow-root", DOCUMENT_FRAGMENT_NODE);
    this.host = host;
  }
  get innerHTML() {
    return getInnerHtml(this);
  }
  set innerHTML(html) {
    setInnerHtml(this, html);
  }
};
var attributesHandler = {
  get(target, key2) {
    return key2 in target ? target[key2] : target.find(({ name }) => name === key2);
  }
};
var create = (ownerDocument, element, localName) => {
  if ("ownerSVGElement" in element) {
    const svg = ownerDocument.createElementNS(SVG_NAMESPACE, localName);
    svg.ownerSVGElement = element.ownerSVGElement;
    return svg;
  }
  return ownerDocument.createElement(localName);
};
var isVoid = ({ localName, ownerDocument }) => {
  return ownerDocument[MIME].voidElements.test(localName);
};
var Element$1 = class Element2 extends ParentNode {
  constructor(ownerDocument, localName) {
    super(ownerDocument, localName, ELEMENT_NODE);
    this[CLASS_LIST] = null;
    this[DATASET] = null;
    this[STYLE] = null;
  }
  // <Mixins>
  get isConnected() {
    return isConnected(this);
  }
  get parentElement() {
    return parentElement(this);
  }
  get previousSibling() {
    return previousSibling(this);
  }
  get nextSibling() {
    return nextSibling(this);
  }
  get namespaceURI() {
    return "http://www.w3.org/1999/xhtml";
  }
  get previousElementSibling() {
    return previousElementSibling(this);
  }
  get nextElementSibling() {
    return nextElementSibling(this);
  }
  before(...nodes) {
    before(this, nodes);
  }
  after(...nodes) {
    after(this, nodes);
  }
  replaceWith(...nodes) {
    replaceWith(this, nodes);
  }
  remove() {
    remove(this[PREV], this, this[END][NEXT]);
  }
  // </Mixins>
  // <specialGetters>
  get id() {
    return stringAttribute.get(this, "id");
  }
  set id(value2) {
    stringAttribute.set(this, "id", value2);
  }
  get className() {
    return this.classList.value;
  }
  set className(value2) {
    const { classList } = this;
    classList.clear();
    classList.add(...$String(value2).split(/\s+/));
  }
  get nodeName() {
    return localCase(this);
  }
  get tagName() {
    return localCase(this);
  }
  get classList() {
    return this[CLASS_LIST] || (this[CLASS_LIST] = new DOMTokenList(this));
  }
  get dataset() {
    return this[DATASET] || (this[DATASET] = new DOMStringMap(this));
  }
  getBoundingClientRect() {
    return {
      x: 0,
      y: 0,
      bottom: 0,
      height: 0,
      left: 0,
      right: 0,
      top: 0,
      width: 0
    };
  }
  get nonce() {
    return stringAttribute.get(this, "nonce");
  }
  set nonce(value2) {
    stringAttribute.set(this, "nonce", value2);
  }
  get style() {
    return this[STYLE] || (this[STYLE] = new CSSStyleDeclaration$1(this));
  }
  get tabIndex() {
    return numericAttribute.get(this, "tabindex") || -1;
  }
  set tabIndex(value2) {
    numericAttribute.set(this, "tabindex", value2);
  }
  get slot() {
    return stringAttribute.get(this, "slot");
  }
  set slot(value2) {
    stringAttribute.set(this, "slot", value2);
  }
  // </specialGetters>
  // <contentRelated>
  get innerText() {
    const text = [];
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      if (next.nodeType === TEXT_NODE) {
        text.push(next.textContent.replace(/\s+/g, " "));
      } else if (text.length && next[NEXT] != end && BLOCK_ELEMENTS.has(next.tagName)) {
        text.push("\n");
      }
      next = next[NEXT];
    }
    return text.join("");
  }
  /**
   * @returns {String}
   */
  get textContent() {
    const text = [];
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      const nodeType = next.nodeType;
      if (nodeType === TEXT_NODE || nodeType === CDATA_SECTION_NODE)
        text.push(next.textContent);
      next = next[NEXT];
    }
    return text.join("");
  }
  set textContent(text) {
    this.replaceChildren();
    if (text != null && text !== "")
      this.appendChild(new Text$1(this.ownerDocument, text));
  }
  get innerHTML() {
    return getInnerHtml(this);
  }
  set innerHTML(html) {
    setInnerHtml(this, html);
  }
  get outerHTML() {
    return this.toString();
  }
  set outerHTML(html) {
    const template = this.ownerDocument.createElement("");
    template.innerHTML = html;
    this.replaceWith(...template.childNodes);
  }
  // </contentRelated>
  // <attributes>
  get attributes() {
    const attributes2 = new NamedNodeMap(this);
    let next = this[NEXT];
    while (next.nodeType === ATTRIBUTE_NODE) {
      attributes2.push(next);
      next = next[NEXT];
    }
    return new Proxy(attributes2, attributesHandler);
  }
  focus() {
    this.dispatchEvent(new GlobalEvent("focus"));
  }
  getAttribute(name) {
    if (name === "class")
      return this.className;
    const attribute2 = this.getAttributeNode(name);
    return attribute2 && (ignoreCase(this) ? attribute2.value : escape(attribute2.value));
  }
  getAttributeNode(name) {
    let next = this[NEXT];
    while (next.nodeType === ATTRIBUTE_NODE) {
      if (next.name === name)
        return next;
      next = next[NEXT];
    }
    return null;
  }
  getAttributeNames() {
    const attributes2 = new NodeList();
    let next = this[NEXT];
    while (next.nodeType === ATTRIBUTE_NODE) {
      attributes2.push(next.name);
      next = next[NEXT];
    }
    return attributes2;
  }
  hasAttribute(name) {
    return !!this.getAttributeNode(name);
  }
  hasAttributes() {
    return this[NEXT].nodeType === ATTRIBUTE_NODE;
  }
  removeAttribute(name) {
    if (name === "class" && this[CLASS_LIST])
      this[CLASS_LIST].clear();
    let next = this[NEXT];
    while (next.nodeType === ATTRIBUTE_NODE) {
      if (next.name === name) {
        removeAttribute(this, next);
        return;
      }
      next = next[NEXT];
    }
  }
  removeAttributeNode(attribute2) {
    let next = this[NEXT];
    while (next.nodeType === ATTRIBUTE_NODE) {
      if (next === attribute2) {
        removeAttribute(this, next);
        return;
      }
      next = next[NEXT];
    }
  }
  setAttribute(name, value2) {
    if (name === "class")
      this.className = value2;
    else {
      const attribute2 = this.getAttributeNode(name);
      if (attribute2)
        attribute2.value = value2;
      else
        setAttribute(this, new Attr$1(this.ownerDocument, name, value2));
    }
  }
  setAttributeNode(attribute2) {
    const { name } = attribute2;
    const previously = this.getAttributeNode(name);
    if (previously !== attribute2) {
      if (previously)
        this.removeAttributeNode(previously);
      const { ownerElement } = attribute2;
      if (ownerElement)
        ownerElement.removeAttributeNode(attribute2);
      setAttribute(this, attribute2);
    }
    return previously;
  }
  toggleAttribute(name, force) {
    if (this.hasAttribute(name)) {
      if (!force) {
        this.removeAttribute(name);
        return false;
      }
      return true;
    } else if (force || arguments.length === 1) {
      this.setAttribute(name, "");
      return true;
    }
    return false;
  }
  // </attributes>
  // <ShadowDOM>
  get shadowRoot() {
    if (shadowRoots.has(this)) {
      const { mode, shadowRoot } = shadowRoots.get(this);
      if (mode === "open")
        return shadowRoot;
    }
    return null;
  }
  attachShadow(init) {
    if (shadowRoots.has(this))
      throw new Error("operation not supported");
    const shadowRoot = new ShadowRoot$1(this);
    shadowRoots.set(this, {
      mode: init.mode,
      shadowRoot
    });
    return shadowRoot;
  }
  // </ShadowDOM>
  // <selectors>
  matches(selectors) {
    return matches(this, selectors);
  }
  closest(selectors) {
    let parentElement2 = this;
    const matches2 = prepareMatch(parentElement2, selectors);
    while (parentElement2 && !matches2(parentElement2))
      parentElement2 = parentElement2.parentElement;
    return parentElement2;
  }
  // </selectors>
  // <insertAdjacent>
  insertAdjacentElement(position, element) {
    const { parentElement: parentElement2 } = this;
    switch (position) {
      case "beforebegin":
        if (parentElement2) {
          parentElement2.insertBefore(element, this);
          break;
        }
        return null;
      case "afterbegin":
        this.insertBefore(element, this.firstChild);
        break;
      case "beforeend":
        this.insertBefore(element, null);
        break;
      case "afterend":
        if (parentElement2) {
          parentElement2.insertBefore(element, this.nextSibling);
          break;
        }
        return null;
    }
    return element;
  }
  insertAdjacentHTML(position, html) {
    this.insertAdjacentElement(position, htmlToFragment(this.ownerDocument, html));
  }
  insertAdjacentText(position, text) {
    const node = this.ownerDocument.createTextNode(text);
    this.insertAdjacentElement(position, node);
  }
  // </insertAdjacent>
  cloneNode(deep = false) {
    const { ownerDocument, localName } = this;
    const addNext = (next2) => {
      next2.parentNode = parentNode;
      knownAdjacent($next, next2);
      $next = next2;
    };
    const clone2 = create(ownerDocument, this, localName);
    let parentNode = clone2, $next = clone2;
    let { [NEXT]: next, [END]: prev } = this;
    while (next !== prev && (deep || next.nodeType === ATTRIBUTE_NODE)) {
      switch (next.nodeType) {
        case NODE_END:
          knownAdjacent($next, parentNode[END]);
          $next = parentNode[END];
          parentNode = parentNode.parentNode;
          break;
        case ELEMENT_NODE: {
          const node = create(ownerDocument, next, next.localName);
          addNext(node);
          parentNode = node;
          break;
        }
        case ATTRIBUTE_NODE: {
          const attr = next.cloneNode(deep);
          attr.ownerElement = parentNode;
          addNext(attr);
          break;
        }
        case TEXT_NODE:
        case COMMENT_NODE:
        case CDATA_SECTION_NODE:
          addNext(next.cloneNode(deep));
          break;
      }
      next = next[NEXT];
    }
    knownAdjacent($next, clone2[END]);
    return clone2;
  }
  // <custom>
  toString() {
    const out = [];
    const { [END]: end } = this;
    let next = { [NEXT]: this };
    let isOpened = false;
    do {
      next = next[NEXT];
      switch (next.nodeType) {
        case ATTRIBUTE_NODE: {
          const attr = " " + next;
          switch (attr) {
            case " id":
            case " class":
            case " style":
              break;
            default:
              out.push(attr);
          }
          break;
        }
        case NODE_END: {
          const start = next[START];
          if (isOpened) {
            if ("ownerSVGElement" in start)
              out.push(" />");
            else if (isVoid(start))
              out.push(ignoreCase(start) ? ">" : " />");
            else
              out.push(`></${start.localName}>`);
            isOpened = false;
          } else
            out.push(`</${start.localName}>`);
          break;
        }
        case ELEMENT_NODE:
          if (isOpened)
            out.push(">");
          if (next.toString !== this.toString) {
            out.push(next.toString());
            next = next[END];
            isOpened = false;
          } else {
            out.push(`<${next.localName}`);
            isOpened = true;
          }
          break;
        case TEXT_NODE:
        case COMMENT_NODE:
        case CDATA_SECTION_NODE:
          out.push((isOpened ? ">" : "") + next);
          isOpened = false;
          break;
      }
    } while (next !== end);
    return out.join("");
  }
  toJSON() {
    const json2 = [];
    elementAsJSON(this, json2);
    return json2;
  }
  // </custom>
  /* c8 ignore start */
  getAttributeNS(_, name) {
    return this.getAttribute(name);
  }
  getElementsByTagNameNS(_, name) {
    return this.getElementsByTagName(name);
  }
  hasAttributeNS(_, name) {
    return this.hasAttribute(name);
  }
  removeAttributeNS(_, name) {
    this.removeAttribute(name);
  }
  setAttributeNS(_, name, value2) {
    this.setAttribute(name, value2);
  }
  setAttributeNodeNS(attr) {
    return this.setAttributeNode(attr);
  }
  /* c8 ignore stop */
};
var classNames = /* @__PURE__ */ new WeakMap();
var handler = {
  get(target, name) {
    return target[name];
  },
  set(target, name, value2) {
    target[name] = value2;
    return true;
  }
};
var SVGElement$1 = class SVGElement extends Element$1 {
  constructor(ownerDocument, localName, ownerSVGElement = null) {
    super(ownerDocument, localName);
    this.ownerSVGElement = ownerSVGElement;
  }
  get className() {
    if (!classNames.has(this))
      classNames.set(this, new Proxy({ baseVal: "", animVal: "" }, handler));
    return classNames.get(this);
  }
  /* c8 ignore start */
  set className(value2) {
    const { classList } = this;
    classList.clear();
    classList.add(...$String(value2).split(/\s+/));
  }
  /* c8 ignore stop */
  get namespaceURI() {
    return "http://www.w3.org/2000/svg";
  }
  getAttribute(name) {
    return name === "class" ? [...this.classList].join(" ") : super.getAttribute(name);
  }
  setAttribute(name, value2) {
    if (name === "class")
      this.className = value2;
    else if (name === "style") {
      const { className } = this;
      className.baseVal = className.animVal = value2;
    }
    super.setAttribute(name, value2);
  }
};
var illegalConstructor = () => {
  throw new TypeError("Illegal constructor");
};
function Attr2() {
  illegalConstructor();
}
setPrototypeOf(Attr2, Attr$1);
Attr2.prototype = Attr$1.prototype;
function CDATASection2() {
  illegalConstructor();
}
setPrototypeOf(CDATASection2, CDATASection$1);
CDATASection2.prototype = CDATASection$1.prototype;
function CharacterData2() {
  illegalConstructor();
}
setPrototypeOf(CharacterData2, CharacterData$1);
CharacterData2.prototype = CharacterData$1.prototype;
function Comment3() {
  illegalConstructor();
}
setPrototypeOf(Comment3, Comment$1);
Comment3.prototype = Comment$1.prototype;
function DocumentFragment2() {
  illegalConstructor();
}
setPrototypeOf(DocumentFragment2, DocumentFragment$1);
DocumentFragment2.prototype = DocumentFragment$1.prototype;
function DocumentType2() {
  illegalConstructor();
}
setPrototypeOf(DocumentType2, DocumentType$1);
DocumentType2.prototype = DocumentType$1.prototype;
function Element3() {
  illegalConstructor();
}
setPrototypeOf(Element3, Element$1);
Element3.prototype = Element$1.prototype;
function Node3() {
  illegalConstructor();
}
setPrototypeOf(Node3, Node$1);
Node3.prototype = Node$1.prototype;
function ShadowRoot2() {
  illegalConstructor();
}
setPrototypeOf(ShadowRoot2, ShadowRoot$1);
ShadowRoot2.prototype = ShadowRoot$1.prototype;
function Text3() {
  illegalConstructor();
}
setPrototypeOf(Text3, Text$1);
Text3.prototype = Text$1.prototype;
function SVGElement2() {
  illegalConstructor();
}
setPrototypeOf(SVGElement2, SVGElement$1);
SVGElement2.prototype = SVGElement$1.prototype;
var Facades = {
  Attr: Attr2,
  CDATASection: CDATASection2,
  CharacterData: CharacterData2,
  Comment: Comment3,
  DocumentFragment: DocumentFragment2,
  DocumentType: DocumentType2,
  Element: Element3,
  Node: Node3,
  ShadowRoot: ShadowRoot2,
  Text: Text3,
  SVGElement: SVGElement2
};
var Level0 = /* @__PURE__ */ new WeakMap();
var level0 = {
  get(element, name) {
    return Level0.has(element) && Level0.get(element)[name] || null;
  },
  set(element, name, value2) {
    if (!Level0.has(element))
      Level0.set(element, {});
    const handlers = Level0.get(element);
    const type = name.slice(2);
    if (handlers[name])
      element.removeEventListener(type, handlers[name], false);
    if (handlers[name] = value2)
      element.addEventListener(type, value2, false);
  }
};
var HTMLElement = class extends Element$1 {
  static get observedAttributes() {
    return [];
  }
  constructor(ownerDocument = null, localName = "") {
    super(ownerDocument, localName);
    const ownerLess = !ownerDocument;
    let options;
    if (ownerLess) {
      const { constructor: Class } = this;
      if (!Classes.has(Class))
        throw new Error("unable to initialize this Custom Element");
      ({ ownerDocument, localName, options } = Classes.get(Class));
    }
    if (ownerDocument[UPGRADE]) {
      const { element, values } = ownerDocument[UPGRADE];
      ownerDocument[UPGRADE] = null;
      for (const [key2, value2] of values)
        element[key2] = value2;
      return element;
    }
    if (ownerLess) {
      this.ownerDocument = this[END].ownerDocument = ownerDocument;
      this.localName = localName;
      customElements.set(this, { connected: false });
      if (options.is)
        this.setAttribute("is", options.is);
    }
  }
  /* c8 ignore start */
  /* TODO: what about these?
  offsetHeight
  offsetLeft
  offsetParent
  offsetTop
  offsetWidth
  */
  blur() {
    this.dispatchEvent(new GlobalEvent("blur"));
  }
  click() {
    const clickEvent = new GlobalEvent("click", { bubbles: true, cancelable: true });
    clickEvent.button = 0;
    this.dispatchEvent(clickEvent);
  }
  // Boolean getters
  get accessKeyLabel() {
    const { accessKey } = this;
    return accessKey && `Alt+Shift+${accessKey}`;
  }
  get isContentEditable() {
    return this.hasAttribute("contenteditable");
  }
  // Boolean Accessors
  get contentEditable() {
    return booleanAttribute.get(this, "contenteditable");
  }
  set contentEditable(value2) {
    booleanAttribute.set(this, "contenteditable", value2);
  }
  get draggable() {
    return booleanAttribute.get(this, "draggable");
  }
  set draggable(value2) {
    booleanAttribute.set(this, "draggable", value2);
  }
  get hidden() {
    return booleanAttribute.get(this, "hidden");
  }
  set hidden(value2) {
    booleanAttribute.set(this, "hidden", value2);
  }
  get spellcheck() {
    return booleanAttribute.get(this, "spellcheck");
  }
  set spellcheck(value2) {
    booleanAttribute.set(this, "spellcheck", value2);
  }
  // String Accessors
  get accessKey() {
    return stringAttribute.get(this, "accesskey");
  }
  set accessKey(value2) {
    stringAttribute.set(this, "accesskey", value2);
  }
  get dir() {
    return stringAttribute.get(this, "dir");
  }
  set dir(value2) {
    stringAttribute.set(this, "dir", value2);
  }
  get lang() {
    return stringAttribute.get(this, "lang");
  }
  set lang(value2) {
    stringAttribute.set(this, "lang", value2);
  }
  get title() {
    return stringAttribute.get(this, "title");
  }
  set title(value2) {
    stringAttribute.set(this, "title", value2);
  }
  // DOM Level 0
  get onabort() {
    return level0.get(this, "onabort");
  }
  set onabort(value2) {
    level0.set(this, "onabort", value2);
  }
  get onblur() {
    return level0.get(this, "onblur");
  }
  set onblur(value2) {
    level0.set(this, "onblur", value2);
  }
  get oncancel() {
    return level0.get(this, "oncancel");
  }
  set oncancel(value2) {
    level0.set(this, "oncancel", value2);
  }
  get oncanplay() {
    return level0.get(this, "oncanplay");
  }
  set oncanplay(value2) {
    level0.set(this, "oncanplay", value2);
  }
  get oncanplaythrough() {
    return level0.get(this, "oncanplaythrough");
  }
  set oncanplaythrough(value2) {
    level0.set(this, "oncanplaythrough", value2);
  }
  get onchange() {
    return level0.get(this, "onchange");
  }
  set onchange(value2) {
    level0.set(this, "onchange", value2);
  }
  get onclick() {
    return level0.get(this, "onclick");
  }
  set onclick(value2) {
    level0.set(this, "onclick", value2);
  }
  get onclose() {
    return level0.get(this, "onclose");
  }
  set onclose(value2) {
    level0.set(this, "onclose", value2);
  }
  get oncontextmenu() {
    return level0.get(this, "oncontextmenu");
  }
  set oncontextmenu(value2) {
    level0.set(this, "oncontextmenu", value2);
  }
  get oncuechange() {
    return level0.get(this, "oncuechange");
  }
  set oncuechange(value2) {
    level0.set(this, "oncuechange", value2);
  }
  get ondblclick() {
    return level0.get(this, "ondblclick");
  }
  set ondblclick(value2) {
    level0.set(this, "ondblclick", value2);
  }
  get ondrag() {
    return level0.get(this, "ondrag");
  }
  set ondrag(value2) {
    level0.set(this, "ondrag", value2);
  }
  get ondragend() {
    return level0.get(this, "ondragend");
  }
  set ondragend(value2) {
    level0.set(this, "ondragend", value2);
  }
  get ondragenter() {
    return level0.get(this, "ondragenter");
  }
  set ondragenter(value2) {
    level0.set(this, "ondragenter", value2);
  }
  get ondragleave() {
    return level0.get(this, "ondragleave");
  }
  set ondragleave(value2) {
    level0.set(this, "ondragleave", value2);
  }
  get ondragover() {
    return level0.get(this, "ondragover");
  }
  set ondragover(value2) {
    level0.set(this, "ondragover", value2);
  }
  get ondragstart() {
    return level0.get(this, "ondragstart");
  }
  set ondragstart(value2) {
    level0.set(this, "ondragstart", value2);
  }
  get ondrop() {
    return level0.get(this, "ondrop");
  }
  set ondrop(value2) {
    level0.set(this, "ondrop", value2);
  }
  get ondurationchange() {
    return level0.get(this, "ondurationchange");
  }
  set ondurationchange(value2) {
    level0.set(this, "ondurationchange", value2);
  }
  get onemptied() {
    return level0.get(this, "onemptied");
  }
  set onemptied(value2) {
    level0.set(this, "onemptied", value2);
  }
  get onended() {
    return level0.get(this, "onended");
  }
  set onended(value2) {
    level0.set(this, "onended", value2);
  }
  get onerror() {
    return level0.get(this, "onerror");
  }
  set onerror(value2) {
    level0.set(this, "onerror", value2);
  }
  get onfocus() {
    return level0.get(this, "onfocus");
  }
  set onfocus(value2) {
    level0.set(this, "onfocus", value2);
  }
  get oninput() {
    return level0.get(this, "oninput");
  }
  set oninput(value2) {
    level0.set(this, "oninput", value2);
  }
  get oninvalid() {
    return level0.get(this, "oninvalid");
  }
  set oninvalid(value2) {
    level0.set(this, "oninvalid", value2);
  }
  get onkeydown() {
    return level0.get(this, "onkeydown");
  }
  set onkeydown(value2) {
    level0.set(this, "onkeydown", value2);
  }
  get onkeypress() {
    return level0.get(this, "onkeypress");
  }
  set onkeypress(value2) {
    level0.set(this, "onkeypress", value2);
  }
  get onkeyup() {
    return level0.get(this, "onkeyup");
  }
  set onkeyup(value2) {
    level0.set(this, "onkeyup", value2);
  }
  get onload() {
    return level0.get(this, "onload");
  }
  set onload(value2) {
    level0.set(this, "onload", value2);
  }
  get onloadeddata() {
    return level0.get(this, "onloadeddata");
  }
  set onloadeddata(value2) {
    level0.set(this, "onloadeddata", value2);
  }
  get onloadedmetadata() {
    return level0.get(this, "onloadedmetadata");
  }
  set onloadedmetadata(value2) {
    level0.set(this, "onloadedmetadata", value2);
  }
  get onloadstart() {
    return level0.get(this, "onloadstart");
  }
  set onloadstart(value2) {
    level0.set(this, "onloadstart", value2);
  }
  get onmousedown() {
    return level0.get(this, "onmousedown");
  }
  set onmousedown(value2) {
    level0.set(this, "onmousedown", value2);
  }
  get onmouseenter() {
    return level0.get(this, "onmouseenter");
  }
  set onmouseenter(value2) {
    level0.set(this, "onmouseenter", value2);
  }
  get onmouseleave() {
    return level0.get(this, "onmouseleave");
  }
  set onmouseleave(value2) {
    level0.set(this, "onmouseleave", value2);
  }
  get onmousemove() {
    return level0.get(this, "onmousemove");
  }
  set onmousemove(value2) {
    level0.set(this, "onmousemove", value2);
  }
  get onmouseout() {
    return level0.get(this, "onmouseout");
  }
  set onmouseout(value2) {
    level0.set(this, "onmouseout", value2);
  }
  get onmouseover() {
    return level0.get(this, "onmouseover");
  }
  set onmouseover(value2) {
    level0.set(this, "onmouseover", value2);
  }
  get onmouseup() {
    return level0.get(this, "onmouseup");
  }
  set onmouseup(value2) {
    level0.set(this, "onmouseup", value2);
  }
  get onmousewheel() {
    return level0.get(this, "onmousewheel");
  }
  set onmousewheel(value2) {
    level0.set(this, "onmousewheel", value2);
  }
  get onpause() {
    return level0.get(this, "onpause");
  }
  set onpause(value2) {
    level0.set(this, "onpause", value2);
  }
  get onplay() {
    return level0.get(this, "onplay");
  }
  set onplay(value2) {
    level0.set(this, "onplay", value2);
  }
  get onplaying() {
    return level0.get(this, "onplaying");
  }
  set onplaying(value2) {
    level0.set(this, "onplaying", value2);
  }
  get onprogress() {
    return level0.get(this, "onprogress");
  }
  set onprogress(value2) {
    level0.set(this, "onprogress", value2);
  }
  get onratechange() {
    return level0.get(this, "onratechange");
  }
  set onratechange(value2) {
    level0.set(this, "onratechange", value2);
  }
  get onreset() {
    return level0.get(this, "onreset");
  }
  set onreset(value2) {
    level0.set(this, "onreset", value2);
  }
  get onresize() {
    return level0.get(this, "onresize");
  }
  set onresize(value2) {
    level0.set(this, "onresize", value2);
  }
  get onscroll() {
    return level0.get(this, "onscroll");
  }
  set onscroll(value2) {
    level0.set(this, "onscroll", value2);
  }
  get onseeked() {
    return level0.get(this, "onseeked");
  }
  set onseeked(value2) {
    level0.set(this, "onseeked", value2);
  }
  get onseeking() {
    return level0.get(this, "onseeking");
  }
  set onseeking(value2) {
    level0.set(this, "onseeking", value2);
  }
  get onselect() {
    return level0.get(this, "onselect");
  }
  set onselect(value2) {
    level0.set(this, "onselect", value2);
  }
  get onshow() {
    return level0.get(this, "onshow");
  }
  set onshow(value2) {
    level0.set(this, "onshow", value2);
  }
  get onstalled() {
    return level0.get(this, "onstalled");
  }
  set onstalled(value2) {
    level0.set(this, "onstalled", value2);
  }
  get onsubmit() {
    return level0.get(this, "onsubmit");
  }
  set onsubmit(value2) {
    level0.set(this, "onsubmit", value2);
  }
  get onsuspend() {
    return level0.get(this, "onsuspend");
  }
  set onsuspend(value2) {
    level0.set(this, "onsuspend", value2);
  }
  get ontimeupdate() {
    return level0.get(this, "ontimeupdate");
  }
  set ontimeupdate(value2) {
    level0.set(this, "ontimeupdate", value2);
  }
  get ontoggle() {
    return level0.get(this, "ontoggle");
  }
  set ontoggle(value2) {
    level0.set(this, "ontoggle", value2);
  }
  get onvolumechange() {
    return level0.get(this, "onvolumechange");
  }
  set onvolumechange(value2) {
    level0.set(this, "onvolumechange", value2);
  }
  get onwaiting() {
    return level0.get(this, "onwaiting");
  }
  set onwaiting(value2) {
    level0.set(this, "onwaiting", value2);
  }
  get onauxclick() {
    return level0.get(this, "onauxclick");
  }
  set onauxclick(value2) {
    level0.set(this, "onauxclick", value2);
  }
  get ongotpointercapture() {
    return level0.get(this, "ongotpointercapture");
  }
  set ongotpointercapture(value2) {
    level0.set(this, "ongotpointercapture", value2);
  }
  get onlostpointercapture() {
    return level0.get(this, "onlostpointercapture");
  }
  set onlostpointercapture(value2) {
    level0.set(this, "onlostpointercapture", value2);
  }
  get onpointercancel() {
    return level0.get(this, "onpointercancel");
  }
  set onpointercancel(value2) {
    level0.set(this, "onpointercancel", value2);
  }
  get onpointerdown() {
    return level0.get(this, "onpointerdown");
  }
  set onpointerdown(value2) {
    level0.set(this, "onpointerdown", value2);
  }
  get onpointerenter() {
    return level0.get(this, "onpointerenter");
  }
  set onpointerenter(value2) {
    level0.set(this, "onpointerenter", value2);
  }
  get onpointerleave() {
    return level0.get(this, "onpointerleave");
  }
  set onpointerleave(value2) {
    level0.set(this, "onpointerleave", value2);
  }
  get onpointermove() {
    return level0.get(this, "onpointermove");
  }
  set onpointermove(value2) {
    level0.set(this, "onpointermove", value2);
  }
  get onpointerout() {
    return level0.get(this, "onpointerout");
  }
  set onpointerout(value2) {
    level0.set(this, "onpointerout", value2);
  }
  get onpointerover() {
    return level0.get(this, "onpointerover");
  }
  set onpointerover(value2) {
    level0.set(this, "onpointerover", value2);
  }
  get onpointerup() {
    return level0.get(this, "onpointerup");
  }
  set onpointerup(value2) {
    level0.set(this, "onpointerup", value2);
  }
  /* c8 ignore stop */
};
var tagName$h = "template";
var HTMLTemplateElement = class extends HTMLElement {
  constructor(ownerDocument) {
    super(ownerDocument, tagName$h);
    const content = this.ownerDocument.createDocumentFragment();
    (this[CONTENT] = content)[PRIVATE] = this;
  }
  get content() {
    if (this.hasChildNodes() && !this[CONTENT].hasChildNodes()) {
      for (const node of this.childNodes)
        this[CONTENT].appendChild(node.cloneNode(true));
    }
    return this[CONTENT];
  }
};
registerHTMLClass(tagName$h, HTMLTemplateElement);
var HTMLHtmlElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "html") {
    super(ownerDocument, localName);
  }
};
var { toString } = HTMLElement.prototype;
var TextElement = class extends HTMLElement {
  get innerHTML() {
    return this.textContent;
  }
  set innerHTML(html) {
    this.textContent = html;
  }
  toString() {
    const outerHTML = toString.call(this.cloneNode());
    return outerHTML.replace("><", () => `>${this.textContent}<`);
  }
};
var tagName$g = "script";
var HTMLScriptElement = class extends TextElement {
  constructor(ownerDocument, localName = tagName$g) {
    super(ownerDocument, localName);
  }
  get type() {
    return stringAttribute.get(this, "type");
  }
  set type(value2) {
    stringAttribute.set(this, "type", value2);
  }
  get src() {
    return stringAttribute.get(this, "src");
  }
  set src(value2) {
    stringAttribute.set(this, "src", value2);
  }
  get defer() {
    return booleanAttribute.get(this, "defer");
  }
  set defer(value2) {
    booleanAttribute.set(this, "defer", value2);
  }
  get crossOrigin() {
    return stringAttribute.get(this, "crossorigin");
  }
  set crossOrigin(value2) {
    stringAttribute.set(this, "crossorigin", value2);
  }
  get nomodule() {
    return booleanAttribute.get(this, "nomodule");
  }
  set nomodule(value2) {
    booleanAttribute.set(this, "nomodule", value2);
  }
  get referrerPolicy() {
    return stringAttribute.get(this, "referrerpolicy");
  }
  set referrerPolicy(value2) {
    stringAttribute.set(this, "referrerpolicy", value2);
  }
  get nonce() {
    return stringAttribute.get(this, "nonce");
  }
  set nonce(value2) {
    stringAttribute.set(this, "nonce", value2);
  }
  get async() {
    return booleanAttribute.get(this, "async");
  }
  set async(value2) {
    booleanAttribute.set(this, "async", value2);
  }
  get text() {
    return this.textContent;
  }
  set text(content) {
    this.textContent = content;
  }
};
registerHTMLClass(tagName$g, HTMLScriptElement);
var HTMLFrameElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "frame") {
    super(ownerDocument, localName);
  }
};
var tagName$f = "iframe";
var HTMLIFrameElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$f) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get src() {
    return stringAttribute.get(this, "src");
  }
  set src(value2) {
    stringAttribute.set(this, "src", value2);
  }
  get srcdoc() {
    return stringAttribute.get(this, "srcdoc");
  }
  set srcdoc(value2) {
    stringAttribute.set(this, "srcdoc", value2);
  }
  get name() {
    return stringAttribute.get(this, "name");
  }
  set name(value2) {
    stringAttribute.set(this, "name", value2);
  }
  get allow() {
    return stringAttribute.get(this, "allow");
  }
  set allow(value2) {
    stringAttribute.set(this, "allow", value2);
  }
  get allowFullscreen() {
    return booleanAttribute.get(this, "allowfullscreen");
  }
  set allowFullscreen(value2) {
    booleanAttribute.set(this, "allowfullscreen", value2);
  }
  get referrerPolicy() {
    return stringAttribute.get(this, "referrerpolicy");
  }
  set referrerPolicy(value2) {
    stringAttribute.set(this, "referrerpolicy", value2);
  }
  get loading() {
    return stringAttribute.get(this, "loading");
  }
  set loading(value2) {
    stringAttribute.set(this, "loading", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$f, HTMLIFrameElement);
var HTMLObjectElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "object") {
    super(ownerDocument, localName);
  }
};
var HTMLHeadElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "head") {
    super(ownerDocument, localName);
  }
};
var HTMLBodyElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "body") {
    super(ownerDocument, localName);
  }
};
var lib = {};
var CSSStyleDeclaration2 = {};
var parse$1 = {};
var CSSStyleSheet = {};
var StyleSheet = {};
var hasRequiredStyleSheet;
function requireStyleSheet() {
  if (hasRequiredStyleSheet) return StyleSheet;
  hasRequiredStyleSheet = 1;
  var CSSOM = {};
  CSSOM.StyleSheet = function StyleSheet2() {
    this.parentStyleSheet = null;
  };
  StyleSheet.StyleSheet = CSSOM.StyleSheet;
  return StyleSheet;
}
var CSSStyleRule = {};
var CSSRule = {};
var hasRequiredCSSRule;
function requireCSSRule() {
  if (hasRequiredCSSRule) return CSSRule;
  hasRequiredCSSRule = 1;
  var CSSOM = {};
  CSSOM.CSSRule = function CSSRule2() {
    this.parentRule = null;
    this.parentStyleSheet = null;
  };
  CSSOM.CSSRule.UNKNOWN_RULE = 0;
  CSSOM.CSSRule.STYLE_RULE = 1;
  CSSOM.CSSRule.CHARSET_RULE = 2;
  CSSOM.CSSRule.IMPORT_RULE = 3;
  CSSOM.CSSRule.MEDIA_RULE = 4;
  CSSOM.CSSRule.FONT_FACE_RULE = 5;
  CSSOM.CSSRule.PAGE_RULE = 6;
  CSSOM.CSSRule.KEYFRAMES_RULE = 7;
  CSSOM.CSSRule.KEYFRAME_RULE = 8;
  CSSOM.CSSRule.MARGIN_RULE = 9;
  CSSOM.CSSRule.NAMESPACE_RULE = 10;
  CSSOM.CSSRule.COUNTER_STYLE_RULE = 11;
  CSSOM.CSSRule.SUPPORTS_RULE = 12;
  CSSOM.CSSRule.DOCUMENT_RULE = 13;
  CSSOM.CSSRule.FONT_FEATURE_VALUES_RULE = 14;
  CSSOM.CSSRule.VIEWPORT_RULE = 15;
  CSSOM.CSSRule.REGION_STYLE_RULE = 16;
  CSSOM.CSSRule.prototype = {
    constructor: CSSOM.CSSRule
    //FIXME
  };
  CSSRule.CSSRule = CSSOM.CSSRule;
  return CSSRule;
}
var hasRequiredCSSStyleRule;
function requireCSSStyleRule() {
  if (hasRequiredCSSStyleRule) return CSSStyleRule;
  hasRequiredCSSStyleRule = 1;
  var CSSOM = {
    CSSStyleDeclaration: requireCSSStyleDeclaration().CSSStyleDeclaration,
    CSSRule: requireCSSRule().CSSRule
  };
  CSSOM.CSSStyleRule = function CSSStyleRule2() {
    CSSOM.CSSRule.call(this);
    this.selectorText = "";
    this.style = new CSSOM.CSSStyleDeclaration();
    this.style.parentRule = this;
  };
  CSSOM.CSSStyleRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSStyleRule.prototype.constructor = CSSOM.CSSStyleRule;
  CSSOM.CSSStyleRule.prototype.type = 1;
  Object.defineProperty(CSSOM.CSSStyleRule.prototype, "cssText", {
    get: function() {
      var text;
      if (this.selectorText) {
        text = this.selectorText + " {" + this.style.cssText + "}";
      } else {
        text = "";
      }
      return text;
    },
    set: function(cssText) {
      var rule = CSSOM.CSSStyleRule.parse(cssText);
      this.style = rule.style;
      this.selectorText = rule.selectorText;
    }
  });
  CSSOM.CSSStyleRule.parse = function(ruleText) {
    var i = 0;
    var state = "selector";
    var index2;
    var j = i;
    var buffer = "";
    var SIGNIFICANT_WHITESPACE = {
      "selector": true,
      "value": true
    };
    var styleRule = new CSSOM.CSSStyleRule();
    var name, priority = "";
    for (var character; character = ruleText.charAt(i); i++) {
      switch (character) {
        case " ":
        case "	":
        case "\r":
        case "\n":
        case "\f":
          if (SIGNIFICANT_WHITESPACE[state]) {
            switch (ruleText.charAt(i - 1)) {
              case " ":
              case "	":
              case "\r":
              case "\n":
              case "\f":
                break;
              default:
                buffer += " ";
                break;
            }
          }
          break;
        // String
        case '"':
          j = i + 1;
          index2 = ruleText.indexOf('"', j) + 1;
          if (!index2) {
            throw '" is missing';
          }
          buffer += ruleText.slice(i, index2);
          i = index2 - 1;
          break;
        case "'":
          j = i + 1;
          index2 = ruleText.indexOf("'", j) + 1;
          if (!index2) {
            throw "' is missing";
          }
          buffer += ruleText.slice(i, index2);
          i = index2 - 1;
          break;
        // Comment
        case "/":
          if (ruleText.charAt(i + 1) === "*") {
            i += 2;
            index2 = ruleText.indexOf("*/", i);
            if (index2 === -1) {
              throw new SyntaxError("Missing */");
            } else {
              i = index2 + 1;
            }
          } else {
            buffer += character;
          }
          break;
        case "{":
          if (state === "selector") {
            styleRule.selectorText = buffer.trim();
            buffer = "";
            state = "name";
          }
          break;
        case ":":
          if (state === "name") {
            name = buffer.trim();
            buffer = "";
            state = "value";
          } else {
            buffer += character;
          }
          break;
        case "!":
          if (state === "value" && ruleText.indexOf("!important", i) === i) {
            priority = "important";
            i += "important".length;
          } else {
            buffer += character;
          }
          break;
        case ";":
          if (state === "value") {
            styleRule.style.setProperty(name, buffer.trim(), priority);
            priority = "";
            buffer = "";
            state = "name";
          } else {
            buffer += character;
          }
          break;
        case "}":
          if (state === "value") {
            styleRule.style.setProperty(name, buffer.trim(), priority);
            priority = "";
            buffer = "";
          } else if (state === "name") {
            break;
          } else {
            buffer += character;
          }
          state = "selector";
          break;
        default:
          buffer += character;
          break;
      }
    }
    return styleRule;
  };
  CSSStyleRule.CSSStyleRule = CSSOM.CSSStyleRule;
  return CSSStyleRule;
}
var hasRequiredCSSStyleSheet;
function requireCSSStyleSheet() {
  if (hasRequiredCSSStyleSheet) return CSSStyleSheet;
  hasRequiredCSSStyleSheet = 1;
  var CSSOM = {
    StyleSheet: requireStyleSheet().StyleSheet,
    CSSStyleRule: requireCSSStyleRule().CSSStyleRule
  };
  CSSOM.CSSStyleSheet = function CSSStyleSheet2() {
    CSSOM.StyleSheet.call(this);
    this.cssRules = [];
  };
  CSSOM.CSSStyleSheet.prototype = new CSSOM.StyleSheet();
  CSSOM.CSSStyleSheet.prototype.constructor = CSSOM.CSSStyleSheet;
  CSSOM.CSSStyleSheet.prototype.insertRule = function(rule, index2) {
    if (index2 < 0 || index2 > this.cssRules.length) {
      throw new RangeError("INDEX_SIZE_ERR");
    }
    var cssRule = CSSOM.parse(rule).cssRules[0];
    cssRule.parentStyleSheet = this;
    this.cssRules.splice(index2, 0, cssRule);
    return index2;
  };
  CSSOM.CSSStyleSheet.prototype.deleteRule = function(index2) {
    if (index2 < 0 || index2 >= this.cssRules.length) {
      throw new RangeError("INDEX_SIZE_ERR");
    }
    this.cssRules.splice(index2, 1);
  };
  CSSOM.CSSStyleSheet.prototype.toString = function() {
    var result = "";
    var rules = this.cssRules;
    for (var i = 0; i < rules.length; i++) {
      result += rules[i].cssText + "\n";
    }
    return result;
  };
  CSSStyleSheet.CSSStyleSheet = CSSOM.CSSStyleSheet;
  CSSOM.parse = requireParse().parse;
  return CSSStyleSheet;
}
var CSSImportRule = {};
var MediaList = {};
var hasRequiredMediaList;
function requireMediaList() {
  if (hasRequiredMediaList) return MediaList;
  hasRequiredMediaList = 1;
  var CSSOM = {};
  CSSOM.MediaList = function MediaList2() {
    this.length = 0;
  };
  CSSOM.MediaList.prototype = {
    constructor: CSSOM.MediaList,
    /**
     * @return {string}
     */
    get mediaText() {
      return Array.prototype.join.call(this, ", ");
    },
    /**
     * @param {string} value
     */
    set mediaText(value2) {
      var values = value2.split(",");
      var length = this.length = values.length;
      for (var i = 0; i < length; i++) {
        this[i] = values[i].trim();
      }
    },
    /**
     * @param {string} medium
     */
    appendMedium: function(medium) {
      if (Array.prototype.indexOf.call(this, medium) === -1) {
        this[this.length] = medium;
        this.length++;
      }
    },
    /**
     * @param {string} medium
     */
    deleteMedium: function(medium) {
      var index2 = Array.prototype.indexOf.call(this, medium);
      if (index2 !== -1) {
        Array.prototype.splice.call(this, index2, 1);
      }
    }
  };
  MediaList.MediaList = CSSOM.MediaList;
  return MediaList;
}
var hasRequiredCSSImportRule;
function requireCSSImportRule() {
  if (hasRequiredCSSImportRule) return CSSImportRule;
  hasRequiredCSSImportRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    CSSStyleSheet: requireCSSStyleSheet().CSSStyleSheet,
    MediaList: requireMediaList().MediaList
  };
  CSSOM.CSSImportRule = function CSSImportRule2() {
    CSSOM.CSSRule.call(this);
    this.href = "";
    this.media = new CSSOM.MediaList();
    this.styleSheet = new CSSOM.CSSStyleSheet();
  };
  CSSOM.CSSImportRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSImportRule.prototype.constructor = CSSOM.CSSImportRule;
  CSSOM.CSSImportRule.prototype.type = 3;
  Object.defineProperty(CSSOM.CSSImportRule.prototype, "cssText", {
    get: function() {
      var mediaText = this.media.mediaText;
      return "@import url(" + this.href + ")" + (mediaText ? " " + mediaText : "") + ";";
    },
    set: function(cssText) {
      var i = 0;
      var state = "";
      var buffer = "";
      var index2;
      for (var character; character = cssText.charAt(i); i++) {
        switch (character) {
          case " ":
          case "	":
          case "\r":
          case "\n":
          case "\f":
            if (state === "after-import") {
              state = "url";
            } else {
              buffer += character;
            }
            break;
          case "@":
            if (!state && cssText.indexOf("@import", i) === i) {
              state = "after-import";
              i += "import".length;
              buffer = "";
            }
            break;
          case "u":
            if (state === "url" && cssText.indexOf("url(", i) === i) {
              index2 = cssText.indexOf(")", i + 1);
              if (index2 === -1) {
                throw i + ': ")" not found';
              }
              i += "url(".length;
              var url = cssText.slice(i, index2);
              if (url[0] === url[url.length - 1]) {
                if (url[0] === '"' || url[0] === "'") {
                  url = url.slice(1, -1);
                }
              }
              this.href = url;
              i = index2;
              state = "media";
            }
            break;
          case '"':
            if (state === "url") {
              index2 = cssText.indexOf('"', i + 1);
              if (!index2) {
                throw i + `: '"' not found`;
              }
              this.href = cssText.slice(i + 1, index2);
              i = index2;
              state = "media";
            }
            break;
          case "'":
            if (state === "url") {
              index2 = cssText.indexOf("'", i + 1);
              if (!index2) {
                throw i + `: "'" not found`;
              }
              this.href = cssText.slice(i + 1, index2);
              i = index2;
              state = "media";
            }
            break;
          case ";":
            if (state === "media") {
              if (buffer) {
                this.media.mediaText = buffer.trim();
              }
            }
            break;
          default:
            if (state === "media") {
              buffer += character;
            }
            break;
        }
      }
    }
  });
  CSSImportRule.CSSImportRule = CSSOM.CSSImportRule;
  return CSSImportRule;
}
var CSSGroupingRule = {};
var hasRequiredCSSGroupingRule;
function requireCSSGroupingRule() {
  if (hasRequiredCSSGroupingRule) return CSSGroupingRule;
  hasRequiredCSSGroupingRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule
  };
  CSSOM.CSSGroupingRule = function CSSGroupingRule2() {
    CSSOM.CSSRule.call(this);
    this.cssRules = [];
  };
  CSSOM.CSSGroupingRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSGroupingRule.prototype.constructor = CSSOM.CSSGroupingRule;
  CSSOM.CSSGroupingRule.prototype.insertRule = function insertRule(rule, index2) {
    if (index2 < 0 || index2 > this.cssRules.length) {
      throw new RangeError("INDEX_SIZE_ERR");
    }
    var cssRule = CSSOM.parse(rule).cssRules[0];
    cssRule.parentRule = this;
    this.cssRules.splice(index2, 0, cssRule);
    return index2;
  };
  CSSOM.CSSGroupingRule.prototype.deleteRule = function deleteRule(index2) {
    if (index2 < 0 || index2 >= this.cssRules.length) {
      throw new RangeError("INDEX_SIZE_ERR");
    }
    this.cssRules.splice(index2, 1)[0].parentRule = null;
  };
  CSSGroupingRule.CSSGroupingRule = CSSOM.CSSGroupingRule;
  return CSSGroupingRule;
}
var CSSMediaRule = {};
var CSSConditionRule = {};
var hasRequiredCSSConditionRule;
function requireCSSConditionRule() {
  if (hasRequiredCSSConditionRule) return CSSConditionRule;
  hasRequiredCSSConditionRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    CSSGroupingRule: requireCSSGroupingRule().CSSGroupingRule
  };
  CSSOM.CSSConditionRule = function CSSConditionRule2() {
    CSSOM.CSSGroupingRule.call(this);
    this.cssRules = [];
  };
  CSSOM.CSSConditionRule.prototype = new CSSOM.CSSGroupingRule();
  CSSOM.CSSConditionRule.prototype.constructor = CSSOM.CSSConditionRule;
  CSSOM.CSSConditionRule.prototype.conditionText = "";
  CSSOM.CSSConditionRule.prototype.cssText = "";
  CSSConditionRule.CSSConditionRule = CSSOM.CSSConditionRule;
  return CSSConditionRule;
}
var hasRequiredCSSMediaRule;
function requireCSSMediaRule() {
  if (hasRequiredCSSMediaRule) return CSSMediaRule;
  hasRequiredCSSMediaRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    CSSGroupingRule: requireCSSGroupingRule().CSSGroupingRule,
    CSSConditionRule: requireCSSConditionRule().CSSConditionRule,
    MediaList: requireMediaList().MediaList
  };
  CSSOM.CSSMediaRule = function CSSMediaRule2() {
    CSSOM.CSSConditionRule.call(this);
    this.media = new CSSOM.MediaList();
  };
  CSSOM.CSSMediaRule.prototype = new CSSOM.CSSConditionRule();
  CSSOM.CSSMediaRule.prototype.constructor = CSSOM.CSSMediaRule;
  CSSOM.CSSMediaRule.prototype.type = 4;
  Object.defineProperties(CSSOM.CSSMediaRule.prototype, {
    "conditionText": {
      get: function() {
        return this.media.mediaText;
      },
      set: function(value2) {
        this.media.mediaText = value2;
      },
      configurable: true,
      enumerable: true
    },
    "cssText": {
      get: function() {
        var cssTexts = [];
        for (var i = 0, length = this.cssRules.length; i < length; i++) {
          cssTexts.push(this.cssRules[i].cssText);
        }
        return "@media " + this.media.mediaText + " {" + cssTexts.join("") + "}";
      },
      configurable: true,
      enumerable: true
    }
  });
  CSSMediaRule.CSSMediaRule = CSSOM.CSSMediaRule;
  return CSSMediaRule;
}
var CSSSupportsRule = {};
var hasRequiredCSSSupportsRule;
function requireCSSSupportsRule() {
  if (hasRequiredCSSSupportsRule) return CSSSupportsRule;
  hasRequiredCSSSupportsRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    CSSGroupingRule: requireCSSGroupingRule().CSSGroupingRule,
    CSSConditionRule: requireCSSConditionRule().CSSConditionRule
  };
  CSSOM.CSSSupportsRule = function CSSSupportsRule2() {
    CSSOM.CSSConditionRule.call(this);
  };
  CSSOM.CSSSupportsRule.prototype = new CSSOM.CSSConditionRule();
  CSSOM.CSSSupportsRule.prototype.constructor = CSSOM.CSSSupportsRule;
  CSSOM.CSSSupportsRule.prototype.type = 12;
  Object.defineProperty(CSSOM.CSSSupportsRule.prototype, "cssText", {
    get: function() {
      var cssTexts = [];
      for (var i = 0, length = this.cssRules.length; i < length; i++) {
        cssTexts.push(this.cssRules[i].cssText);
      }
      return "@supports " + this.conditionText + " {" + cssTexts.join("") + "}";
    }
  });
  CSSSupportsRule.CSSSupportsRule = CSSOM.CSSSupportsRule;
  return CSSSupportsRule;
}
var CSSFontFaceRule = {};
var hasRequiredCSSFontFaceRule;
function requireCSSFontFaceRule() {
  if (hasRequiredCSSFontFaceRule) return CSSFontFaceRule;
  hasRequiredCSSFontFaceRule = 1;
  var CSSOM = {
    CSSStyleDeclaration: requireCSSStyleDeclaration().CSSStyleDeclaration,
    CSSRule: requireCSSRule().CSSRule
  };
  CSSOM.CSSFontFaceRule = function CSSFontFaceRule2() {
    CSSOM.CSSRule.call(this);
    this.style = new CSSOM.CSSStyleDeclaration();
    this.style.parentRule = this;
  };
  CSSOM.CSSFontFaceRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSFontFaceRule.prototype.constructor = CSSOM.CSSFontFaceRule;
  CSSOM.CSSFontFaceRule.prototype.type = 5;
  Object.defineProperty(CSSOM.CSSFontFaceRule.prototype, "cssText", {
    get: function() {
      return "@font-face {" + this.style.cssText + "}";
    }
  });
  CSSFontFaceRule.CSSFontFaceRule = CSSOM.CSSFontFaceRule;
  return CSSFontFaceRule;
}
var CSSHostRule = {};
var hasRequiredCSSHostRule;
function requireCSSHostRule() {
  if (hasRequiredCSSHostRule) return CSSHostRule;
  hasRequiredCSSHostRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule
  };
  CSSOM.CSSHostRule = function CSSHostRule2() {
    CSSOM.CSSRule.call(this);
    this.cssRules = [];
  };
  CSSOM.CSSHostRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSHostRule.prototype.constructor = CSSOM.CSSHostRule;
  CSSOM.CSSHostRule.prototype.type = 1001;
  Object.defineProperty(CSSOM.CSSHostRule.prototype, "cssText", {
    get: function() {
      var cssTexts = [];
      for (var i = 0, length = this.cssRules.length; i < length; i++) {
        cssTexts.push(this.cssRules[i].cssText);
      }
      return "@host {" + cssTexts.join("") + "}";
    }
  });
  CSSHostRule.CSSHostRule = CSSOM.CSSHostRule;
  return CSSHostRule;
}
var CSSKeyframeRule = {};
var hasRequiredCSSKeyframeRule;
function requireCSSKeyframeRule() {
  if (hasRequiredCSSKeyframeRule) return CSSKeyframeRule;
  hasRequiredCSSKeyframeRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    CSSStyleDeclaration: requireCSSStyleDeclaration().CSSStyleDeclaration
  };
  CSSOM.CSSKeyframeRule = function CSSKeyframeRule2() {
    CSSOM.CSSRule.call(this);
    this.keyText = "";
    this.style = new CSSOM.CSSStyleDeclaration();
    this.style.parentRule = this;
  };
  CSSOM.CSSKeyframeRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSKeyframeRule.prototype.constructor = CSSOM.CSSKeyframeRule;
  CSSOM.CSSKeyframeRule.prototype.type = 8;
  Object.defineProperty(CSSOM.CSSKeyframeRule.prototype, "cssText", {
    get: function() {
      return this.keyText + " {" + this.style.cssText + "} ";
    }
  });
  CSSKeyframeRule.CSSKeyframeRule = CSSOM.CSSKeyframeRule;
  return CSSKeyframeRule;
}
var CSSKeyframesRule = {};
var hasRequiredCSSKeyframesRule;
function requireCSSKeyframesRule() {
  if (hasRequiredCSSKeyframesRule) return CSSKeyframesRule;
  hasRequiredCSSKeyframesRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule
  };
  CSSOM.CSSKeyframesRule = function CSSKeyframesRule2() {
    CSSOM.CSSRule.call(this);
    this.name = "";
    this.cssRules = [];
  };
  CSSOM.CSSKeyframesRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSKeyframesRule.prototype.constructor = CSSOM.CSSKeyframesRule;
  CSSOM.CSSKeyframesRule.prototype.type = 7;
  Object.defineProperty(CSSOM.CSSKeyframesRule.prototype, "cssText", {
    get: function() {
      var cssTexts = [];
      for (var i = 0, length = this.cssRules.length; i < length; i++) {
        cssTexts.push("  " + this.cssRules[i].cssText);
      }
      return "@" + (this._vendorPrefix || "") + "keyframes " + this.name + " { \n" + cssTexts.join("\n") + "\n}";
    }
  });
  CSSKeyframesRule.CSSKeyframesRule = CSSOM.CSSKeyframesRule;
  return CSSKeyframesRule;
}
var CSSValueExpression = {};
var CSSValue = {};
var hasRequiredCSSValue;
function requireCSSValue() {
  if (hasRequiredCSSValue) return CSSValue;
  hasRequiredCSSValue = 1;
  var CSSOM = {};
  CSSOM.CSSValue = function CSSValue2() {
  };
  CSSOM.CSSValue.prototype = {
    constructor: CSSOM.CSSValue,
    // @see: http://www.w3.org/TR/DOM-Level-2-Style/css.html#CSS-CSSValue
    set cssText(text) {
      var name = this._getConstructorName();
      throw new Error('DOMException: property "cssText" of "' + name + '" is readonly and can not be replaced with "' + text + '"!');
    },
    get cssText() {
      var name = this._getConstructorName();
      throw new Error('getter "cssText" of "' + name + '" is not implemented!');
    },
    _getConstructorName: function() {
      var s = this.constructor.toString(), c = s.match(/function\s([^\(]+)/), name = c[1];
      return name;
    }
  };
  CSSValue.CSSValue = CSSOM.CSSValue;
  return CSSValue;
}
var hasRequiredCSSValueExpression;
function requireCSSValueExpression() {
  if (hasRequiredCSSValueExpression) return CSSValueExpression;
  hasRequiredCSSValueExpression = 1;
  var CSSOM = {
    CSSValue: requireCSSValue().CSSValue
  };
  CSSOM.CSSValueExpression = function CSSValueExpression2(token, idx) {
    this._token = token;
    this._idx = idx;
  };
  CSSOM.CSSValueExpression.prototype = new CSSOM.CSSValue();
  CSSOM.CSSValueExpression.prototype.constructor = CSSOM.CSSValueExpression;
  CSSOM.CSSValueExpression.prototype.parse = function() {
    var token = this._token, idx = this._idx;
    var character = "", expression = "", error = "", info, paren = [];
    for (; ; ++idx) {
      character = token.charAt(idx);
      if (character === "") {
        error = "css expression error: unfinished expression!";
        break;
      }
      switch (character) {
        case "(":
          paren.push(character);
          expression += character;
          break;
        case ")":
          paren.pop(character);
          expression += character;
          break;
        case "/":
          if (info = this._parseJSComment(token, idx)) {
            if (info.error) {
              error = "css expression error: unfinished comment in expression!";
            } else {
              idx = info.idx;
            }
          } else if (info = this._parseJSRexExp(token, idx)) {
            idx = info.idx;
            expression += info.text;
          } else {
            expression += character;
          }
          break;
        case "'":
        case '"':
          info = this._parseJSString(token, idx, character);
          if (info) {
            idx = info.idx;
            expression += info.text;
          } else {
            expression += character;
          }
          break;
        default:
          expression += character;
          break;
      }
      if (error) {
        break;
      }
      if (paren.length === 0) {
        break;
      }
    }
    var ret;
    if (error) {
      ret = {
        error
      };
    } else {
      ret = {
        idx,
        expression
      };
    }
    return ret;
  };
  CSSOM.CSSValueExpression.prototype._parseJSComment = function(token, idx) {
    var nextChar = token.charAt(idx + 1), text;
    if (nextChar === "/" || nextChar === "*") {
      var startIdx = idx, endIdx, commentEndChar;
      if (nextChar === "/") {
        commentEndChar = "\n";
      } else if (nextChar === "*") {
        commentEndChar = "*/";
      }
      endIdx = token.indexOf(commentEndChar, startIdx + 1 + 1);
      if (endIdx !== -1) {
        endIdx = endIdx + commentEndChar.length - 1;
        text = token.substring(idx, endIdx + 1);
        return {
          idx: endIdx,
          text
        };
      } else {
        var error = "css expression error: unfinished comment in expression!";
        return {
          error
        };
      }
    } else {
      return false;
    }
  };
  CSSOM.CSSValueExpression.prototype._parseJSString = function(token, idx, sep2) {
    var endIdx = this._findMatchedIdx(token, idx, sep2), text;
    if (endIdx === -1) {
      return false;
    } else {
      text = token.substring(idx, endIdx + sep2.length);
      return {
        idx: endIdx,
        text
      };
    }
  };
  CSSOM.CSSValueExpression.prototype._parseJSRexExp = function(token, idx) {
    var before2 = token.substring(0, idx).replace(/\s+$/, ""), legalRegx = [
      /^$/,
      /\($/,
      /\[$/,
      /\!$/,
      /\+$/,
      /\-$/,
      /\*$/,
      /\/\s+/,
      /\%$/,
      /\=$/,
      /\>$/,
      /<$/,
      /\&$/,
      /\|$/,
      /\^$/,
      /\~$/,
      /\?$/,
      /\,$/,
      /delete$/,
      /in$/,
      /instanceof$/,
      /new$/,
      /typeof$/,
      /void$/
    ];
    var isLegal = legalRegx.some(function(reg) {
      return reg.test(before2);
    });
    if (!isLegal) {
      return false;
    } else {
      var sep2 = "/";
      return this._parseJSString(token, idx, sep2);
    }
  };
  CSSOM.CSSValueExpression.prototype._findMatchedIdx = function(token, idx, sep2) {
    var startIdx = idx, endIdx;
    var NOT_FOUND = -1;
    while (true) {
      endIdx = token.indexOf(sep2, startIdx + 1);
      if (endIdx === -1) {
        endIdx = NOT_FOUND;
        break;
      } else {
        var text = token.substring(idx + 1, endIdx), matched = text.match(/\\+$/);
        if (!matched || matched[0] % 2 === 0) {
          break;
        } else {
          startIdx = endIdx;
        }
      }
    }
    var nextNewLineIdx = token.indexOf("\n", idx + 1);
    if (nextNewLineIdx < endIdx) {
      endIdx = NOT_FOUND;
    }
    return endIdx;
  };
  CSSValueExpression.CSSValueExpression = CSSOM.CSSValueExpression;
  return CSSValueExpression;
}
var CSSDocumentRule = {};
var MatcherList = {};
var hasRequiredMatcherList;
function requireMatcherList() {
  if (hasRequiredMatcherList) return MatcherList;
  hasRequiredMatcherList = 1;
  var CSSOM = {};
  CSSOM.MatcherList = function MatcherList2() {
    this.length = 0;
  };
  CSSOM.MatcherList.prototype = {
    constructor: CSSOM.MatcherList,
    /**
     * @return {string}
     */
    get matcherText() {
      return Array.prototype.join.call(this, ", ");
    },
    /**
     * @param {string} value
     */
    set matcherText(value2) {
      var values = value2.split(",");
      var length = this.length = values.length;
      for (var i = 0; i < length; i++) {
        this[i] = values[i].trim();
      }
    },
    /**
     * @param {string} matcher
     */
    appendMatcher: function(matcher) {
      if (Array.prototype.indexOf.call(this, matcher) === -1) {
        this[this.length] = matcher;
        this.length++;
      }
    },
    /**
     * @param {string} matcher
     */
    deleteMatcher: function(matcher) {
      var index2 = Array.prototype.indexOf.call(this, matcher);
      if (index2 !== -1) {
        Array.prototype.splice.call(this, index2, 1);
      }
    }
  };
  MatcherList.MatcherList = CSSOM.MatcherList;
  return MatcherList;
}
var hasRequiredCSSDocumentRule;
function requireCSSDocumentRule() {
  if (hasRequiredCSSDocumentRule) return CSSDocumentRule;
  hasRequiredCSSDocumentRule = 1;
  var CSSOM = {
    CSSRule: requireCSSRule().CSSRule,
    MatcherList: requireMatcherList().MatcherList
  };
  CSSOM.CSSDocumentRule = function CSSDocumentRule2() {
    CSSOM.CSSRule.call(this);
    this.matcher = new CSSOM.MatcherList();
    this.cssRules = [];
  };
  CSSOM.CSSDocumentRule.prototype = new CSSOM.CSSRule();
  CSSOM.CSSDocumentRule.prototype.constructor = CSSOM.CSSDocumentRule;
  CSSOM.CSSDocumentRule.prototype.type = 10;
  Object.defineProperty(CSSOM.CSSDocumentRule.prototype, "cssText", {
    get: function() {
      var cssTexts = [];
      for (var i = 0, length = this.cssRules.length; i < length; i++) {
        cssTexts.push(this.cssRules[i].cssText);
      }
      return "@-moz-document " + this.matcher.matcherText + " {" + cssTexts.join("") + "}";
    }
  });
  CSSDocumentRule.CSSDocumentRule = CSSOM.CSSDocumentRule;
  return CSSDocumentRule;
}
var hasRequiredParse;
function requireParse() {
  if (hasRequiredParse) return parse$1;
  hasRequiredParse = 1;
  var CSSOM = {};
  CSSOM.parse = function parse2(token) {
    var i = 0;
    var state = "before-selector";
    var index2;
    var buffer = "";
    var valueParenthesisDepth = 0;
    var SIGNIFICANT_WHITESPACE = {
      "selector": true,
      "value": true,
      "value-parenthesis": true,
      "atRule": true,
      "importRule-begin": true,
      "importRule": true,
      "atBlock": true,
      "conditionBlock": true,
      "documentRule-begin": true
    };
    var styleSheet = new CSSOM.CSSStyleSheet();
    var currentScope = styleSheet;
    var parentRule;
    var ancestorRules = [];
    var hasAncestors = false;
    var prevScope;
    var name, priority = "", styleRule, mediaRule, supportsRule, importRule, fontFaceRule, keyframesRule, documentRule, hostRule;
    var atKeyframesRegExp = /@(-(?:\w+-)+)?keyframes/g;
    var parseError = function(message) {
      var lines = token.substring(0, i).split("\n");
      var lineCount = lines.length;
      var charCount = lines.pop().length + 1;
      var error = new Error(message + " (line " + lineCount + ", char " + charCount + ")");
      error.line = lineCount;
      error["char"] = charCount;
      error.styleSheet = styleSheet;
      throw error;
    };
    for (var character; character = token.charAt(i); i++) {
      switch (character) {
        case " ":
        case "	":
        case "\r":
        case "\n":
        case "\f":
          if (SIGNIFICANT_WHITESPACE[state]) {
            buffer += character;
          }
          break;
        // String
        case '"':
          index2 = i + 1;
          do {
            index2 = token.indexOf('"', index2) + 1;
            if (!index2) {
              parseError('Unmatched "');
            }
          } while (token[index2 - 2] === "\\");
          buffer += token.slice(i, index2);
          i = index2 - 1;
          switch (state) {
            case "before-value":
              state = "value";
              break;
            case "importRule-begin":
              state = "importRule";
              break;
          }
          break;
        case "'":
          index2 = i + 1;
          do {
            index2 = token.indexOf("'", index2) + 1;
            if (!index2) {
              parseError("Unmatched '");
            }
          } while (token[index2 - 2] === "\\");
          buffer += token.slice(i, index2);
          i = index2 - 1;
          switch (state) {
            case "before-value":
              state = "value";
              break;
            case "importRule-begin":
              state = "importRule";
              break;
          }
          break;
        // Comment
        case "/":
          if (token.charAt(i + 1) === "*") {
            i += 2;
            index2 = token.indexOf("*/", i);
            if (index2 === -1) {
              parseError("Missing */");
            } else {
              i = index2 + 1;
            }
          } else {
            buffer += character;
          }
          if (state === "importRule-begin") {
            buffer += " ";
            state = "importRule";
          }
          break;
        // At-rule
        case "@":
          if (token.indexOf("@-moz-document", i) === i) {
            state = "documentRule-begin";
            documentRule = new CSSOM.CSSDocumentRule();
            documentRule.__starts = i;
            i += "-moz-document".length;
            buffer = "";
            break;
          } else if (token.indexOf("@media", i) === i) {
            state = "atBlock";
            mediaRule = new CSSOM.CSSMediaRule();
            mediaRule.__starts = i;
            i += "media".length;
            buffer = "";
            break;
          } else if (token.indexOf("@supports", i) === i) {
            state = "conditionBlock";
            supportsRule = new CSSOM.CSSSupportsRule();
            supportsRule.__starts = i;
            i += "supports".length;
            buffer = "";
            break;
          } else if (token.indexOf("@host", i) === i) {
            state = "hostRule-begin";
            i += "host".length;
            hostRule = new CSSOM.CSSHostRule();
            hostRule.__starts = i;
            buffer = "";
            break;
          } else if (token.indexOf("@import", i) === i) {
            state = "importRule-begin";
            i += "import".length;
            buffer += "@import";
            break;
          } else if (token.indexOf("@font-face", i) === i) {
            state = "fontFaceRule-begin";
            i += "font-face".length;
            fontFaceRule = new CSSOM.CSSFontFaceRule();
            fontFaceRule.__starts = i;
            buffer = "";
            break;
          } else {
            atKeyframesRegExp.lastIndex = i;
            var matchKeyframes = atKeyframesRegExp.exec(token);
            if (matchKeyframes && matchKeyframes.index === i) {
              state = "keyframesRule-begin";
              keyframesRule = new CSSOM.CSSKeyframesRule();
              keyframesRule.__starts = i;
              keyframesRule._vendorPrefix = matchKeyframes[1];
              i += matchKeyframes[0].length - 1;
              buffer = "";
              break;
            } else if (state === "selector") {
              state = "atRule";
            }
          }
          buffer += character;
          break;
        case "{":
          if (state === "selector" || state === "atRule") {
            styleRule.selectorText = buffer.trim();
            styleRule.style.__starts = i;
            buffer = "";
            state = "before-name";
          } else if (state === "atBlock") {
            mediaRule.media.mediaText = buffer.trim();
            if (parentRule) {
              ancestorRules.push(parentRule);
            }
            currentScope = parentRule = mediaRule;
            mediaRule.parentStyleSheet = styleSheet;
            buffer = "";
            state = "before-selector";
          } else if (state === "conditionBlock") {
            supportsRule.conditionText = buffer.trim();
            if (parentRule) {
              ancestorRules.push(parentRule);
            }
            currentScope = parentRule = supportsRule;
            supportsRule.parentStyleSheet = styleSheet;
            buffer = "";
            state = "before-selector";
          } else if (state === "hostRule-begin") {
            if (parentRule) {
              ancestorRules.push(parentRule);
            }
            currentScope = parentRule = hostRule;
            hostRule.parentStyleSheet = styleSheet;
            buffer = "";
            state = "before-selector";
          } else if (state === "fontFaceRule-begin") {
            if (parentRule) {
              fontFaceRule.parentRule = parentRule;
            }
            fontFaceRule.parentStyleSheet = styleSheet;
            styleRule = fontFaceRule;
            buffer = "";
            state = "before-name";
          } else if (state === "keyframesRule-begin") {
            keyframesRule.name = buffer.trim();
            if (parentRule) {
              ancestorRules.push(parentRule);
              keyframesRule.parentRule = parentRule;
            }
            keyframesRule.parentStyleSheet = styleSheet;
            currentScope = parentRule = keyframesRule;
            buffer = "";
            state = "keyframeRule-begin";
          } else if (state === "keyframeRule-begin") {
            styleRule = new CSSOM.CSSKeyframeRule();
            styleRule.keyText = buffer.trim();
            styleRule.__starts = i;
            buffer = "";
            state = "before-name";
          } else if (state === "documentRule-begin") {
            documentRule.matcher.matcherText = buffer.trim();
            if (parentRule) {
              ancestorRules.push(parentRule);
              documentRule.parentRule = parentRule;
            }
            currentScope = parentRule = documentRule;
            documentRule.parentStyleSheet = styleSheet;
            buffer = "";
            state = "before-selector";
          }
          break;
        case ":":
          if (state === "name") {
            name = buffer.trim();
            buffer = "";
            state = "before-value";
          } else {
            buffer += character;
          }
          break;
        case "(":
          if (state === "value") {
            if (buffer.trim() === "expression") {
              var info = new CSSOM.CSSValueExpression(token, i).parse();
              if (info.error) {
                parseError(info.error);
              } else {
                buffer += info.expression;
                i = info.idx;
              }
            } else {
              state = "value-parenthesis";
              valueParenthesisDepth = 1;
              buffer += character;
            }
          } else if (state === "value-parenthesis") {
            valueParenthesisDepth++;
            buffer += character;
          } else {
            buffer += character;
          }
          break;
        case ")":
          if (state === "value-parenthesis") {
            valueParenthesisDepth--;
            if (valueParenthesisDepth === 0) state = "value";
          }
          buffer += character;
          break;
        case "!":
          if (state === "value" && token.indexOf("!important", i) === i) {
            priority = "important";
            i += "important".length;
          } else {
            buffer += character;
          }
          break;
        case ";":
          switch (state) {
            case "value":
              styleRule.style.setProperty(name, buffer.trim(), priority);
              priority = "";
              buffer = "";
              state = "before-name";
              break;
            case "atRule":
              buffer = "";
              state = "before-selector";
              break;
            case "importRule":
              importRule = new CSSOM.CSSImportRule();
              importRule.parentStyleSheet = importRule.styleSheet.parentStyleSheet = styleSheet;
              importRule.cssText = buffer + character;
              styleSheet.cssRules.push(importRule);
              buffer = "";
              state = "before-selector";
              break;
            default:
              buffer += character;
              break;
          }
          break;
        case "}":
          switch (state) {
            case "value":
              styleRule.style.setProperty(name, buffer.trim(), priority);
              priority = "";
            /* falls through */
            case "before-name":
            case "name":
              styleRule.__ends = i + 1;
              if (parentRule) {
                styleRule.parentRule = parentRule;
              }
              styleRule.parentStyleSheet = styleSheet;
              currentScope.cssRules.push(styleRule);
              buffer = "";
              if (currentScope.constructor === CSSOM.CSSKeyframesRule) {
                state = "keyframeRule-begin";
              } else {
                state = "before-selector";
              }
              break;
            case "keyframeRule-begin":
            case "before-selector":
            case "selector":
              if (!parentRule) {
                parseError("Unexpected }");
              }
              hasAncestors = ancestorRules.length > 0;
              while (ancestorRules.length > 0) {
                parentRule = ancestorRules.pop();
                if (parentRule.constructor.name === "CSSMediaRule" || parentRule.constructor.name === "CSSSupportsRule") {
                  prevScope = currentScope;
                  currentScope = parentRule;
                  currentScope.cssRules.push(prevScope);
                  break;
                }
                if (ancestorRules.length === 0) {
                  hasAncestors = false;
                }
              }
              if (!hasAncestors) {
                currentScope.__ends = i + 1;
                styleSheet.cssRules.push(currentScope);
                currentScope = styleSheet;
                parentRule = null;
              }
              buffer = "";
              state = "before-selector";
              break;
          }
          break;
        default:
          switch (state) {
            case "before-selector":
              state = "selector";
              styleRule = new CSSOM.CSSStyleRule();
              styleRule.__starts = i;
              break;
            case "before-name":
              state = "name";
              break;
            case "before-value":
              state = "value";
              break;
            case "importRule-begin":
              state = "importRule";
              break;
          }
          buffer += character;
          break;
      }
    }
    return styleSheet;
  };
  parse$1.parse = CSSOM.parse;
  CSSOM.CSSStyleSheet = requireCSSStyleSheet().CSSStyleSheet;
  CSSOM.CSSStyleRule = requireCSSStyleRule().CSSStyleRule;
  CSSOM.CSSImportRule = requireCSSImportRule().CSSImportRule;
  CSSOM.CSSGroupingRule = requireCSSGroupingRule().CSSGroupingRule;
  CSSOM.CSSMediaRule = requireCSSMediaRule().CSSMediaRule;
  CSSOM.CSSConditionRule = requireCSSConditionRule().CSSConditionRule;
  CSSOM.CSSSupportsRule = requireCSSSupportsRule().CSSSupportsRule;
  CSSOM.CSSFontFaceRule = requireCSSFontFaceRule().CSSFontFaceRule;
  CSSOM.CSSHostRule = requireCSSHostRule().CSSHostRule;
  CSSOM.CSSStyleDeclaration = requireCSSStyleDeclaration().CSSStyleDeclaration;
  CSSOM.CSSKeyframeRule = requireCSSKeyframeRule().CSSKeyframeRule;
  CSSOM.CSSKeyframesRule = requireCSSKeyframesRule().CSSKeyframesRule;
  CSSOM.CSSValueExpression = requireCSSValueExpression().CSSValueExpression;
  CSSOM.CSSDocumentRule = requireCSSDocumentRule().CSSDocumentRule;
  return parse$1;
}
var hasRequiredCSSStyleDeclaration;
function requireCSSStyleDeclaration() {
  if (hasRequiredCSSStyleDeclaration) return CSSStyleDeclaration2;
  hasRequiredCSSStyleDeclaration = 1;
  var CSSOM = {};
  CSSOM.CSSStyleDeclaration = function CSSStyleDeclaration3() {
    this.length = 0;
    this.parentRule = null;
    this._importants = {};
  };
  CSSOM.CSSStyleDeclaration.prototype = {
    constructor: CSSOM.CSSStyleDeclaration,
    /**
     *
     * @param {string} name
     * @see http://www.w3.org/TR/DOM-Level-2-Style/css.html#CSS-CSSStyleDeclaration-getPropertyValue
     * @return {string} the value of the property if it has been explicitly set for this declaration block.
     * Returns the empty string if the property has not been set.
     */
    getPropertyValue: function(name) {
      return this[name] || "";
    },
    /**
     *
     * @param {string} name
     * @param {string} value
     * @param {string} [priority=null] "important" or null
     * @see http://www.w3.org/TR/DOM-Level-2-Style/css.html#CSS-CSSStyleDeclaration-setProperty
     */
    setProperty: function(name, value2, priority) {
      if (this[name]) {
        var index2 = Array.prototype.indexOf.call(this, name);
        if (index2 < 0) {
          this[this.length] = name;
          this.length++;
        }
      } else {
        this[this.length] = name;
        this.length++;
      }
      this[name] = value2 + "";
      this._importants[name] = priority;
    },
    /**
     *
     * @param {string} name
     * @see http://www.w3.org/TR/DOM-Level-2-Style/css.html#CSS-CSSStyleDeclaration-removeProperty
     * @return {string} the value of the property if it has been explicitly set for this declaration block.
     * Returns the empty string if the property has not been set or the property name does not correspond to a known CSS property.
     */
    removeProperty: function(name) {
      if (!(name in this)) {
        return "";
      }
      var index2 = Array.prototype.indexOf.call(this, name);
      if (index2 < 0) {
        return "";
      }
      var prevValue = this[name];
      this[name] = "";
      Array.prototype.splice.call(this, index2, 1);
      return prevValue;
    },
    getPropertyCSSValue: function() {
    },
    /**
     *
     * @param {String} name
     */
    getPropertyPriority: function(name) {
      return this._importants[name] || "";
    },
    /**
     *   element.style.overflow = "auto"
     *   element.style.getPropertyShorthand("overflow-x")
     *   -> "overflow"
     */
    getPropertyShorthand: function() {
    },
    isPropertyImplicit: function() {
    },
    // Doesn't work in IE < 9
    get cssText() {
      var properties = [];
      for (var i = 0, length = this.length; i < length; ++i) {
        var name = this[i];
        var value2 = this.getPropertyValue(name);
        var priority = this.getPropertyPriority(name);
        if (priority) {
          priority = " !" + priority;
        }
        properties[i] = name + ": " + value2 + priority + ";";
      }
      return properties.join(" ");
    },
    set cssText(text) {
      var i, name;
      for (i = this.length; i--; ) {
        name = this[i];
        this[name] = "";
      }
      Array.prototype.splice.call(this, 0, this.length);
      this._importants = {};
      var dummyRule = CSSOM.parse("#bogus{" + text + "}").cssRules[0].style;
      var length = dummyRule.length;
      for (i = 0; i < length; ++i) {
        name = dummyRule[i];
        this.setProperty(dummyRule[i], dummyRule.getPropertyValue(name), dummyRule.getPropertyPriority(name));
      }
    }
  };
  CSSStyleDeclaration2.CSSStyleDeclaration = CSSOM.CSSStyleDeclaration;
  CSSOM.parse = requireParse().parse;
  return CSSStyleDeclaration2;
}
var clone = {};
var hasRequiredClone;
function requireClone() {
  if (hasRequiredClone) return clone;
  hasRequiredClone = 1;
  var CSSOM = {
    CSSStyleSheet: requireCSSStyleSheet().CSSStyleSheet,
    CSSRule: requireCSSRule().CSSRule,
    CSSStyleRule: requireCSSStyleRule().CSSStyleRule,
    CSSGroupingRule: requireCSSGroupingRule().CSSGroupingRule,
    CSSConditionRule: requireCSSConditionRule().CSSConditionRule,
    CSSMediaRule: requireCSSMediaRule().CSSMediaRule,
    CSSSupportsRule: requireCSSSupportsRule().CSSSupportsRule,
    CSSStyleDeclaration: requireCSSStyleDeclaration().CSSStyleDeclaration,
    CSSKeyframeRule: requireCSSKeyframeRule().CSSKeyframeRule,
    CSSKeyframesRule: requireCSSKeyframesRule().CSSKeyframesRule
  };
  CSSOM.clone = function clone2(stylesheet) {
    var cloned = new CSSOM.CSSStyleSheet();
    var rules = stylesheet.cssRules;
    if (!rules) {
      return cloned;
    }
    for (var i = 0, rulesLength = rules.length; i < rulesLength; i++) {
      var rule = rules[i];
      var ruleClone = cloned.cssRules[i] = new rule.constructor();
      var style = rule.style;
      if (style) {
        var styleClone = ruleClone.style = new CSSOM.CSSStyleDeclaration();
        for (var j = 0, styleLength = style.length; j < styleLength; j++) {
          var name = styleClone[j] = style[j];
          styleClone[name] = style[name];
          styleClone._importants[name] = style.getPropertyPriority(name);
        }
        styleClone.length = style.length;
      }
      if (rule.hasOwnProperty("keyText")) {
        ruleClone.keyText = rule.keyText;
      }
      if (rule.hasOwnProperty("selectorText")) {
        ruleClone.selectorText = rule.selectorText;
      }
      if (rule.hasOwnProperty("mediaText")) {
        ruleClone.mediaText = rule.mediaText;
      }
      if (rule.hasOwnProperty("conditionText")) {
        ruleClone.conditionText = rule.conditionText;
      }
      if (rule.hasOwnProperty("cssRules")) {
        ruleClone.cssRules = clone2(rule).cssRules;
      }
    }
    return cloned;
  };
  clone.clone = CSSOM.clone;
  return clone;
}
var hasRequiredLib;
function requireLib() {
  if (hasRequiredLib) return lib;
  hasRequiredLib = 1;
  lib.CSSStyleDeclaration = requireCSSStyleDeclaration().CSSStyleDeclaration;
  lib.CSSRule = requireCSSRule().CSSRule;
  lib.CSSGroupingRule = requireCSSGroupingRule().CSSGroupingRule;
  lib.CSSConditionRule = requireCSSConditionRule().CSSConditionRule;
  lib.CSSStyleRule = requireCSSStyleRule().CSSStyleRule;
  lib.MediaList = requireMediaList().MediaList;
  lib.CSSMediaRule = requireCSSMediaRule().CSSMediaRule;
  lib.CSSSupportsRule = requireCSSSupportsRule().CSSSupportsRule;
  lib.CSSImportRule = requireCSSImportRule().CSSImportRule;
  lib.CSSFontFaceRule = requireCSSFontFaceRule().CSSFontFaceRule;
  lib.CSSHostRule = requireCSSHostRule().CSSHostRule;
  lib.StyleSheet = requireStyleSheet().StyleSheet;
  lib.CSSStyleSheet = requireCSSStyleSheet().CSSStyleSheet;
  lib.CSSKeyframesRule = requireCSSKeyframesRule().CSSKeyframesRule;
  lib.CSSKeyframeRule = requireCSSKeyframeRule().CSSKeyframeRule;
  lib.MatcherList = requireMatcherList().MatcherList;
  lib.CSSDocumentRule = requireCSSDocumentRule().CSSDocumentRule;
  lib.CSSValue = requireCSSValue().CSSValue;
  lib.CSSValueExpression = requireCSSValueExpression().CSSValueExpression;
  lib.parse = requireParse().parse;
  lib.clone = requireClone().clone;
  return lib;
}
var libExports = requireLib();
var tagName$e = "style";
var HTMLStyleElement = class extends TextElement {
  constructor(ownerDocument, localName = tagName$e) {
    super(ownerDocument, localName);
    this[SHEET] = null;
  }
  get sheet() {
    const sheet = this[SHEET];
    if (sheet !== null) {
      return sheet;
    }
    return this[SHEET] = libExports.parse(this.textContent);
  }
  get innerHTML() {
    return super.innerHTML || "";
  }
  set innerHTML(value2) {
    super.textContent = value2;
    this[SHEET] = null;
  }
  get innerText() {
    return super.innerText || "";
  }
  set innerText(value2) {
    super.textContent = value2;
    this[SHEET] = null;
  }
  get textContent() {
    return super.textContent || "";
  }
  set textContent(value2) {
    super.textContent = value2;
    this[SHEET] = null;
  }
};
registerHTMLClass(tagName$e, HTMLStyleElement);
var HTMLTimeElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "time") {
    super(ownerDocument, localName);
  }
  /**
   * @type {string}
   */
  get dateTime() {
    return stringAttribute.get(this, "datetime");
  }
  set dateTime(value2) {
    stringAttribute.set(this, "datetime", value2);
  }
};
registerHTMLClass("time", HTMLTimeElement);
var HTMLFieldSetElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "fieldset") {
    super(ownerDocument, localName);
  }
};
var HTMLEmbedElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "embed") {
    super(ownerDocument, localName);
  }
};
var HTMLHRElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "hr") {
    super(ownerDocument, localName);
  }
};
var HTMLProgressElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "progress") {
    super(ownerDocument, localName);
  }
};
var HTMLParagraphElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "p") {
    super(ownerDocument, localName);
  }
};
var HTMLTableElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "table") {
    super(ownerDocument, localName);
  }
};
var HTMLFrameSetElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "frameset") {
    super(ownerDocument, localName);
  }
};
var HTMLLIElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "li") {
    super(ownerDocument, localName);
  }
};
var HTMLBaseElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "base") {
    super(ownerDocument, localName);
  }
};
var HTMLDataListElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "datalist") {
    super(ownerDocument, localName);
  }
};
var tagName$d = "input";
var HTMLInputElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$d) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get autofocus() {
    return booleanAttribute.get(this, "autofocus") || -1;
  }
  set autofocus(value2) {
    booleanAttribute.set(this, "autofocus", value2);
  }
  get disabled() {
    return booleanAttribute.get(this, "disabled");
  }
  set disabled(value2) {
    booleanAttribute.set(this, "disabled", value2);
  }
  get name() {
    return this.getAttribute("name");
  }
  set name(value2) {
    this.setAttribute("name", value2);
  }
  get placeholder() {
    return this.getAttribute("placeholder");
  }
  set placeholder(value2) {
    this.setAttribute("placeholder", value2);
  }
  get type() {
    return this.getAttribute("type");
  }
  set type(value2) {
    this.setAttribute("type", value2);
  }
  get value() {
    return stringAttribute.get(this, "value");
  }
  set value(value2) {
    stringAttribute.set(this, "value", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$d, HTMLInputElement);
var HTMLParamElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "param") {
    super(ownerDocument, localName);
  }
};
var HTMLMediaElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "media") {
    super(ownerDocument, localName);
  }
};
var HTMLAudioElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "audio") {
    super(ownerDocument, localName);
  }
};
var tagName$c = "h1";
var HTMLHeadingElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$c) {
    super(ownerDocument, localName);
  }
};
registerHTMLClass([tagName$c, "h2", "h3", "h4", "h5", "h6"], HTMLHeadingElement);
var HTMLDirectoryElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "dir") {
    super(ownerDocument, localName);
  }
};
var HTMLQuoteElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "quote") {
    super(ownerDocument, localName);
  }
};
var Canvas = class {
  constructor(width, height) {
    this.width = width;
    this.height = height;
  }
  getContext() {
    return null;
  }
  toDataURL() {
    return "";
  }
};
var Canvas$1 = { createCanvas: (width, height) => new Canvas(width, height) };
var { createCanvas } = Canvas$1;
var tagName$b = "canvas";
var HTMLCanvasElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$b) {
    super(ownerDocument, localName);
    this[IMAGE] = createCanvas(300, 150);
  }
  get width() {
    return this[IMAGE].width;
  }
  set width(value2) {
    numericAttribute.set(this, "width", value2);
    this[IMAGE].width = value2;
  }
  get height() {
    return this[IMAGE].height;
  }
  set height(value2) {
    numericAttribute.set(this, "height", value2);
    this[IMAGE].height = value2;
  }
  getContext(type) {
    return this[IMAGE].getContext(type);
  }
  toDataURL(...args2) {
    return this[IMAGE].toDataURL(...args2);
  }
};
registerHTMLClass(tagName$b, HTMLCanvasElement);
var HTMLLegendElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "legend") {
    super(ownerDocument, localName);
  }
};
var tagName$a = "option";
var HTMLOptionElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$a) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get value() {
    return stringAttribute.get(this, "value");
  }
  set value(value2) {
    stringAttribute.set(this, "value", value2);
  }
  /* c8 ignore stop */
  get selected() {
    return booleanAttribute.get(this, "selected");
  }
  set selected(value2) {
    const option = this.parentElement?.querySelector("option[selected]");
    if (option && option !== this)
      option.selected = false;
    booleanAttribute.set(this, "selected", value2);
  }
};
registerHTMLClass(tagName$a, HTMLOptionElement);
var HTMLSpanElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "span") {
    super(ownerDocument, localName);
  }
};
var HTMLMeterElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "meter") {
    super(ownerDocument, localName);
  }
};
var HTMLVideoElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "video") {
    super(ownerDocument, localName);
  }
};
var HTMLTableCellElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "td") {
    super(ownerDocument, localName);
  }
};
var tagName$9 = "title";
var HTMLTitleElement = class extends TextElement {
  constructor(ownerDocument, localName = tagName$9) {
    super(ownerDocument, localName);
  }
};
registerHTMLClass(tagName$9, HTMLTitleElement);
var HTMLOutputElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "output") {
    super(ownerDocument, localName);
  }
};
var HTMLTableRowElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "tr") {
    super(ownerDocument, localName);
  }
};
var HTMLDataElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "data") {
    super(ownerDocument, localName);
  }
};
var HTMLMenuElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "menu") {
    super(ownerDocument, localName);
  }
};
var tagName$8 = "select";
var HTMLSelectElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$8) {
    super(ownerDocument, localName);
  }
  get options() {
    let children = new NodeList();
    let { firstElementChild } = this;
    while (firstElementChild) {
      if (firstElementChild.tagName === "OPTGROUP")
        children.push(...firstElementChild.children);
      else
        children.push(firstElementChild);
      firstElementChild = firstElementChild.nextElementSibling;
    }
    return children;
  }
  /* c8 ignore start */
  get disabled() {
    return booleanAttribute.get(this, "disabled");
  }
  set disabled(value2) {
    booleanAttribute.set(this, "disabled", value2);
  }
  get name() {
    return this.getAttribute("name");
  }
  set name(value2) {
    this.setAttribute("name", value2);
  }
  /* c8 ignore stop */
  get value() {
    return this.querySelector("option[selected]")?.value;
  }
};
registerHTMLClass(tagName$8, HTMLSelectElement);
var HTMLBRElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "br") {
    super(ownerDocument, localName);
  }
};
var tagName$7 = "button";
var HTMLButtonElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$7) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get disabled() {
    return booleanAttribute.get(this, "disabled");
  }
  set disabled(value2) {
    booleanAttribute.set(this, "disabled", value2);
  }
  get name() {
    return this.getAttribute("name");
  }
  set name(value2) {
    this.setAttribute("name", value2);
  }
  get type() {
    return this.getAttribute("type");
  }
  set type(value2) {
    this.setAttribute("type", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$7, HTMLButtonElement);
var HTMLMapElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "map") {
    super(ownerDocument, localName);
  }
};
var HTMLOptGroupElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "optgroup") {
    super(ownerDocument, localName);
  }
};
var HTMLDListElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "dl") {
    super(ownerDocument, localName);
  }
};
var tagName$6 = "textarea";
var HTMLTextAreaElement = class extends TextElement {
  constructor(ownerDocument, localName = tagName$6) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get disabled() {
    return booleanAttribute.get(this, "disabled");
  }
  set disabled(value2) {
    booleanAttribute.set(this, "disabled", value2);
  }
  get name() {
    return this.getAttribute("name");
  }
  set name(value2) {
    this.setAttribute("name", value2);
  }
  get placeholder() {
    return this.getAttribute("placeholder");
  }
  set placeholder(value2) {
    this.setAttribute("placeholder", value2);
  }
  get type() {
    return this.getAttribute("type");
  }
  set type(value2) {
    this.setAttribute("type", value2);
  }
  get value() {
    return this.textContent;
  }
  set value(content) {
    this.textContent = content;
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$6, HTMLTextAreaElement);
var HTMLFontElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "font") {
    super(ownerDocument, localName);
  }
};
var HTMLDivElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "div") {
    super(ownerDocument, localName);
  }
};
var tagName$5 = "link";
var HTMLLinkElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$5) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  // copy paste from img.src, already covered
  get disabled() {
    return booleanAttribute.get(this, "disabled");
  }
  set disabled(value2) {
    booleanAttribute.set(this, "disabled", value2);
  }
  get href() {
    return stringAttribute.get(this, "href").trim();
  }
  set href(value2) {
    stringAttribute.set(this, "href", value2);
  }
  get hreflang() {
    return stringAttribute.get(this, "hreflang");
  }
  set hreflang(value2) {
    stringAttribute.set(this, "hreflang", value2);
  }
  get media() {
    return stringAttribute.get(this, "media");
  }
  set media(value2) {
    stringAttribute.set(this, "media", value2);
  }
  get rel() {
    return stringAttribute.get(this, "rel");
  }
  set rel(value2) {
    stringAttribute.set(this, "rel", value2);
  }
  get type() {
    return stringAttribute.get(this, "type");
  }
  set type(value2) {
    stringAttribute.set(this, "type", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$5, HTMLLinkElement);
var tagName$4 = "slot";
var HTMLSlotElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$4) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get name() {
    return this.getAttribute("name");
  }
  set name(value2) {
    this.setAttribute("name", value2);
  }
  assign() {
  }
  assignedNodes(options) {
    const isNamedSlot = !!this.name;
    const hostChildNodes = this.getRootNode().host?.childNodes ?? [];
    let slottables;
    if (isNamedSlot) {
      slottables = [...hostChildNodes].filter((node) => node.slot === this.name);
    } else {
      slottables = [...hostChildNodes].filter((node) => !node.slot);
    }
    if (options?.flatten) {
      const result = [];
      for (let slottable of slottables) {
        if (slottable.localName === "slot") {
          result.push(...slottable.assignedNodes({ flatten: true }));
        } else {
          result.push(slottable);
        }
      }
      slottables = result;
    }
    return slottables.length ? slottables : [...this.childNodes];
  }
  assignedElements(options) {
    const slottables = this.assignedNodes(options).filter((n) => n.nodeType === 1);
    return slottables.length ? slottables : [...this.children];
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$4, HTMLSlotElement);
var HTMLFormElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "form") {
    super(ownerDocument, localName);
  }
};
var tagName$3 = "img";
var HTMLImageElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$3) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get alt() {
    return stringAttribute.get(this, "alt");
  }
  set alt(value2) {
    stringAttribute.set(this, "alt", value2);
  }
  get sizes() {
    return stringAttribute.get(this, "sizes");
  }
  set sizes(value2) {
    stringAttribute.set(this, "sizes", value2);
  }
  get src() {
    return stringAttribute.get(this, "src");
  }
  set src(value2) {
    stringAttribute.set(this, "src", value2);
  }
  get srcset() {
    return stringAttribute.get(this, "srcset");
  }
  set srcset(value2) {
    stringAttribute.set(this, "srcset", value2);
  }
  get title() {
    return stringAttribute.get(this, "title");
  }
  set title(value2) {
    stringAttribute.set(this, "title", value2);
  }
  get width() {
    return numericAttribute.get(this, "width");
  }
  set width(value2) {
    numericAttribute.set(this, "width", value2);
  }
  get height() {
    return numericAttribute.get(this, "height");
  }
  set height(value2) {
    numericAttribute.set(this, "height", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$3, HTMLImageElement);
var HTMLPreElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "pre") {
    super(ownerDocument, localName);
  }
};
var HTMLUListElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "ul") {
    super(ownerDocument, localName);
  }
};
var tagName$2 = "meta";
var HTMLMetaElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$2) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get name() {
    return stringAttribute.get(this, "name");
  }
  set name(value2) {
    stringAttribute.set(this, "name", value2);
  }
  get httpEquiv() {
    return stringAttribute.get(this, "http-equiv");
  }
  set httpEquiv(value2) {
    stringAttribute.set(this, "http-equiv", value2);
  }
  get content() {
    return stringAttribute.get(this, "content");
  }
  set content(value2) {
    stringAttribute.set(this, "content", value2);
  }
  get charset() {
    return stringAttribute.get(this, "charset");
  }
  set charset(value2) {
    stringAttribute.set(this, "charset", value2);
  }
  get media() {
    return stringAttribute.get(this, "media");
  }
  set media(value2) {
    stringAttribute.set(this, "media", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$2, HTMLMetaElement);
var HTMLPictureElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "picture") {
    super(ownerDocument, localName);
  }
};
var HTMLAreaElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "area") {
    super(ownerDocument, localName);
  }
};
var HTMLOListElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "ol") {
    super(ownerDocument, localName);
  }
};
var HTMLTableCaptionElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "caption") {
    super(ownerDocument, localName);
  }
};
var tagName$1 = "a";
var HTMLAnchorElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName$1) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  // copy paste from img.src, already covered
  get href() {
    return encodeURI(decodeURI(stringAttribute.get(this, "href"))).trim();
  }
  set href(value2) {
    stringAttribute.set(this, "href", decodeURI(value2));
  }
  get download() {
    return encodeURI(decodeURI(stringAttribute.get(this, "download")));
  }
  set download(value2) {
    stringAttribute.set(this, "download", decodeURI(value2));
  }
  get target() {
    return stringAttribute.get(this, "target");
  }
  set target(value2) {
    stringAttribute.set(this, "target", value2);
  }
  get type() {
    return stringAttribute.get(this, "type");
  }
  set type(value2) {
    stringAttribute.set(this, "type", value2);
  }
  get rel() {
    return stringAttribute.get(this, "rel");
  }
  set rel(value2) {
    stringAttribute.set(this, "rel", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName$1, HTMLAnchorElement);
var HTMLLabelElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "label") {
    super(ownerDocument, localName);
  }
};
var HTMLUnknownElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "unknown") {
    super(ownerDocument, localName);
  }
};
var HTMLModElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "mod") {
    super(ownerDocument, localName);
  }
};
var HTMLDetailsElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "details") {
    super(ownerDocument, localName);
  }
};
var tagName = "source";
var HTMLSourceElement = class extends HTMLElement {
  constructor(ownerDocument, localName = tagName) {
    super(ownerDocument, localName);
  }
  /* c8 ignore start */
  get src() {
    return stringAttribute.get(this, "src");
  }
  set src(value2) {
    stringAttribute.set(this, "src", value2);
  }
  get srcset() {
    return stringAttribute.get(this, "srcset");
  }
  set srcset(value2) {
    stringAttribute.set(this, "srcset", value2);
  }
  get sizes() {
    return stringAttribute.get(this, "sizes");
  }
  set sizes(value2) {
    stringAttribute.set(this, "sizes", value2);
  }
  get type() {
    return stringAttribute.get(this, "type");
  }
  set type(value2) {
    stringAttribute.set(this, "type", value2);
  }
  /* c8 ignore stop */
};
registerHTMLClass(tagName, HTMLSourceElement);
var HTMLTrackElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "track") {
    super(ownerDocument, localName);
  }
};
var HTMLMarqueeElement = class extends HTMLElement {
  constructor(ownerDocument, localName = "marquee") {
    super(ownerDocument, localName);
  }
};
var HTMLClasses = {
  HTMLElement,
  HTMLTemplateElement,
  HTMLHtmlElement,
  HTMLScriptElement,
  HTMLFrameElement,
  HTMLIFrameElement,
  HTMLObjectElement,
  HTMLHeadElement,
  HTMLBodyElement,
  HTMLStyleElement,
  HTMLTimeElement,
  HTMLFieldSetElement,
  HTMLEmbedElement,
  HTMLHRElement,
  HTMLProgressElement,
  HTMLParagraphElement,
  HTMLTableElement,
  HTMLFrameSetElement,
  HTMLLIElement,
  HTMLBaseElement,
  HTMLDataListElement,
  HTMLInputElement,
  HTMLParamElement,
  HTMLMediaElement,
  HTMLAudioElement,
  HTMLHeadingElement,
  HTMLDirectoryElement,
  HTMLQuoteElement,
  HTMLCanvasElement,
  HTMLLegendElement,
  HTMLOptionElement,
  HTMLSpanElement,
  HTMLMeterElement,
  HTMLVideoElement,
  HTMLTableCellElement,
  HTMLTitleElement,
  HTMLOutputElement,
  HTMLTableRowElement,
  HTMLDataElement,
  HTMLMenuElement,
  HTMLSelectElement,
  HTMLBRElement,
  HTMLButtonElement,
  HTMLMapElement,
  HTMLOptGroupElement,
  HTMLDListElement,
  HTMLTextAreaElement,
  HTMLFontElement,
  HTMLDivElement,
  HTMLLinkElement,
  HTMLSlotElement,
  HTMLFormElement,
  HTMLImageElement,
  HTMLPreElement,
  HTMLUListElement,
  HTMLMetaElement,
  HTMLPictureElement,
  HTMLAreaElement,
  HTMLOListElement,
  HTMLTableCaptionElement,
  HTMLAnchorElement,
  HTMLLabelElement,
  HTMLUnknownElement,
  HTMLModElement,
  HTMLDetailsElement,
  HTMLSourceElement,
  HTMLTrackElement,
  HTMLMarqueeElement
};
var voidElements = { test: () => true };
var Mime = {
  "text/html": {
    docType: "<!DOCTYPE html>",
    ignoreCase: true,
    voidElements: /^(?:area|base|br|col|embed|hr|img|input|keygen|link|menuitem|meta|param|source|track|wbr)$/i
  },
  "image/svg+xml": {
    docType: '<?xml version="1.0" encoding="utf-8"?>',
    ignoreCase: false,
    voidElements
  },
  "text/xml": {
    docType: '<?xml version="1.0" encoding="utf-8"?>',
    ignoreCase: false,
    voidElements
  },
  "application/xml": {
    docType: '<?xml version="1.0" encoding="utf-8"?>',
    ignoreCase: false,
    voidElements
  },
  "application/xhtml+xml": {
    docType: '<?xml version="1.0" encoding="utf-8"?>',
    ignoreCase: false,
    voidElements
  }
};
var CustomEvent = class extends GlobalEvent {
  constructor(type, eventInitDict = {}) {
    super(type, eventInitDict);
    this.detail = eventInitDict.detail;
  }
};
var InputEvent = class extends GlobalEvent {
  constructor(type, inputEventInit = {}) {
    super(type, inputEventInit);
    this.inputType = inputEventInit.inputType;
    this.data = inputEventInit.data;
    this.dataTransfer = inputEventInit.dataTransfer;
    this.isComposing = inputEventInit.isComposing || false;
    this.ranges = inputEventInit.ranges;
  }
};
var ImageClass = (ownerDocument) => (
  /**
   * @implements globalThis.Image
   */
  class Image extends HTMLImageElement {
    constructor(width, height) {
      super(ownerDocument);
      switch (arguments.length) {
        case 1:
          this.height = width;
          this.width = width;
          break;
        case 2:
          this.height = height;
          this.width = width;
          break;
      }
    }
  }
);
var deleteContents = ({ [START]: start, [END]: end }, fragment = null) => {
  setAdjacent(start[PREV], end[NEXT]);
  do {
    const after2 = getEnd(start);
    const next = after2 === end ? after2 : after2[NEXT];
    if (fragment)
      fragment.insertBefore(start, fragment[END]);
    else
      start.remove();
    start = next;
  } while (start !== end);
};
var Range = class _Range {
  constructor() {
    this[START] = null;
    this[END] = null;
    this.commonAncestorContainer = null;
  }
  /* TODO: this is more complicated than it looks
    setStart(node, offset) {
      this[START] = node.childNodes[offset];
    }
  
    setEnd(node, offset) {
      this[END] = getEnd(node.childNodes[offset]);
    }
    //*/
  insertNode(newNode) {
    this[END].parentNode.insertBefore(newNode, this[START]);
  }
  selectNode(node) {
    this[START] = node;
    this[END] = getEnd(node);
  }
  // TODO: SVG elements should then create contextual fragments
  //       that return SVG nodes
  selectNodeContents(node) {
    this.selectNode(node);
    this.commonAncestorContainer = node;
  }
  surroundContents(parentNode) {
    parentNode.replaceChildren(this.extractContents());
  }
  setStartBefore(node) {
    this[START] = node;
  }
  setStartAfter(node) {
    this[START] = node.nextSibling;
  }
  setEndBefore(node) {
    this[END] = getEnd(node.previousSibling);
  }
  setEndAfter(node) {
    this[END] = getEnd(node);
  }
  cloneContents() {
    let { [START]: start, [END]: end } = this;
    const fragment = start.ownerDocument.createDocumentFragment();
    while (start !== end) {
      fragment.insertBefore(start.cloneNode(true), fragment[END]);
      start = getEnd(start);
      if (start !== end)
        start = start[NEXT];
    }
    return fragment;
  }
  deleteContents() {
    deleteContents(this);
  }
  extractContents() {
    const fragment = this[START].ownerDocument.createDocumentFragment();
    deleteContents(this, fragment);
    return fragment;
  }
  createContextualFragment(html) {
    const { commonAncestorContainer: doc } = this;
    const isSVG = "ownerSVGElement" in doc;
    const document = isSVG ? doc.ownerDocument : doc;
    let content = htmlToFragment(document, html);
    if (isSVG) {
      const childNodes = [...content.childNodes];
      content = document.createDocumentFragment();
      Object.setPrototypeOf(content, SVGElement$1.prototype);
      content.ownerSVGElement = document;
      for (const child of childNodes) {
        Object.setPrototypeOf(child, SVGElement$1.prototype);
        child.ownerSVGElement = document;
        content.appendChild(child);
      }
    } else
      this.selectNode(content);
    return content;
  }
  cloneRange() {
    const range = new _Range();
    range[START] = this[START];
    range[END] = this[END];
    return range;
  }
};
var isOK = ({ nodeType }, mask) => {
  switch (nodeType) {
    case ELEMENT_NODE:
      return mask & SHOW_ELEMENT;
    case TEXT_NODE:
      return mask & SHOW_TEXT;
    case COMMENT_NODE:
      return mask & SHOW_COMMENT;
    case CDATA_SECTION_NODE:
      return mask & SHOW_CDATA_SECTION;
  }
  return 0;
};
var TreeWalker = class {
  constructor(root, whatToShow = SHOW_ALL) {
    this.root = root;
    this.currentNode = root;
    this.whatToShow = whatToShow;
    let { [NEXT]: next, [END]: end } = root;
    if (root.nodeType === DOCUMENT_NODE) {
      const { documentElement } = root;
      next = documentElement;
      end = documentElement[END];
    }
    const nodes = [];
    while (next && next !== end) {
      if (isOK(next, whatToShow))
        nodes.push(next);
      next = next[NEXT];
    }
    this[PRIVATE] = { i: 0, nodes };
  }
  nextNode() {
    const $ = this[PRIVATE];
    this.currentNode = $.i < $.nodes.length ? $.nodes[$.i++] : null;
    return this.currentNode;
  }
};
var query = (method, ownerDocument, selectors) => {
  let { [NEXT]: next, [END]: end } = ownerDocument;
  return method.call({ ownerDocument, [NEXT]: next, [END]: end }, selectors);
};
var globalExports = assign(
  {},
  Facades,
  HTMLClasses,
  {
    CustomEvent,
    Event: GlobalEvent,
    EventTarget: DOMEventTarget,
    InputEvent,
    NamedNodeMap,
    NodeList
  }
);
var window = /* @__PURE__ */ new WeakMap();
var Document$1 = class Document2 extends NonElementParentNode {
  constructor(type) {
    super(null, "#document", DOCUMENT_NODE);
    this[CUSTOM_ELEMENTS] = { active: false, registry: null };
    this[MUTATION_OBSERVER] = { active: false, class: null };
    this[MIME] = Mime[type];
    this[DOCTYPE] = null;
    this[DOM_PARSER] = null;
    this[GLOBALS] = null;
    this[IMAGE] = null;
    this[UPGRADE] = null;
  }
  /**
   * @type {globalThis.Document['defaultView']}
   */
  get defaultView() {
    if (!window.has(this))
      window.set(this, new Proxy(globalThis, {
        set: (target, name, value2) => {
          switch (name) {
            case "addEventListener":
            case "removeEventListener":
            case "dispatchEvent":
              this[EVENT_TARGET][name] = value2;
              break;
            default:
              target[name] = value2;
              break;
          }
          return true;
        },
        get: (globalThis2, name) => {
          switch (name) {
            case "addEventListener":
            case "removeEventListener":
            case "dispatchEvent":
              if (!this[EVENT_TARGET]) {
                const et = this[EVENT_TARGET] = new DOMEventTarget();
                et.dispatchEvent = et.dispatchEvent.bind(et);
                et.addEventListener = et.addEventListener.bind(et);
                et.removeEventListener = et.removeEventListener.bind(et);
              }
              return this[EVENT_TARGET][name];
            case "document":
              return this;
            /* c8 ignore start */
            case "navigator":
              return {
                userAgent: "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/88.0.4324.150 Safari/537.36"
              };
            /* c8 ignore stop */
            case "window":
              return window.get(this);
            case "customElements":
              if (!this[CUSTOM_ELEMENTS].registry)
                this[CUSTOM_ELEMENTS] = new CustomElementRegistry(this);
              return this[CUSTOM_ELEMENTS];
            case "performance":
              return globalThis2.performance;
            case "DOMParser":
              return this[DOM_PARSER];
            case "Image":
              if (!this[IMAGE])
                this[IMAGE] = ImageClass(this);
              return this[IMAGE];
            case "MutationObserver":
              if (!this[MUTATION_OBSERVER].class)
                this[MUTATION_OBSERVER] = new MutationObserverClass(this);
              return this[MUTATION_OBSERVER].class;
          }
          return this[GLOBALS] && this[GLOBALS][name] || globalExports[name] || globalThis2[name];
        }
      }));
    return window.get(this);
  }
  get doctype() {
    const docType = this[DOCTYPE];
    if (docType)
      return docType;
    const { firstChild } = this;
    if (firstChild && firstChild.nodeType === DOCUMENT_TYPE_NODE)
      return this[DOCTYPE] = firstChild;
    return null;
  }
  set doctype(value2) {
    if (/^([a-z:]+)(\s+system|\s+public(\s+"([^"]+)")?)?(\s+"([^"]+)")?/i.test(value2)) {
      const { $1: name, $4: publicId, $6: systemId } = RegExp;
      this[DOCTYPE] = new DocumentType$1(this, name, publicId, systemId);
      knownSiblings(this, this[DOCTYPE], this[NEXT]);
    }
  }
  get documentElement() {
    return this.firstElementChild;
  }
  get isConnected() {
    return true;
  }
  /**
   * @protected
   */
  _getParent() {
    return this[EVENT_TARGET];
  }
  createAttribute(name) {
    return new Attr$1(this, name);
  }
  createCDATASection(data) {
    return new CDATASection$1(this, data);
  }
  createComment(textContent2) {
    return new Comment$1(this, textContent2);
  }
  createDocumentFragment() {
    return new DocumentFragment$1(this);
  }
  createDocumentType(name, publicId, systemId) {
    return new DocumentType$1(this, name, publicId, systemId);
  }
  createElement(localName) {
    return new Element$1(this, localName);
  }
  createRange() {
    const range = new Range();
    range.commonAncestorContainer = this;
    return range;
  }
  createTextNode(textContent2) {
    return new Text$1(this, textContent2);
  }
  createTreeWalker(root, whatToShow = -1) {
    return new TreeWalker(root, whatToShow);
  }
  createNodeIterator(root, whatToShow = -1) {
    return this.createTreeWalker(root, whatToShow);
  }
  createEvent(name) {
    const event = create$1(name === "Event" ? new GlobalEvent("") : new CustomEvent(""));
    event.initEvent = event.initCustomEvent = (type, canBubble = false, cancelable = false, detail) => {
      event.bubbles = !!canBubble;
      defineProperties(event, {
        type: { value: type },
        canBubble: { value: canBubble },
        cancelable: { value: cancelable },
        detail: { value: detail }
      });
    };
    return event;
  }
  cloneNode(deep = false) {
    const {
      constructor,
      [CUSTOM_ELEMENTS]: customElements2,
      [DOCTYPE]: doctype
    } = this;
    const document = new constructor();
    document[CUSTOM_ELEMENTS] = customElements2;
    if (deep) {
      const end = document[END];
      const { childNodes } = this;
      for (let { length } = childNodes, i = 0; i < length; i++)
        document.insertBefore(childNodes[i].cloneNode(true), end);
      if (doctype)
        document[DOCTYPE] = childNodes[0];
    }
    return document;
  }
  importNode(externalNode) {
    const deep = 1 < arguments.length && !!arguments[1];
    const node = externalNode.cloneNode(deep);
    const { [CUSTOM_ELEMENTS]: customElements2 } = this;
    const { active } = customElements2;
    const upgrade = (element) => {
      const { ownerDocument, nodeType } = element;
      element.ownerDocument = this;
      if (active && ownerDocument !== this && nodeType === ELEMENT_NODE)
        customElements2.upgrade(element);
    };
    upgrade(node);
    if (deep) {
      switch (node.nodeType) {
        case ELEMENT_NODE:
        case DOCUMENT_FRAGMENT_NODE: {
          let { [NEXT]: next, [END]: end } = node;
          while (next !== end) {
            if (next.nodeType === ELEMENT_NODE)
              upgrade(next);
            next = next[NEXT];
          }
          break;
        }
      }
    }
    return node;
  }
  toString() {
    return this.childNodes.join("");
  }
  querySelector(selectors) {
    return query(super.querySelector, this, selectors);
  }
  querySelectorAll(selectors) {
    return query(super.querySelectorAll, this, selectors);
  }
  /* c8 ignore start */
  getElementsByTagNameNS(_, name) {
    return this.getElementsByTagName(name);
  }
  createAttributeNS(_, name) {
    return this.createAttribute(name);
  }
  createElementNS(nsp, localName, options) {
    return nsp === SVG_NAMESPACE ? new SVGElement$1(this, localName, null) : this.createElement(localName, options);
  }
  /* c8 ignore stop */
};
setPrototypeOf(
  globalExports.Document = function Document3() {
    illegalConstructor();
  },
  Document$1
).prototype = Document$1.prototype;
var createHTMLElement$1 = (ownerDocument, builtin, localName, options) => {
  if (!builtin && htmlClasses.has(localName)) {
    const Class = htmlClasses.get(localName);
    return new Class(ownerDocument, localName);
  }
  const { [CUSTOM_ELEMENTS]: { active, registry } } = ownerDocument;
  if (active) {
    const ce = builtin ? options.is : localName;
    if (registry.has(ce)) {
      const { Class } = registry.get(ce);
      const element = new Class(ownerDocument, localName);
      customElements.set(element, { connected: false });
      return element;
    }
  }
  return new HTMLElement(ownerDocument, localName);
};
var HTMLDocument = class extends Document$1 {
  constructor() {
    super("text/html");
  }
  get all() {
    const nodeList = new NodeList();
    let { [NEXT]: next, [END]: end } = this;
    while (next !== end) {
      switch (next.nodeType) {
        case ELEMENT_NODE:
          nodeList.push(next);
          break;
      }
      next = next[NEXT];
    }
    return nodeList;
  }
  /**
   * @type HTMLHeadElement
   */
  get head() {
    const { documentElement } = this;
    let { firstElementChild } = documentElement;
    if (!firstElementChild || firstElementChild.tagName !== "HEAD") {
      firstElementChild = this.createElement("head");
      documentElement.prepend(firstElementChild);
    }
    return firstElementChild;
  }
  /**
   * @type HTMLBodyElement
   */
  get body() {
    const { head } = this;
    let { nextElementSibling: nextElementSibling2 } = head;
    if (!nextElementSibling2 || nextElementSibling2.tagName !== "BODY") {
      nextElementSibling2 = this.createElement("body");
      head.after(nextElementSibling2);
    }
    return nextElementSibling2;
  }
  /**
   * @type HTMLTitleElement
   */
  get title() {
    const { head } = this;
    return head.getElementsByTagName("title").at(0)?.textContent || "";
  }
  set title(textContent2) {
    const { head } = this;
    let title = head.getElementsByTagName("title").at(0);
    if (title)
      title.textContent = textContent2;
    else {
      head.insertBefore(
        this.createElement("title"),
        head.firstChild
      ).textContent = textContent2;
    }
  }
  createElement(localName, options) {
    const builtin = !!(options && options.is);
    const element = createHTMLElement$1(this, builtin, localName, options);
    if (builtin)
      element.setAttribute("is", options.is);
    return element;
  }
};
var SVGDocument = class extends Document$1 {
  constructor() {
    super("image/svg+xml");
  }
  toString() {
    return this[MIME].docType + super.toString();
  }
};
var XMLDocument = class extends Document$1 {
  constructor() {
    super("text/xml");
  }
  toString() {
    return this[MIME].docType + super.toString();
  }
};
var DOMParser = class _DOMParser {
  /** @typedef {{ "text/html": HTMLDocument, "image/svg+xml": SVGDocument, "text/xml": XMLDocument }} MimeToDoc */
  /**
   * @template {keyof MimeToDoc} MIME
   * @param {string} markupLanguage
   * @param {MIME} mimeType
   * @returns {MimeToDoc[MIME]}
   */
  parseFromString(markupLanguage, mimeType, globals = null) {
    let isHTML = false, document;
    if (mimeType === "text/html") {
      isHTML = true;
      document = new HTMLDocument();
    } else if (mimeType === "image/svg+xml")
      document = new SVGDocument();
    else
      document = new XMLDocument();
    document[DOM_PARSER] = _DOMParser;
    if (globals)
      document[GLOBALS] = globals;
    if (isHTML && markupLanguage === "...")
      markupLanguage = "<!doctype html><html><head></head><body></body></html>";
    return markupLanguage ? parseFromString(document, isHTML, markupLanguage) : document;
  }
};
var { parse } = JSON;
var parseHTML = (html, globals = null) => new DOMParser().parseFromString(
  html,
  "text/html",
  globals
).defaultView;
function Document4() {
  illegalConstructor();
}
setPrototypeOf(Document4, Document$1).prototype = Document$1.prototype;

// lib/fanmerge/extraction.ts
var allowedTags = new Set("p br div section article h1 h2 h3 h4 h5 h6 blockquote ul ol li strong em b i s u sub sup code pre hr table thead tbody tfoot tr th td span small ruby rb rt rp a".split(" "));
var dropTags = new Set("script style iframe frame frameset object embed svg math template noscript head title meta link input textarea button select option form video audio source canvas img picture".split(" "));
function escapeHtml(s) {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
function sanitizeHtml(input) {
  const { document } = parseHTML("<!doctype html><html><body>" + input + "</body></html>");
  function walk(node) {
    if (node.nodeType === 3) return escapeHtml(node.textContent || "");
    if (node.nodeType !== 1) return "";
    const element = node, tag = element.tagName.toLowerCase();
    if (dropTags.has(tag)) return "";
    const inner = [...element.childNodes].map(walk).join("");
    if (!allowedTags.has(tag)) return inner;
    let attrs = "";
    const lang = element.getAttribute("lang");
    if (lang && /^[a-zA-Z0-9-]{2,35}$/.test(lang)) attrs += ' lang="' + lang + '"';
    const dir = element.getAttribute("dir");
    if (dir && ["ltr", "rtl", "auto"].includes(dir)) attrs += ' dir="' + dir + '"';
    if (tag === "ol") {
      const start = element.getAttribute("start");
      if (start && /^-?\d{1,8}$/.test(start)) attrs += ' start="' + start + '"';
    }
    if (tag === "a") {
      const href = element.getAttribute("href");
      if (href && /^https:\/\//.test(href)) {
        try {
          const u = new URL(href);
          if (!u.username && !u.password) attrs += ' href="' + escapeHtml(u.href) + '" rel="noopener noreferrer"';
        } catch {
        }
      }
    }
    return "<" + tag + attrs + ">" + inner + (["br", "hr"].includes(tag) ? "" : "</" + tag + ">");
  }
  const html = [...document.body.childNodes].map((n) => walk(n)).join("");
  const textDoc = parseHTML("<html><body>" + html.replace(/<(\/p|\/div|\/section|\/h[1-6]|\/li|br|hr)\b[^>]*>/g, "$&\n") + "</body></html>").document;
  const text = (textDoc.body.textContent || "").replace(/\u00a0/g, " ").replace(/[ \t]+\n/g, "\n").replace(/\n{3,}/g, "\n\n").trim();
  return { html, text };
}
function validateSelectors(value2) {
  if (!value2 || typeof value2 !== "object") return {};
  const result = {};
  const { document } = parseHTML("<html><body></body></html>");
  for (const key2 of ["content", "title", "links", "next", "previous", "tocNext", "tocPrevious", "remove"]) {
    const raw = value2[key2];
    if (raw == null || raw === "") continue;
    if (typeof raw !== "string" || raw.length > 500) throw new AppError("Cada selector debe tener como m\xE1ximo 500 caracteres.");
    try {
      document.querySelector(raw);
    } catch {
      throw new AppError(`El selector \xAB${key2}\xBB no es v\xE1lido.`);
    }
    result[key2] = raw.trim();
  }
  return result;
}
function detectLanguage(text, declared) {
  if (declared && /^[a-zA-Z]{2,3}(-[a-zA-Z0-9]{2,8})*$/.test(declared)) return declared.toLowerCase();
  if (/[가-힣]/.test(text)) return "ko";
  if (/[ぁ-ゖァ-ヺ]/.test(text)) return "ja";
  if (/[\u3400-\u9fff]/.test(text)) return "zh";
  return "und";
}
var contentSelectors = [
  '[itemprop="articleBody"]',
  "[data-chapter-content]",
  "#chapter-content",
  "#chaptercontent",
  ".chapter-content",
  ".chapter_content",
  ".chapter-body",
  ".chapter_body",
  ".chapter-inner",
  "#storytext",
  ".storytext",
  ".story-content",
  "#novel",
  "#novel-content",
  "#novel_content",
  "#chr-content",
  ".novel-content",
  ".novel_content",
  ".novel-view",
  ".novel_view",
  ".episode-content",
  ".episode_content",
  ".episode-body",
  ".episode_body",
  ".widget-episodeBody",
  ".read-content",
  ".reading-content",
  "#TextContent",
  "#nr1",
  "#content",
  ".entry-content",
  ".post-content",
  "article"
];
var tocContainers = '.chapter-list,.chapter_list,.chapters,.chapters-list,.table-of-contents,.toc,#toc,#chapter-list,#chapters,#chapterlist,.catalog,.catalogue,.catalog-list,.mulu,#list,[data-chapters],nav[aria-label*="chapter" i],nav[aria-label*="cap\xEDtulo" i]';
var paginationContainers = '.pagination,.paginator,.pager,.page-numbers,.page-nav,[data-pagination],nav[aria-label*="pagination" i],nav[aria-label*="paginaci\xF3n" i]';
var pageParameter = /^(?:page|p|pg|pageno|page_no|pageindex|page_index|tocpage|chapterpage)$/i;
function tocPageOrder(value2) {
  const url = new URL(value2);
  for (const [key2, raw] of url.searchParams) if (pageParameter.test(key2) && /^\d{1,8}$/.test(raw)) return Number(raw);
  const matched = url.pathname.match(/\/page\/(\d+)\/?$|(?:index|contents|chapters)[_-](\d+)(?:\.html?)?$/i);
  return matched ? Number(matched[1] || matched[2]) : 1;
}
function isIndexSibling(source, target) {
  const a = new URL(source), b = new URL(target);
  const path = (url) => url.pathname.replace(/\/page\/\d+\/?$/i, "").replace(/((?:index|contents|chapters))[_-]\d+(\.html?)?$/i, "$1$2").replace(/\/$/, "");
  if (path(a) !== path(b)) return false;
  const query2 = (url) => [...url.searchParams].filter(([key2]) => !pageParameter.test(key2)).sort(([a2], [b2]) => a2.localeCompare(b2));
  return JSON.stringify(query2(a)) === JSON.stringify(query2(b));
}
function findTocPages(document, source, chapters, selectors) {
  if (!chapters.length) return [];
  const chapterUrls = new Set(chapters.map((chapter) => chapter.url)), found = /* @__PURE__ */ new Set();
  const add2 = (element, manual = false) => {
    const url = localLink(element.getAttribute("href") || element.getAttribute("value"), source);
    if (!url || chapterUrls.has(url) || !isRelatedStoryLink(source, url) || !manual && !isIndexSibling(source, url)) return;
    found.add(url);
  };
  for (const selector of [selectors.tocNext, selectors.tocPrevious]) if (selector) for (const element of Array.from(document.querySelectorAll(selector))) add2(element, true);
  for (const element of Array.from(document.querySelectorAll('a[rel~="next"],a[rel~="prev"],link[rel~="next"],link[rel~="prev"]'))) add2(element);
  for (const element of Array.from(document.querySelectorAll("a[href]"))) {
    const label = normalizedText(element.textContent || "").replace(/^[‹«←<\s]+|[›»→>\s]+$/g, "");
    if (/^(?:next page|previous page|siguiente p[aá]gina|p[aá]gina siguiente|p[aá]gina anterior|anterior p[aá]gina|下一[页頁]|上一[页頁]|次のページ|前のページ|다음\s*페이지|이전\s*페이지)$/i.test(label) && !excluded(element)) add2(element);
  }
  for (const container of Array.from(document.querySelectorAll(paginationContainers))) {
    if (excluded(container)) continue;
    if (container.matches("a[href],option[value]")) add2(container);
    for (const element of Array.from(container.querySelectorAll("a[href],option[value]"))) add2(element);
  }
  return [...found].sort((a, b) => tocPageOrder(a) - tocPageOrder(b));
}
var noiseSelector = 'nav,aside,footer,header,form,script,style,noscript,select,.advertisement,.ads,[role="navigation"],[hidden],[aria-hidden="true"],.comments,#comments,.comment-list,.recommendations,.related-posts,.chapter-list,.chapter_list,.toc,.table-of-contents,.breadcrumb,.navigation,.chapter-nav';
var negativeLabel = /(?:^|[\s_-])(?:comments?|commentlist|recommend(?:ed|ation|ations)?|related|summary|summaries|synopsis|description|desc|breadcrumb|sidebar|footer|header|menu|advert(?:isement)?|ads|cookie|consent|login|signin|search-results|book-card|story-card)(?:$|[\s_-])/i;
var chapterLabel = /^(?:(?:chapter|chap\.?|ch\.?|cap[ií]tulo|cap\.?|episode|episodio|parte?|part)\s*[#nº°.:_-]*\s*(?:[0-9]+(?:[.,][0-9]+)?|[IVXLCDM]+)\b|(?:prologue|pr[oó]logo|epilogue|ep[ií]logo|interlude|interludio)\b|第?\s*[0-9一二三四五六七八九十百千万萬零〇两兩]+\s*[章話话回節节卷部篇]|(?:제\s*)?[0-9]+\s*(?:화|회|장)(?:\s|$|[.:：-])|序章|終章|终章|楔子|番外|最終話|프롤로그|에필로그|외전)/i;
var indexLabel = /^(?:[íi]ndice(?: de cap[ií]tulos)?|tabla de contenidos?|table of contents|contents|chapter list|all chapters|view all chapters|lista de cap[ií]tulos|todos los cap[ií]tulos|目[录錄]|章[节節]目[录錄]|目次|もくじ|목차|전체\s*목록|챕터\s*목록|목록)$/i;
var labels = {
  next: /^(?:next(?:\s+(?:chapter|episode|part))?|siguiente(?:\s+cap[ií]tulo)?|cap[ií]tulo siguiente|下一[章页頁话話回]|次[のへ]?(?:[話章頁]|ページ)|次へ|다음(?:\s*(?:화|장|페이지))?)(?:\s*[:：].*)?$/i,
  previous: /^(?:prev(?:ious)?(?:\s+(?:chapter|episode|part))?|anterior|cap[ií]tulo anterior|上一[章页頁话話回]|前[のへ]?(?:[話章頁]|ページ)|前へ|이전(?:\s*(?:화|장|페이지))?)(?:\s*[:：].*)?$/i
};
var normalizedText = (value2) => value2.normalize("NFKC").replace(/\s+/g, " ").trim();
function labelOf(el) {
  return `${el.id || ""} ${el.getAttribute("class") || ""} ${el.getAttribute("role") || ""} ${el.getAttribute("aria-label") || ""}`;
}
function excluded(el, chapterMenu = false) {
  let current = el;
  for (let depth = 0; current && depth < 12; depth++, current = current.parentElement) {
    if (!chapterMenu && ["ASIDE", "FOOTER", "HEADER", "FORM"].includes(current.tagName) || current.hasAttribute("hidden") || current.getAttribute("aria-hidden") === "true" || negativeLabel.test(labelOf(current))) return true;
  }
  return false;
}
function localLink(value2, source, includeCurrent = false) {
  if (!value2 || value2.startsWith("#") || /^(?:javascript|data|mailto|tel):/i.test(value2)) return null;
  try {
    const normalized = normalizePublicUrl(value2, source), normalizedSource = normalizePublicUrl(source);
    const u = canonicalWebnovelChapterUrl(normalized) || normalized;
    const current = canonicalWebnovelChapterUrl(normalizedSource) || normalizedSource;
    return new URL(u).origin === new URL(current).origin && (includeCurrent || u !== current) ? u : null;
  } catch {
    return null;
  }
}
function linkFromElement(el, source) {
  const value2 = el.getAttribute(el.tagName === "OPTION" ? "value" : "href");
  if (el.tagName === "OPTION" && (!value2 || /^\d+$/.test(value2.trim()))) return null;
  const url = localLink(value2, source, true);
  if (!url) return null;
  return { url, title: cleanString(normalizedText(el.textContent || ""), "Cap\xEDtulo", 500) };
}
function uniqueLinks(links) {
  const seen = /* @__PURE__ */ new Set();
  return links.filter((link2) => !seen.has(link2.url) && !!seen.add(link2.url));
}
function workPrefix(url) {
  const work = new URL(url);
  if (work.hostname === "www.royalroad.com") return work.pathname.match(/^\/fiction\/\d+(?=\/|$)/)?.[0] || null;
  if (["archiveofourown.org","kakuyomu.jp"].includes(work.hostname)) return work.pathname.match(/^\/works\/\d+(?=\/|$)/)?.[0] || null;
  const path = new URL(url).pathname;
  const routed = path.match(/^((?:\/[^/]+)*\/(?:fiction|novel|novela|book|story|stories|s)\/[^/]+)(?:\/|$)/i);
  if (routed) {
    const prefix = routed[1].replace(/\/$/, "");
    const segment = prefix.slice(prefix.lastIndexOf("/") + 1);
    if (!/^(?:index|indice|contents|toc|chapters?|episodes?|cap[ií]tulos?)(?:$|[-_.0-9])/i.test(segment)) return prefix;
  }
  const chapter = path.search(/\/(?:chapters?|episodes?|cap[ií]tulos?|ch)(?:[-_/]|[0-9])/i);
  return chapter > 0 ? path.slice(0, chapter) : null;
}
function isRelatedStoryLink(source, target) {
  if (new URL(source).origin !== new URL(target).origin) return false;
  if (sameWebnovelWork(source, source)) return sameWebnovelWork(source, target);
  const first = workPrefix(source), second = workPrefix(target);
  return !first || !second || first === second;
}
function sameWorkLinks(links, source) {
  if (/^(?:(?:m|www)\.)?webnovel\.com$/.test(new URL(source).hostname)) return links.filter((link2) => sameWebnovelWork(source, link2.url));
  const keys2 = new Set(links.map((link2) => workPrefix(link2.url)).filter(Boolean));
  const current = workPrefix(source);
  if (current && keys2.size) {
    return links.filter((link2) => !workPrefix(link2.url) || workPrefix(link2.url) === current);
  }
  return keys2.size > 1 ? [] : links;
}
function cleanContent(el, remove2) {
  const content = el.cloneNode(true);
  for (const node of Array.from(content.querySelectorAll(noiseSelector))) node.remove();
  for (const node of Array.from(content.querySelectorAll("[class],[id]"))) if (negativeLabel.test(labelOf(node))) node.remove();
  if (remove2) for (const node of Array.from(content.querySelectorAll(remove2))) node.remove();
  return content;
}
function chooseContent(document, selectors) {
  if (selectors.content) {
    const selected = document.querySelector(selectors.content);
    return selected ? { element: selected, cleaned: cleanContent(selected, selectors.remove), score: 1e3, method: "custom-selector" } : null;
  }
  const candidates = [];
  const seen = /* @__PURE__ */ new Set();
  const evaluate = (el, priority, method) => {
    if (seen.has(el) || excluded(el)) return;
    seen.add(el);
    const original = normalizedText(el.textContent || "");
    const linked = Array.from(el.querySelectorAll("a")).reduce((sum, a) => sum + normalizedText(a.textContent || "").length, 0);
    if (linked / Math.max(1, original.length) > 0.32) return;
    if (el.querySelectorAll("article").length > 1) return;
    const cleaned = cleanContent(el, selectors.remove);
    const text = normalizedText(cleaned.textContent || "");
    const paragraphs = cleaned.querySelectorAll("p").length;
    const breaks = cleaned.querySelectorAll("br").length;
    const headings = Array.from(cleaned.querySelectorAll("h1,h2,h3,h4,h5,h6")).reduce((sum, h) => sum + normalizedText(h.textContent || "").length, 0);
    const prose = text.length - headings;
    const minimum = method === "content-density" ? 160 : 20;
    if (prose < minimum) return;
    if (method === "content-density" && (paragraphs + breaks < 3 || cleaned.querySelectorAll("a").length > 8)) return;
    if (method === "structured" && priority < 20 && paragraphs + breaks < 1) return;
    const score = priority + Math.min(paragraphs + breaks, 25) * 2 + Math.log2(Math.max(1, prose)) * 6;
    candidates.push({ element: el, cleaned, score, method });
  };
  for (let rank = 0; rank < contentSelectors.length; rank++) {
    const selector = contentSelectors[rank];
    const priority = selector === "article" ? 10 : selector === "#content" ? 35 : selector === ".entry-content" || selector === ".post-content" ? 50 : 80;
    for (const el of Array.from(document.querySelectorAll(selector)).slice(0, 100)) evaluate(el, priority, "structured");
  }
  if (!candidates.length) {
    for (const el of Array.from(document.querySelectorAll("main,section,div")).slice(0, 12e3)) evaluate(el, 0, "content-density");
  }
  return candidates.sort((a, b) => b.score - a.score)[0] || null;
}
function chooseChapterLinks(document, source, custom) {
  if (custom) {
    const nodes = Array.from(document.querySelectorAll(custom));
    const expanded = nodes.flatMap((el) => el.matches("a[href],option[value]") ? [el] : Array.from(el.querySelectorAll("a[href],option[value]")));
    return { links: uniqueLinks(expanded.map((el) => linkFromElement(el, source)).filter((v) => !!v)), method: "custom-selector", menu: null };
  }
  const candidates = [];
  const rootLinks = /* @__PURE__ */ new Map();
  for (const anchor of Array.from(document.querySelectorAll("a[href]"))) {
    if (excluded(anchor)) continue;
    const link2 = linkFromElement(anchor, source);
    if (!link2 || !chapterLabel.test(normalizedText(link2.title))) continue;
    let parent = anchor.parentElement;
    for (let depth = 0; parent && depth < 6 && !["BODY", "HTML"].includes(parent.tagName); depth++, parent = parent.parentElement) {
      if (excluded(parent)) break;
      const group = rootLinks.get(parent) || [];
      group.push(link2);
      rootLinks.set(parent, group);
    }
  }
  for (const container of Array.from(document.querySelectorAll(tocContainers))) {
    if (excluded(container)) continue;
    const anchors = Array.from(container.querySelectorAll("a[href]")).filter((el) => !excluded(el) && !el.closest(paginationContainers));
    let links = uniqueLinks(anchors.map((el) => linkFromElement(el, source)).filter((v) => !!v));
    links = sameWorkLinks(links, source);
    if (!links.length) continue;
    const known = /(?:chapter|chapters|toc|table-of-contents|mulu)/i.test(labelOf(container)) || container.hasAttribute("data-chapters");
    const chapterCount = links.filter((link2) => chapterLabel.test(normalizedText(link2.title))).length;
    if (!known && chapterCount < 2) continue;
    if (!known) links = links.filter((link2) => chapterLabel.test(normalizedText(link2.title)));
    else links = links.filter((link2) => !indexLabel.test(normalizedText(link2.title)) && !labels.next.test(normalizedText(link2.title)) && !labels.previous.test(normalizedText(link2.title)));
    if (links.length) candidates.push({ links, score: 100 + links.length, method: "chapter-list" });
  }
  for (const [container, rawLinks] of rootLinks) {
    if (!["DIV", "UL", "OL", "DL", "SECTION", "NAV", "TABLE", "TBODY", "ARTICLE"].includes(container.tagName)) continue;
    const links = uniqueLinks(sameWorkLinks(rawLinks, source));
    if (links.length < 2) continue;
    const allLinks = Array.from(container.querySelectorAll("a[href]")).filter((el) => !excluded(el) && !!localLink(el.getAttribute("href"), source, true));
    if (links.length / Math.max(1, allLinks.length) < 0.65) continue;
    const linkedChars = links.reduce((sum, link2) => sum + link2.title.length, 0);
    if (linkedChars / Math.max(1, normalizedText(container.textContent || "").length) < 0.35) continue;
    if (container.querySelectorAll("article").length > 1) continue;
    const label = normalizedText(container.querySelector("h1,h2,h3,h4")?.textContent || "");
    candidates.push({ links, score: 40 + links.length + (indexLabel.test(label) ? 30 : 0), method: "chapter-links" });
  }
  let bestMenu = null;
  for (const select of Array.from(document.querySelectorAll("select"))) {
    if (excluded(select, true)) continue;
    const options = Array.from(select.querySelectorAll("option[value]"));
    const links = uniqueLinks(sameWorkLinks(options.map((el) => linkFromElement(el, source)).filter((v) => !!v), source));
    const named = /chapter|cap[ií]tulo|episode|章|목차|회차/i.test(`${labelOf(select)} ${select.getAttribute("name") || ""} ${select.getAttribute("aria-label") || ""}`);
    if (links.length < 2 || !named && links.filter((link2) => chapterLabel.test(normalizedText(link2.title))).length < 2) continue;
    candidates.push({ links, score: 120 + links.length, method: "chapter-menu" });
    if (!bestMenu || select.querySelector("option[selected]")) bestMenu = select;
  }
  const result = candidates.sort((a, b) => b.score - a.score)[0];
  return { links: result?.links || [], method: result?.method || "none", menu: result?.method === "chapter-menu" ? bestMenu : null };
}
function diagnosePage(document, title, contentChars, links, indexUrl, method) {
  const pageText = normalizedText(document.body?.textContent || "");
  const pageHeading = normalizedText(document.querySelector("h1")?.textContent || title);
  const accessTitle = /^(?:sign in|log in|login|iniciar sesi[oó]n|acceso restringido|access denied|verify (?:you are|your)|just a moment|attention required|登录|登入|ログイン|로그인|cookie consent|consent required)/i.test(pageHeading) || /^(?:access denied|just a moment|attention required|verify (?:you are|your))/i.test(title);
  const hasGate = !!document.querySelector('input[type="password"],form[action*="login"],form[action*="signin"],[data-sitekey],.g-recaptcha,.h-captcha');
  if (accessTitle && (hasGate || contentChars < 160)) return { code: "access_required", message: "La fuente devolvi\xF3 una pantalla de acceso o verificaci\xF3n, no los cap\xEDtulos. Abre la p\xE1gina original y comprueba el enlace de la historia.", method: "access-page", contentChars: 0, chapterLinks: 0, pageTitle: title };
  if (contentChars > 0 || links > 0) return { code: "ready", message: links > 1 ? "Se encontr\xF3 un \xEDndice de cap\xEDtulos. Revisa el orden y la muestra antes de guardar." : "Se encontr\xF3 texto de la p\xE1gina. Revisa la muestra antes de guardar.", method, contentChars, chapterLinks: links, pageTitle: title };
  if (indexUrl) return { code: "index_available", message: "Esta p\xE1gina enlaza a un \xEDndice de la historia. Prueba ese \xEDndice para encontrar sus cap\xEDtulos.", method: "index-link", contentChars, chapterLinks: links, pageTitle: title };
  const hasScripts = document.querySelectorAll('script[src],script[type="module"]').length > 0;
  const hasShell = !!document.querySelector("#app,#root,#__next,[data-reactroot]");
  const needsJs = /enable javascript|javascript (?:is required|must be enabled)|activa(?:r)? javascript|habilita(?:r)? javascript|需要.*javascript/i.test(document.querySelector("noscript")?.textContent || "");
  if (needsJs || hasScripts && hasShell && pageText.length < 500) return { code: "javascript_required", message: "La p\xE1gina recibida no contiene los cap\xEDtulos: parece cargarlos despu\xE9s con JavaScript. Necesitamos un conector para esa fuente o el enlace directo a su \xEDndice o cap\xEDtulo.", method: "javascript-shell", contentChars, chapterLinks: links, pageTitle: title };
  return { code: "no_content", message: "No se reconoci\xF3 un \xEDndice ni el texto de la historia en esta p\xE1gina. Prueba el enlace de un cap\xEDtulo o comparte el enlace para adaptar la detecci\xF3n.", method, contentChars, chapterLinks: links, pageTitle: title };
}
// A worker parses one document at a time. Keep idle workers out of process shutdown.
const parserWorkers = new Set(), parseQueue = [];
function createParserSlot() {
  const worker = new Worker(new URL("./server.mjs", import.meta.url));
  const slot = {worker,task:null};
  parserWorkers.add(slot);
  worker.on("message", reply => {
    const task = slot.task;
    slot.task = null;
    worker.unref();
    if (reply.ok) task.resolve(reply.value);
    else task.reject(new AppError(reply.message,422,"extraction"));
    dispatchParse();
  });
  const discard = () => {
    if (!parserWorkers.delete(slot)) return;
    slot.task?.reject(new AppError("Se interrumpió el análisis del capítulo.",503,"processing"));
    dispatchParse();
  };
  worker.on("error",discard);
  worker.on("exit",discard);
  worker.unref();
  return slot;
}
function prepareParser() {
  if(isMainThread && !parserWorkers.size){
    // Warm-up is optional. The normal parse path still handles startup errors.
    try{createParserSlot();}catch{}
  }
}
function dispatchParse() {
  while (parseQueue.length) {
    let slot = [...parserWorkers].find(item => !item.task);
    if (!slot) {
      if (parserWorkers.size >= 2) return;
      slot = createParserSlot();
    }
    slot.task = parseQueue.shift();
    slot.worker.ref();
    slot.worker.postMessage(slot.task.args);
  }
}
function parseChapterAsync(...args) {
  return new Promise((resolve,reject) => {
    parseQueue.push({args,resolve,reject});
    dispatchParse();
  });
}
function platformRules(source) {
  const {hostname, pathname} = new URL(source);
  if (/^(www\.)?(fanfiction\.net|fictionpress\.com)$/.test(hostname) && /^\/s\/\d+\/\d+/.test(pathname)) {
    return {content: "#storytext"};
  }
  if (hostname === "archiveofourown.org" && pathname.startsWith("/works/")) return {content: "#chapters div.userstuff.module, #chapters .userstuff"};
  if (hostname === "kakuyomu.jp" && pathname.startsWith("/works/")) return {content: ".widget-episodeBody"};
  if (hostname === "www.royalroad.com" && pathname.startsWith("/fiction/")) return {content: ".chapter-content"};
  return {};
}
function platformLinks(document, source) {
  const url = new URL(source);
  const {hostname, pathname} = url;
  let nodes, makeUrl;
  if (/^(www\.)?(fanfiction\.net|fictionpress\.com)$/.test(hostname) && /^\/s\/\d+\/\d+/.test(pathname)) {
    nodes = document.querySelectorAll("#chap_select option[value]");
    makeUrl = n => /^\d+$/.test(n.getAttribute("value")) && pathname.replace(/^(\/s\/\d+\/)\d+/, "$1" + "CHAPTER").replace("CHAPTER", n.getAttribute("value"));
  } else if (hostname === "archiveofourown.org" && /^\/works\/\d+/.test(pathname)) {
    nodes = document.querySelectorAll("#selected_id option[value]");
    makeUrl = n => /^\d+$/.test(n.getAttribute("value")) && pathname.match(/^\/works\/\d+/)[0] + "/chapters/" + n.getAttribute("value");
  } else if (hostname === "kakuyomu.jp" && /^\/works\/\d+/.test(pathname)) {
    nodes = document.querySelectorAll('a[href*="/episodes/"]');
    makeUrl = n => {
      const link = localLink(n.getAttribute("href"),source,true);
      return link && new URL(link).pathname.startsWith(pathname.match(/^\/works\/\d+/)[0] + "/episodes/") && link;
    };
  } else if (hostname === "www.royalroad.com" && /^\/fiction\/\d+/.test(pathname)) {
    nodes = document.querySelectorAll('#chapters a[href*="/chapter/"]');
    makeUrl = n => {
      const link = localLink(n.getAttribute("href"),source,true);
      return link && isRelatedStoryLink(source,link) && link;
    };
  } else return [];
  const result = [];
  for (const node of nodes) {
    const path = makeUrl(node);
    if (path) result.push({url:new URL(path,url).href,title:cleanString(node.textContent,"Capítulo",500)});
  }
  return uniqueLinks(result);
}
function extractReadingSite(document, source, site, selectors, chapterOnly) {
  const {body,title,bookTitle,directory} = readingContent(document,site,selectors,source);
  const sanitized = sanitizeHtml(body?.tagName === "PRE" ? body.outerHTML : body?.innerHTML || "");
  const links = [];
  if (!chapterOnly && selectors.links) {
    links.push(...chooseChapterLinks(document,source,selectors.links).links);
  } else if (!chapterOnly && site === "cool18" && body) {
    // A linked table of contents belongs to the post. A list of forum replies can contain other works.
    const table = body.cloneNode(true);
    for (const anchor of table.querySelectorAll("a[href]")) anchor.remove();
    const remainder = normalizedText(table.textContent || "").replace(/(?:章[节節])?目[录錄]|table of contents/gi,"");
    const hasProse = /[\p{L}\p{N}]/u.test(remainder);
    for (const anchor of body.querySelectorAll("a[href]")) {
      const label = normalizedText(anchor.textContent || "");
      if (!/(?:第[零〇一二三四五六七八九十百千兩两萬万0-9]+[章节章節回話话卷]|^chapter\s+\d+)/i.test(label)) continue;
      const url = localLink(anchor.getAttribute("href"),source);
      if (url && readingSite(url) === site && new URL(url).pathname === new URL(source).pathname) links.push({url,title:label});
    }
    if (links.length && hasProse) links.unshift({url:source,title});
    if (links.length && !hasProse) { sanitized.text = ""; sanitized.html = ""; }
  }
  const chapters = uniqueLinks(links);
  const charCount = [...sanitized.text].length;
  const diagnosis = diagnosePage(document,title,charCount,chapters.length,null,site);
  const blocked = diagnosis.code === "access_required";
  const navigation = blocked || chapterOnly ? {previous:null,next:null} : readingNavigation(document,body,source,site,selectors,localLink);
  return {title:cleanString(title,"Capítulo",500),bookTitle,author:cleanString(document.querySelector('meta[name="author"]')?.getAttribute("content"),"",250),
    language:detectLanguage(sanitized.text,document.documentElement?.getAttribute("lang") || (site === "cool18" ? "zh" : "en")),
    text:blocked ? "" : sanitized.text,html:blocked ? "" : sanitized.html,charCount:blocked ? 0 : charCount,
    directory:blocked ? null : directory,links:blocked ? [] : chapters,...navigation,selectors,diagnosis,indexUrl:null,sourceChapterCount:null,connectorId:"generic-html",tocPages:[]};
}
function extractDocument(raw, source, custom = {}, chapterOnly = false, section = null) {
  const selectors = validateSelectors(custom);
  const { document: parsed } = parseHTML(raw);
  const document = parsed;
  const reader = readingSite(source);
  if (reader) {
    const item=extractReadingSite(document,source,reader,selectors,chapterOnly);
    if (reader === "cool18" && section && item.diagnosis.code!=="access_required") {
      const part=chapterParts(item.text,true).find(part=>part.n===section);
      if (!part) throw new AppError("El hilo cambió y no se encontró el capítulo "+section+". Revisa el original.",422,"extraction");
      return {...item,title:part.title,text:part.text,html:"<pre>"+escapeHtml(part.text)+"</pre>",charCount:[...part.text].length};
    }
    if (reader==="cool18" && chapterOnly && item.text) {
      const parts=chapterParts(item.text,true);
      const title=threadTitle(item.title);
      if (parts.length===1 && (parts[0].n!==title.start || parts[0].end!==title.end)) return {...item,title:parts[0].title};
    }
    return item;
  }
  const site = readWebnovelMetadata(document, source);
  const metadata = (name) => document.querySelector(`meta[property="${name}"],meta[name="${name}"]`)?.getAttribute("content") || "";
  const builtin = platformRules(source);
  if (!selectors.content && builtin.content && document.querySelector(builtin.content)) selectors.content = builtin.content;
  const content = site && !selectors.content ? site.contentSelector ? chooseContent(document, { ...selectors, content: site.contentSelector }) : null : chooseContent(document, selectors);
  const heading = selectors.title ? document.querySelector(selectors.title) : content?.element.querySelector("h1,.chapter-title,.entry-title") || document.querySelector(".chapter-title") || document.querySelector(".entry-title") || document.querySelector("h1");
  const title = cleanString((selectors.title ? heading?.textContent : site?.chapterTitle || heading?.textContent) || site?.bookTitle || metadata("og:title") || document.querySelector("title")?.textContent, "Sin t\xEDtulo", 500);
  const author = cleanString(site?.author || metadata("author") || document.querySelector('[rel="author"], [itemprop="author"]')?.textContent, "", 250);
  // On the desktop site every paragraph is wrapped in layout and comment controls.
  const body = content?.cleaned;
  const parts = site?.contentSelector?.endsWith(" .cha-words") && !selectors.content
      ? [...(body?.querySelectorAll(".cha-paragraph p") || [])] : [];
  const sanitized = sanitizeHtml(parts.length ? parts.map(p=>p.outerHTML).join("") : body?.innerHTML || "");
  const platform = chapterOnly || selectors.links ? [] : platformLinks(document, source);
  const chosen = chapterOnly ? {links:[],menu:null} : platform.length ? {links:platform,menu:null,method:"platform-index"} : chooseChapterLinks(document, source, selectors.links);
  if (site?.firstChapterUrl && !selectors.links && !chosen.links.length) chosen.links = [{ url: site.firstChapterUrl, title: "Primer cap\xEDtulo" }];
  const anchors = chapterOnly ? [] : Array.from(document.querySelectorAll("a[href]"));
  const pageAddress = new URL(source);
  const knownIndex = pageAddress.hostname === "kakuyomu.jp" && pageAddress.pathname.includes("/episodes/") ? workPrefix(source)
    : pageAddress.hostname === "www.royalroad.com" && pageAddress.pathname.includes("/chapter/") ? pageAddress.pathname.split("/chapter/")[0] : null;
  const indexUrl = site?.indexUrl || (knownIndex && new URL(knownIndex,source).href) || anchors.filter((a) => !excluded(a)).map((a) => ({ text: normalizedText(a.textContent || "").replace(/^[‹«←<\s]+|[›»→>\s]+$/g, ""), url: localLink(a.getAttribute("href"), source) })).find((a) => a.url && indexLabel.test(a.text) && (!site || sameWebnovelWork(source, a.url)))?.url || null;
  function nav(which) {
    if (site && !selectors[which]) return site[which] || null;
    const css = selectors[which] || (which === "next" ? 'a[rel~="next"],link[rel~="next"]' : 'a[rel~="prev"],link[rel~="prev"]');
    const linked = localLink(document.querySelector(css)?.getAttribute("href") || null, source);
    if (linked) return linked;
    for (const a of anchors) {
      if (excluded(a)) continue;
      const text = normalizedText(a.textContent || "").replace(/^[‹«←<\s]+|[›»→>\s]+$/g, "");
      if (labels[which].test(text)) {
        const u = localLink(a.getAttribute("href"), source);
        if (u) return u;
      }
    }
    if (chosen.menu) {
      const options = Array.from(chosen.menu.querySelectorAll("option[value]")).map((el) => linkFromElement(el, source)).filter((v) => !!v);
      const current = options.findIndex((option) => option.url === normalizePublicUrl(source));
      if (current >= 0) return options[current + (which === "next" ? 1 : -1)]?.url || null;
    }
    return null;
  }
  const charCount = [...sanitized.text].length;
  const method = site ? "webnovel-public-html" : chosen.links.length ? chosen.method : content?.method || "none";
  const diagnosis = site?.accessRequired ? { code: "access_required", message: "Webnovel indica que este cap\xEDtulo requiere acceso o desbloqueo. No se ha recopilado la vista previa como si fuera el cap\xEDtulo completo.", method, contentChars: 0, chapterLinks: 0, pageTitle: title } : diagnosePage(document, title, charCount, chosen.links.length, indexUrl, method);
  const access2 = diagnosis.code === "access_required";
  return { title, author, language: detectLanguage(sanitized.text, site?.language || document.documentElement?.getAttribute("lang") || metadata("og:locale").replace("_", "-")), html: access2 ? "" : sanitized.html, text: access2 ? "" : sanitized.text, charCount: access2 ? 0 : charCount, links: access2 ? [] : chosen.links, next: access2 ? null : nav("next"), previous: access2 ? null : nav("previous"), selectors, diagnosis, indexUrl: access2 ? null : indexUrl, bookTitle: site?.bookTitle, sourceChapterCount: site?.advertisedCount || null, connectorId: site ? "webnovel" : "generic-html", tocPages: access2 || chapterOnly ? [] : findTocPages(document, source, chosen.links, selectors) };
}
function toDiscovery(extracted, url, version = 1) {
  const toc = extracted.links.length > 1 || extracted.links.length === 1 && !extracted.text && extracted.connectorId !== "webnovel";
  const chapters = toc ? extracted.links : extracted.text ? [{ url: canonicalWebnovelChapterUrl(url) || url, title: extracted.title }] : extracted.links;
  const sourceChapterCount = Number.isSafeInteger(extracted.sourceChapterCount) && Number(extracted.sourceChapterCount) > 0 ? Number(extracted.sourceChapterCount) : null;
  const hasNavigation = !!(extracted.next || extracted.previous || !extracted.text && chapters.length === 1 && extracted.connectorId === "webnovel");
  const expectedCount = sourceChapterCount ? Math.max(sourceChapterCount, chapters.length) : toc ? chapters.length : null;
  const warnings = [];
  if (chapters.length) {
    warnings.push(sourceChapterCount ? `La fuente anuncia ${sourceChapterCount} cap\xEDtulos. Ese dato no confirma que todos sean accesibles ni que la obra est\xE9 terminada.` : "El total corresponde a lo encontrado en esta p\xE1gina; no confirma que la novela est\xE9 terminada.");
    if (!toc) warnings.push(hasNavigation ? "La recopilaci\xF3n empieza desde el cap\xEDtulo localizado y seguir\xE1 la navegaci\xF3n disponible; mant\xE9n FanMerge abierto para que avance." : "No se detect\xF3 navegaci\xF3n a otros cap\xEDtulos. Se guardar\xE1 \xFAnicamente esta p\xE1gina.");
    if (extracted.charCount > 0 && extracted.charCount < 80) warnings.push("La muestra es corta. Revisa que contenga el texto de la historia.");
  }
  const diagnosis = extracted.diagnosis || { code: chapters.length ? "ready" : "no_content", message: chapters.length ? "Revisa los cap\xEDtulos encontrados." : "No se reconoci\xF3 el texto ni un \xEDndice de cap\xEDtulos.", method: "selectors", contentChars: extracted.charCount, chapterLinks: extracted.links.length, pageTitle: extracted.title };
  if (!chapters.length) warnings.push(diagnosis.message);
  return { title: extracted.bookTitle || extracted.title, author: extracted.author, language: extracted.language, sourceUrl: canonicalWebnovelChapterUrl(url) || url, connectorId: extracted.connectorId || "generic-html", connectorVersion: version, selectors: extracted.selectors, chapters, sampleHtml: extracted.html.length > 2e4 ? sanitizeHtml(extracted.html.slice(0, 2e4)).html : extracted.html, warnings, canImport: chapters.length > 0, expectedCount, discoveryMode: toc ? "toc" : "chain", diagnosis, indexUrl: extracted.indexUrl || null, sourceChapterCount, hasNavigation };
}
var connectorCatalogue = [
  { id: "webnovel", name: "WebNovel", languages: ["en", "es", "otros"], mode: "revision", description: "Busca el catálogo desde la portada o cualquier capítulo. Permite consultar los títulos y guardar los capítulos públicos.", version: 2, verified: "Comprobado con índices en español y enlaces móviles y de escritorio.", domains: ["m.webnovel.com","www.webnovel.com","webnovel.com"] },
  { id: "generic-html", name: "HTML y blogs", languages: ["es", "en", "pt", "fr", "zh", "ja", "ko", "otros"], mode: "revision", description: "Extracci\xF3n configurable de texto p\xFAblico, \xEDndices y enlaces anterior/siguiente. La compatibilidad se revisa por sitio.", version: 1, verified: "Pruebas de estructura con contenido propio; no verificaci\xF3n universal." },
  { id: "local-import", name: "EPUB, HTML y TXT", languages: ["todos"], mode: "import", description: "Importaci\xF3n de archivos que puedes usar, sin conectar con el sitio original.", version: 1, verified: "Validaci\xF3n local de estructura y Unicode." },
  { id: "narou-policy", name: "Sh\u014Dsetsuka ni Nar\u014D", languages: ["ja"], mode: "import_only", description: "La pol\xEDtica del sitio restringe la extracci\xF3n autom\xE1tica de texto. Se admiten archivos autorizados.", version: 1, verified: "Pol\xEDtica de la fuente; descarga web desactivada.", domains: ["syosetu.com"] }
];

// lib/fanmerge/storage.ts
var number = (v) => Number(v) || 0;
function parseSelectors(v) {
  try {
    return JSON.parse(String(v || "{}"));
  } catch {
    return {};
  }
}
function mapBook(r) {
  return { id: String(r.id), title: String(r.title), author: String(r.author), language: String(r.language), sourceUrl: String(r.source_url), sourceHost: String(r.source_host), status: r.status, expectedCount: r.expected_count == null ? null : number(r.expected_count), savedCount: number(r.saved_count), pendingCount: number(r.pending_count), failedCount: number(r.failed_count), suspectCount: number(r.suspect_count), duplicateCount: number(r.duplicate_count), charCount: number(r.char_count), connectorId: String(r.connector_id), connectorVersion: number(r.connector_version), selectors: parseSelectors(r.selectors_json), createdAt: String(r.created_at), updatedAt: String(r.updated_at), lastError: r.last_error == null ? null : String(r.last_error), nextRunAt: number(r.next_run_at), discoveryMode: String(r.discovery_mode) };
}
function mapChapter(r, includeContent = false) {
  return { id: String(r.id), bookId: String(r.book_id), position: number(r.position), title: String(r.title), url: String(r.url), status: r.status, charCount: number(r.char_count), hash: r.hash == null ? null : String(r.hash), error: r.error == null ? null : String(r.error), attempts: number(r.attempts), updatedAt: String(r.updated_at), ...includeContent ? { html: String(r.html || ""), text: String(r.text || "") } : {} };
}
var BOOK_SELECT = `SELECT b.*, COALESCE(SUM(CASE WHEN c.status='saved' THEN 1 ELSE 0 END),0) saved_count, COALESCE(SUM(CASE WHEN c.status IN ('pending','fetching') THEN 1 ELSE 0 END),0) pending_count, COALESCE(SUM(CASE WHEN c.status='error' THEN 1 ELSE 0 END),0) failed_count, COALESCE(SUM(CASE WHEN c.status='suspect' THEN 1 ELSE 0 END),0) suspect_count, COALESCE(SUM(CASE WHEN c.status='duplicate' THEN 1 ELSE 0 END),0) duplicate_count, COALESCE(SUM(c.char_count),0) char_count FROM fm_books b LEFT JOIN fm_chapters c ON c.book_id=b.id`;
async function getOwnedBook(db, userId, id2) {
  const r = await db.prepare(BOOK_SELECT + " WHERE b.user_id=? AND b.id=? GROUP BY b.id").bind(userId, id2).first();
  return r ? mapBook(r) : null;
}
async function listOwnedBooks(db, userId) {
  const r = await db.prepare(BOOK_SELECT + " WHERE b.user_id=? GROUP BY b.id ORDER BY b.updated_at DESC,b.id").bind(userId).all();
  return r.results.map(mapBook);
}
function libraryStats(books) {
  return { books: books.length, chapters: books.reduce((n, b) => n + b.savedCount + b.suspectCount + b.duplicateCount, 0), pending: books.reduce((n, b) => n + b.pendingCount, 0), characters: books.reduce((n, b) => n + b.charCount, 0) };
}
async function listChapterPage(db, userId, bookId, options = {}) {
  const offset = Math.max(0, Math.floor(options.offset || 0));
  const limit = Math.max(1, Math.min(500, Math.floor(options.limit || 100)));
  const fields = options.includeContent ? "c.*" : "c.id,c.book_id,c.position,c.title,c.url,c.status,c.char_count,c.hash,c.error,c.attempts,c.updated_at";
  const r = await db.prepare(`SELECT ${fields} FROM fm_chapters c JOIN fm_books b ON b.id=c.book_id WHERE b.user_id=? AND b.id=? ORDER BY c.position ASC,c.id ASC LIMIT ? OFFSET ?`).bind(userId, bookId, limit, offset).all();
  return r.results.map((r2) => mapChapter(r2, !!options.includeContent));
}
async function listChapterIds(db, userId, bookId) {
  const r = await db.prepare("SELECT c.id FROM fm_chapters c JOIN fm_books b ON b.id=c.book_id WHERE b.user_id=? AND b.id=? ORDER BY c.position ASC,c.id ASC").bind(userId, bookId).all();
  return r.results.map((x) => x.id);
}
async function getOwnedChapter(db, userId, bookId, id2) {
  const r = await db.prepare("SELECT c.* FROM fm_chapters c JOIN fm_books b ON b.id=c.book_id WHERE b.user_id=? AND b.id=? AND c.id=?").bind(userId, bookId, id2).first();
  return r ? mapChapter(r, true) : null;
}
async function getOwnedChapterBatch(db, userId, bookId, ids) {
  if (!ids.length) return [];
  if (ids.length > 50) throw new Error("Chapter batches contain at most 50 ids");
  const placeholders = ids.map(() => "?").join(",");
  const r = await db.prepare(`SELECT c.* FROM fm_chapters c JOIN fm_books b ON b.id=c.book_id WHERE b.user_id=? AND b.id=? AND c.id IN (${placeholders})`).bind(userId, bookId, ...ids).all();
  const byId = new Map(r.results.map((r2) => [String(r2.id), mapChapter(r2, true)]));
  return ids.map((id2) => byId.get(id2)).filter((x) => !!x);
}
async function listEvents(db, userId, bookId) {
  const r = await db.prepare("SELECT e.* FROM fm_events e JOIN fm_books b ON b.id=e.book_id WHERE b.user_id=? AND b.id=? ORDER BY e.created_at DESC,e.id DESC LIMIT 60").bind(userId, bookId).all();
  return r.results.map((e) => ({ id: String(e.id), bookId: String(e.book_id), kind: String(e.kind), message: String(e.message), createdAt: String(e.created_at) }));
}
async function addEvent(db, bookId, kind, message) {
  await db.prepare("INSERT INTO fm_events (id,book_id,kind,message,created_at) VALUES (?,?,?,?,?)").bind(newId(), bookId, kind, message.slice(0, 1e3), nowISO()).run();
}
async function batchStatements(db, statements) {
  for (let i = 0; i < statements.length; i += 60) await db.batch(statements.slice(i, i + 60));
}

// lib/fanmerge/download-policy.ts
function downloadPolicy(options = {}) {
  const bounded = (value2, fallback, min, max) => Number.isFinite(value2) ? Math.max(min, Math.min(max, Math.floor(value2))) : fallback;
  const batchSize = bounded(options.batchSize, 1, 1, 32);
  return {
    batchSize,
    concurrency: Math.min(batchSize, bounded(options.concurrency, 1, 1, 4)),
    minIntervalMs: bounded(options.minIntervalMs, 1500, 0, 1e4),
    maxDurationMs: bounded(options.maxDurationMs, 25e3, 1, 45e3),
    signal: options.signal
  };
}
function waitForDownload(ms, signal) {
  if (signal?.aborted || ms <= 0) return Promise.resolve();
  return new Promise((resolve3) => {
    const finish = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", finish);
      resolve3();
    };
    const timer = setTimeout(finish, Math.min(ms, 250));
    signal?.addEventListener("abort", finish, { once: true });
  });
}

// lib/fanmerge/index-discovery.ts
var INDEX_PASS_PAGES = 24;
function createIndexReader(db, fetcher, deadline, options = {}) {
  const beforeRequest = async (url, crawlDelayMs) => {
    const host = new URL(url).hostname;
    const interval = Math.max(0, (hosts.has(host) ? options.webnovelIntervalMs : undefined) ?? options.minIntervalMs ?? 1500);
    for (; ; ) {
      if (options.signal?.aborted) throw new AppError("An\xE1lisis detenido. Los enlaces anteriores se conservan.", 499, "aborted");
      const now = Date.now();
      if (now >= deadline) throw new AppError("Se alcanz\xF3 el tiempo de esta revisi\xF3n. Puedes continuar desde el \xEDndice pendiente.", 503, "index_budget");
      const reservation = await db.prepare("INSERT INTO fm_host_schedule (host,next_allowed_at) VALUES (?,?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=excluded.next_allowed_at WHERE fm_host_schedule.next_allowed_at<=?").bind(host, now + Math.max(interval, crawlDelayMs), now).run();
      if (reservation.meta.changes) return;
      const row = await db.prepare("SELECT next_allowed_at FROM fm_host_schedule WHERE host=?").bind(host).first();
      if ((row?.next_allowed_at || 0) >= deadline) throw new AppError("La fuente requiere una espera mayor. Los enlaces encontrados se conservan para continuar.", 503, "index_budget");
      await waitForDownload(Math.max(1, (row?.next_allowed_at || now + 50) - Date.now()), options.signal);
    }
  };
  const onRateLimit = async (url, seconds) => {
    await db.prepare("INSERT INTO fm_host_schedule (host,next_allowed_at) VALUES (?,?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=MAX(fm_host_schedule.next_allowed_at,excluded.next_allowed_at)").bind(new URL(url).hostname, Math.min(Number.MAX_SAFE_INTEGER, Date.now() + seconds * 1e3)).run();
  };
  return (url,origin)=>{
    const target=options.readingWindow ? url : directWebnovelAddress(url);
    if(target!==url && origin && new URL(url).origin!==origin) throw new AppError("El índice cambió de sitio.",422,"cross_origin");
    return fetchHtml(target,fetcher,{readingWindow:options.readingWindow,deadline,signal:options.signal,
      expectedOrigin:target===url ? origin : new URL(target).origin,beforeRequest,onRateLimit});
  };
}
function readIndexContinuation(value2, source, selectors) {
  if (value2 == null) return null;
  if (!value2 || typeof value2 !== "object") throw new AppError("El estado del \xEDndice no es v\xE1lido. Vuelve a analizar el enlace.");
  const input = value2;
  if (normalizePublicUrl(input.sourceUrl) !== source || !Array.isArray(input.chapters) || input.chapters.length > 5e4 || !input.pagination || !Array.isArray(input.pagination.pendingUrls) || !Array.isArray(input.pagination.visitedUrls)) throw new AppError("No se puede continuar este \xEDndice. Vuelve a analizar su enlace.");
  const validUrl = (value3) => {
    const url = normalizePublicUrl(value3, source);
    if (!isRelatedStoryLink(source, url)) throw new AppError("El \xEDndice contiene enlaces de otra historia o sitio.");
    return url;
  };
  if (input.pagination.pendingUrls.length + input.pagination.visitedUrls.length > 1e4) throw new AppError("El \xEDndice contiene demasiadas p\xE1ginas para una sola revisi\xF3n.");
  const chapters = /* @__PURE__ */ new Map();
  for (const chapter of input.chapters) {
    if (!chapter || typeof chapter !== "object") throw new AppError("Hay un enlace inv\xE1lido en el \xEDndice.");
    const url = validUrl(chapter.url);
    if (!chapters.has(url)) chapters.set(url, { url, title: cleanString(chapter.title, "Cap\xEDtulo", 500), indexPage: Number.isFinite(chapter.indexPage) ? Math.max(0, Math.min(1e9, Number(chapter.indexPage))) : 1 });
  }
  const visitedUrls = [...new Set(input.pagination.visitedUrls.map(validUrl))], visited = new Set(visitedUrls);
  const pendingUrls = [...new Set(input.pagination.pendingUrls.map(validUrl))].filter((url) => !visited.has(url));
  const sourceChapterCount = Number.isSafeInteger(input.sourceChapterCount) && Number(input.sourceChapterCount) > 0 ? Number(input.sourceChapterCount) : null;
  return { title: cleanString(input.title, "Historia", 500), author: cleanString(input.author, "", 250), language: cleanString(input.language, "und", 35), sourceUrl: source, connectorId: input.connectorId === "webnovel" ? "webnovel" : "generic-html", connectorVersion: Number.isSafeInteger(input.connectorVersion) ? Math.max(1, input.connectorVersion) : 1, selectors, chapters: [...chapters.values()], sampleHtml: typeof input.sampleHtml === "string" ? sanitizeHtml(input.sampleHtml.slice(0, 2e4)).html : "", warnings: [], canImport: chapters.size > 0, expectedCount: sourceChapterCount, sourceChapterCount, discoveryMode: "toc-partial", pagination: { pagesRead: visitedUrls.length, complete: false, pendingUrls, visitedUrls } };
}
async function walkIndex(result, initial, read, deadline, options = {}) {
  const origin = new URL(result.sourceUrl).origin;
  const visited = new Set(result.pagination?.visitedUrls || []);
  const pending = [...result.pagination?.pendingUrls || initial?.tocPages || []];
  if (initial) visited.add(normalizePublicUrl(result.sourceUrl));
  const chapters = /* @__PURE__ */ new Map();
  for (const chapter of result.chapters) chapters.set(chapter.url, { ...chapter, indexPage: chapter.indexPage ?? tocPageOrder(result.sourceUrl) });
  const seenPages = /* @__PURE__ */ new Set();
  if (initial) seenPages.add(initial.links.map((link2) => link2.url).join("\n"));
  let pagesThisPass = initial ? 1 : 0, reason;
  const maxPages = Math.max(1, Math.min(INDEX_PASS_PAGES, options.maxPages ?? INDEX_PASS_PAGES));
  while (pending.length) {
    const target = normalizePublicUrl(pending[0]);
    if (visited.has(target)) {
      pending.shift();
      continue;
    }
    if (!isRelatedStoryLink(result.sourceUrl, target)) {
      pending.shift();
      continue;
    }
    if (pagesThisPass >= maxPages || Date.now() >= deadline) {
      reason = "El \xEDndice contin\xFAa en m\xE1s p\xE1ginas. Puedes seguir analizando sin repetir las ya revisadas.";
      break;
    }
    try {
      const page = await read(target, origin);
      if (!isRelatedStoryLink(result.sourceUrl, page.url)) throw new AppError("La paginaci\xF3n redirigi\xF3 a otra historia. Revisa las reglas del \xEDndice.", 422, "index_mismatch");
      if (visited.has(normalizePublicUrl(page.url))) throw new AppError("La fuente redirige a una p\xE1gina del \xEDndice ya revisada. Revisa la paginaci\xF3n antes de continuar.", 422, "index_repeated");
      const extracted = extractDocument(page.html, page.url, result.selectors);
      if (extracted.diagnosis?.code === "access_required") throw new AppError(extracted.diagnosis.message, 403, "access");
      if (!extracted.links.length) throw new AppError("Una p\xE1gina del \xEDndice no contiene enlaces reconocibles. Los cap\xEDtulos anteriores se conservan.", 422, "index_empty");
      const signature = extracted.links.map((link2) => link2.url).join("\n");
      const repeated = seenPages.has(signature) || extracted.links.every((link2) => chapters.has(link2.url));
      if (repeated) throw new AppError("La fuente repite la misma p\xE1gina del \xEDndice. Revisa la paginaci\xF3n antes de continuar.", 422, "index_repeated");
      seenPages.add(signature);
      pending.shift();
      visited.add(target);
      visited.add(normalizePublicUrl(page.url));
      pagesThisPass++;
      for (const link2 of extracted.links) {
        if (!isRelatedStoryLink(result.sourceUrl, link2.url)) continue;
        if (!chapters.has(link2.url)) chapters.set(link2.url, { ...link2, indexPage: tocPageOrder(page.url) });
      }
      if (extracted.sourceChapterCount) result.sourceChapterCount = Math.max(result.sourceChapterCount || 0, extracted.sourceChapterCount);
      for (const next of extracted.tocPages || []) if (!visited.has(next) && !pending.includes(next)) pending.push(next);
      pending.sort((a, b) => tocPageOrder(a) - tocPageOrder(b));
    } catch (error) {
      reason = error instanceof AppError ? error.message : "No se pudo leer la siguiente p\xE1gina del \xEDndice. Puedes continuar desde lo encontrado.";
      break;
    }
  }
  const remaining = [...new Set(pending)].filter((url) => !visited.has(url));
  const complete = !reason && remaining.length === 0;
  result.chapters = [...chapters.values()].sort((a, b) => (a.indexPage ?? 1) - (b.indexPage ?? 1));
  result.pagination = { pagesRead: visited.size, complete, pendingUrls: remaining, visitedUrls: [...visited], ...reason ? { reason } : {} };
  result.discoveryMode = complete ? "toc" : "toc-partial";
  result.canImport = result.chapters.length > 0;
  result.expectedCount = result.sourceChapterCount ? Math.max(result.sourceChapterCount, result.chapters.length) : complete ? result.chapters.length : null;
  result.hasNavigation = false;
  result.diagnosis = { code: result.canImport ? "ready" : "no_content", message: complete ? "\xCDndice recorrido. Revisa los cap\xEDtulos antes de guardarlos." : "\xCDndice parcial. Los enlaces encontrados se conservan; todav\xEDa hay p\xE1ginas por revisar.", method: "paginated-index", contentChars: result.diagnosis?.contentChars || 0, chapterLinks: result.chapters.length, pageTitle: result.title };
  result.warnings = [`${visited.size} p\xE1ginas de \xEDndice revisadas; ${result.chapters.length} enlaces \xFAnicos. No se ha descargado el texto de cada cap\xEDtulo.`, ...result.sourceChapterCount ? [`La fuente anuncia ${result.sourceChapterCount} cap\xEDtulos; no confirma su disponibilidad ni que la obra est\xE9 terminada.`] : [], ...reason ? [reason, "Esta recopilaci\xF3n seguir\xE1 marcada como \xEDndice parcial hasta completar su revisi\xF3n."] : ["Se han recorrido los enlaces de paginaci\xF3n reconocidos. Esto no confirma que la obra est\xE9 terminada."]];
  return result;
}

// lib/fanmerge/reconcile.ts
function reconcileChapterOrder(existing, incoming) {
  const sourceOrder = [...new Set(incoming.map((chapter) => chapter.url))];
  const sourceUrls = new Set(sourceOrder);
  const seenExisting = /* @__PURE__ */ new Set();
  const prefix = [];
  const after2 = /* @__PURE__ */ new Map();
  let predecessor;
  for (const chapter of existing) {
    if (seenExisting.has(chapter.url)) continue;
    seenExisting.add(chapter.url);
    if (sourceUrls.has(chapter.url)) {
      predecessor = chapter.url;
    } else if (predecessor === void 0) {
      prefix.push(chapter.url);
    } else {
      let preserved = after2.get(predecessor);
      if (!preserved) {
        preserved = [];
        after2.set(predecessor, preserved);
      }
      preserved.push(chapter.url);
    }
  }
  const ordered = [...prefix];
  for (const url of sourceOrder) {
    ordered.push(url);
    const preserved = after2.get(url);
    if (preserved) for (const missing of preserved) ordered.push(missing);
  }
  return ordered;
}

// lib/fanmerge/index-cursor.ts
var PART_SIZE = 32e3;
var MAX_CURSOR_BYTES = 8 * 1024 * 1024;
async function saveIndexCursor(db, bookId, discovery) {
  const serialized = JSON.stringify({ ...discovery, sampleHtml: "" });
  if (new TextEncoder().encode(serialized).length > MAX_CURSOR_BYTES) throw new AppError("El estado de este \xEDndice es demasiado grande para una sola revisi\xF3n. Divide la obra en vol\xFAmenes.", 413, "index_state_large");
  const statements = [db.prepare("DELETE FROM fm_index_cursors WHERE book_id=?").bind(bookId)];
  for (let offset = 0, part = 0; offset < serialized.length; part++) {
    let end = Math.min(serialized.length, offset + PART_SIZE);
    const last = serialized.charCodeAt(end - 1);
    if (last >= 55296 && last <= 56319 && end < serialized.length) end--;
    statements.push(db.prepare("INSERT INTO fm_index_cursors (book_id,part,json) VALUES (?,?,?)").bind(bookId, part, serialized.slice(offset, end)));
    offset = end;
  }
  await db.batch(statements);
}
async function loadIndexCursor(db, bookId) {
  const rows = await db.prepare("SELECT part,json FROM fm_index_cursors WHERE book_id=? ORDER BY part").bind(bookId).all();
  if (!rows.results.length) return null;
  if (rows.results.some((row, i) => row.part !== i) || rows.results.reduce((n, row) => n + row.json.length, 0) > MAX_CURSOR_BYTES) throw new AppError("No se pudo recuperar el punto de continuaci\xF3n del \xEDndice. Los cap\xEDtulos guardados se conservan.", 422, "index_state_invalid");
  const serialized = rows.results.map((row) => row.json).join("");
  if (new TextEncoder().encode(serialized).length > MAX_CURSOR_BYTES) throw new AppError("El estado del \xEDndice supera el tama\xF1o admitido. Los cap\xEDtulos guardados se conservan.", 413, "index_state_large");
  try {
    return JSON.parse(serialized);
  } catch {
    throw new AppError("El estado del \xEDndice no se pudo leer. Los cap\xEDtulos guardados se conservan.", 422, "index_state_invalid");
  }
}
async function clearIndexCursor(db, bookId) {
  await db.prepare("DELETE FROM fm_index_cursors WHERE book_id=?").bind(bookId).run();
}

// lib/fanmerge/service.ts
var byteLength = (text) => new TextEncoder().encode(text).byteLength;
var positiveCount = (value2) => Number.isSafeInteger(value2) && Number(value2) > 0 ? Number(value2) : null;
var chapterUrl2 = (value2, base) => {
  const url = normalizePublicUrl(value2, base);
  if (readingSite(url) === "cool18") return sectionUrl(url,sectionNumber(new URL(value2,base)));
  return canonicalWebnovelChapterUrl(url) || url;
};
async function requireBook(db, userId, id2) {
  const book = await getOwnedBook(db, userId, id2);
  if (!book) throw new AppError("No se encontr\xF3 esta obra en tu biblioteca.", 404, "not_found");
  return book;
}
// WebNovel publishes the book and all volumes together at /book/{id}/catalog.
function catalogRoute(address) {
  const url = new URL(address);
  if (!hosts.has(url.hostname) || !/\/catalog\/?$/i.test(url.pathname)) return null;
  url.pathname = url.pathname.replace(/\/catalog\/?$/i, "");
  const route = bookRoute(url.href);
  return route && !route.chapterId ? route : null;
}

function discoveryAddress(input) {
  const url = normalizePublicUrl(input);
  let route = bookRoute(url) || catalogRoute(url);
  // Only discovery can use an incomplete chapter slug. Download validation still requires the exact chapter ID.
  if (!route) {
    const parent = new URL(url);
    if (!hosts.has(parent.hostname)) return url;
    const parts = parent.pathname.match(/^(\/(?:\w+\/)?book\/[^/]+)\/[^/]+\/?$/);
    if (parts) {
      parent.pathname = parts[1];
      route = bookRoute(parent.href);
    }
    if (!route && /^\/(?:\w+\/)?book\//.test(parent.pathname)) {
      throw new AppError("Falta el número de la obra de WebNovel. Copia el enlace completo de su portada o de un capítulo.", 422, "invalid_book_url");
    }
    if (!route) return url;
  }
  if (route.url.hostname === "webnovel.com") route.url.hostname = "www.webnovel.com";
  return publishedAddress(route);
}

function catalogSizeLimit(address) {
  // Only the complete index gets a larger allowance. The limit applies after decompression.
  return (catalogRoute(address) ? 12 : 2) * 1024 * 1024;
}

function orderedWebnovelIndex(html, route) {
  // Skip building a DOM with thousands of rows when the embedded data is complete.
  const script = /<script\b[^>]*\bid=["']__NEXT_DATA__["'][^>]*>([\s\S]*?)<\/script\s*>/i.exec(html);
  if (!script) return null;
  let data;
  try { data = JSON.parse(script[1]); } catch { return null; }
  if (data?.page !== "/book/[bookId]/catalog") return null;
  const bookId = route.bookId;
  if (routeId(data.query?.bookId) !== bookId) {
    throw new AppError("WebNovel devolvió el catálogo de otra obra.", 422, "index_mismatch");
  }
  const entities = data.props?.initialState?.entities;
  if (!entities?.volume || !entities.chapter) return null;
  const book = entities.books?.[bookId] || {};
  const volumes = entities.catalog?.[bookId]?.volumeItems || Object.keys(entities.volume);
  if (!Array.isArray(volumes)) return null;
  const rows = new Map();
  for (const key of volumes) {
    if (typeof key !== "string" || !key.startsWith(bookId + "-")) continue;
    const items = entities.volume[key]?.chapterItems;
    if (!Array.isArray(items)) return null;
    for (const chapterId of items) {
      if (!id(chapterId) || rows.has(chapterId)) continue;
      const row = entities.chapter[chapterId];
      const position = Number(row?.chapterIndex);
      if (row?.chapterId !== chapterId || !Number.isSafeInteger(position) || position < 0) return null;
      const available = [1, "1", true].includes(row.isAuth) && [0, "0", false].includes(row.isVip) && !restrictedChapter(row);
      rows.set(chapterId, {
        chapterId, position, available,
        title: shortText(row.chapterName, 500) || "Capítulo " + position
      });
    }
  }
  if (!rows.size) return null;
  return { book, rows: [...rows.values()].sort((a, b) => a.position - b.position) };
}

function linkedWebnovelIndex(html, route, catalogUrl) {
  const {document} = parseHTML(html);
  const rows = new Map();
  const list = document.querySelectorAll("ul.content-list a[href], div.volume-item ol a[href]");
  const anchors = list.length ? list : document.querySelectorAll("ol.content-list a[href], .catalog-list a[href]");
  const info=webnovelObject(document,/\bg_data\.book\s*=\s*(?=\{)/);
  if(info?.bookId && info.bookId!==route.bookId) throw new AppError("El índice pertenece a otra obra de WebNovel.",422,"index_mismatch");
  for (const anchor of anchors) {
    let target;
    try { target = bookRoute(new URL(anchor.getAttribute("href"), catalogUrl).href); } catch { continue; }
    if (!target?.chapterId || target.bookId !== route.bookId) continue;
    const li=anchor.closest("li");
    if ((li?.hasAttribute("data-cid") && li.getAttribute("data-cid")!==target.chapterId) ||
        (li?.hasAttribute("data-report-bid") && li.getAttribute("data-report-bid")!==route.bookId)) continue;
    const title = shortText((anchor.querySelector("strong") || anchor).textContent, 500);
    if (!title) continue;
    const icon = anchor.querySelector("svg use");
    const locked = [icon?.getAttribute("href"), icon?.getAttribute("xlink:href")].includes("#i-lock")
      || anchor.querySelector('svg[class*="styles_icon"] path, .locked, .vip')
      || anchor.matches('[aria-disabled="true"], .locked, .vip');
    const existing = rows.get(target.chapterId);
    if (existing && !locked) continue;
    const position = Number(anchor.querySelector("i")?.textContent.trim()) || existing?.position || rows.size + 1;
    const href=target.url.origin===route.url.origin ? publishedAddress(target) : chapterUrl(route,target.chapterId);
    rows.set(target.chapterId, {chapterId:target.chapterId, href, position, title, available:!locked});
  }
  if (!rows.size) return null;
  const bookName = document.querySelector("h1")?.textContent || document.querySelector("title")?.textContent?.replace(/\s+Chapters\s*-\s*WebNovel$/i,"");
  const authorName=shortText(info?.authorName,250) || document.querySelector("address a[href*='/profile/'], address div span")?.textContent;
  return {book:{bookName,authorName,languageName:info?.languageName,totalChapterNum:info?.totalChapterNum},
    rows:[...rows.values()].sort((a,b)=>a.position-b.position)};
}

async function readWebnovelIndex(route, read, selectors, version) {
  const catalog = await read(publishedAddress(route,true)+"/catalog", route.url.origin);
  if (catalogRoute(catalog.url)?.bookId !== route.bookId) return null;
  const index = orderedWebnovelIndex(catalog.html, route) || linkedWebnovelIndex(catalog.html, route, catalog.url);
  if (!index) return null;
  const {book, rows} = index;
  const chapters = rows.filter(row => row.available).map(row => ({
    url:row.href || chapterUrl(route, row.chapterId), title:row.title
  }));
  const sourceUrl = publishedAddress(route,true);
  const title = shortText(book.bookName, 500) || "WebNovel " + route.bookId;
  const total = Math.max(positiveCount(Number(book.totalChapterNum)) || 0, rows.length);
  const message = chapters.length ? chapters.length + " capítulos disponibles para guardar." : "WebNovel requiere acceso para los capítulos de este índice.";
  const warnings = total > rows.length ? ["WebNovel anuncia " + total + " capítulos. El índice recibido enumera " + rows.length + "."] : [];
  return {
    sourceUrl, title, author:shortText(book.authorName, 250) || "", language:languageCode(book.languageName) || "und",
    connectorId:"webnovel", connectorVersion:version, selectors, discoveryMode:"toc",
    sourceChapterCount:total, expectedCount:chapters.length, chapters, canImport:chapters.length > 0,
    catalogEntries:rows.map(({position,title,available}) => ({position,title,available})),
    hasNavigation:false, indexUrl:null, sampleHtml:"", warnings,
    diagnosis:{code:chapters.length ? "ready" : "access_required", message, method:"webnovel-catalog",
      chapterLinks:chapters.length, contentChars:0, pageTitle:title,
      reader:catalog.reader || "Directo", host:new URL(catalog.url).hostname}
  };
}

async function discover(db, userId, input, fetcher = fetch, options = {}) {
  if (input.authorized !== true) throw new AppError("Confirma que puedes recopilar este contenido antes de continuar.");
  const url = discoveryAddress(input.url);
  enforceSourcePolicy(url);
  const host = new URL(url).hostname;
  const config = await db.prepare("SELECT version,selectors_json FROM fm_connector_versions WHERE user_id=? AND host=? ORDER BY version DESC LIMIT 1").bind(userId, host).first();
  const selectors = validateSelectors(input.selectors ?? (config ? JSON.parse(config.selectors_json) : {}));
  if(options.readingWindow && (!bookRoute(url) || input.continuation || selectors.links)) throw new AppError("Usa el enlace de una obra de WebNovel sin selectores personalizados.");
  const discoveryBudget = options.readingWindow ? 225e3 : hosts.has(host) ? 65e3 : 35e3;
  const deadline = Date.now() + Math.max(1, Math.min(discoveryBudget, options.maxDurationMs ?? discoveryBudget));
  const read = createIndexReader(db, fetcher, deadline, options);
  const continuation = readIndexContinuation(input.continuation, url, selectors);
  if (continuation) return walkIndex(continuation, null, read, deadline, options);
  const route = bookRoute(url);
  let catalogIssue;
  if (route && !(input.selectors && selectors.links)) {
    if(options.foreground && !options.readingWindow)prepareParser();
    try {
      const index = await readWebnovelIndex(route, read, selectors, config?.version || 1);
      if (index) {
        if(index.diagnosis.reader==="Complemento conectado" && typeof options.readingWindow==="string"){
          attachIndex(tabKey(index.sourceUrl),options.readingWindow,index.chapters.map(c=>bookRoute(c.url)?.chapterId).filter(Boolean));
          index.diagnosis.tab=true;
          index.warnings.unshift("Deja abierta la pestaña de WebNovel mientras se guardan los capítulos públicos. Si aparece una verificación, complétala en la pestaña. Si se agota el tiempo, usa «Retomar en WebNovel» en Descargas.");
        }
        if(options.foreground && !options.readingWindow)detachIndex(tabKey(index.sourceUrl));
        return index;
      }
      if(options.readingWindow) throw windowError("La ventana se abrió, pero WebNovel no mostró un índice público reconocible. No se guardó contenido.",422);
      catalogIssue = "WebNovel no publicó un índice reconocible en esta respuesta.";
    } catch (error) {
      if (!(error instanceof AppError) || !["missing", "network", "content_type", "encoding", "page_too_large", "source_error", "access"].includes(error.code)) throw error;
      if(options.readingWindow || error.status===401 || error.status===403)throw error;
      catalogIssue = error.code==="network" ? "No se completó la consulta del catálogo de "+route.url.hostname+". "+error.message : error.message;
    }
  }
  let page;
  try {
    page = await read(url);
  } catch (error) {
    if (catalogIssue && error instanceof AppError && !["aborted","rate_limit"].includes(error.code)) {
      error.message = catalogIssue.includes(error.message) || deadline<=Date.now() ? catalogIssue : catalogIssue + " " + error.message;
      if (error.code === "access" && error.status === 403) {
        error.message += " FanMerge 0.8.20 no pudo leer el catálogo ni la página pública. El registro local indica el lector que se usó.";
      }
    }
    throw error;
  }
  if (route && !sameWebnovelWork(url, page.url)) throw new AppError("La página redirigió fuera de esta obra de WebNovel.", 422, "index_mismatch");
  let extracted = extractDocument(page.html, page.url, selectors);
  let result = toDiscovery(extracted, page.url, config?.version || 1);
  if (catalogIssue) {
    if (!result.canImport) result.diagnosis.message = catalogIssue + " " + result.diagnosis.message;
    else result.warnings.unshift(catalogIssue + " Se usará la navegación disponible en la obra.");
  }
  if (readingSite(page.url)==="cool18" && extracted.diagnosis.code!=="access_required") {
    const plan=forumPlan(extracted.directory,chapterParts(extracted.text,true));
    if (plan) {
      const parts=chapterParts(extracted.text,true);
      const chapters=parts.map(p=>({url:sectionUrl(page.url,p.n),title:p.title})).sort((a,b)=>sectionNumber(a.url)-sectionNumber(b.url));
      chapters.push(...forumPending(plan));
      return {...result,chapters,expectedCount:plan.total,sourceChapterCount:plan.total,canImport:true,hasNavigation:false,discoveryMode:"toc",
        diagnosis:{...result.diagnosis,code:"ready",method:"cool18-post-directory",chapterLinks:chapters.length},
        warnings:[forumDirectoryMessage(plan)]};
    }
    const series=await discoverSeries({page,extracted,result,read,parse:html=>parseHTML(html).document,extract:extractDocument,localLink,deadline,knownThreads:options.knownThreads});
    if (series) return series;
  }
  if (route && catalogIssue && result.canImport && result.discoveryMode === "chain") return result;
  if (result.discoveryMode !== "toc" && result.indexUrl && result.diagnosis?.code !== "access_required" && result.indexUrl !== page.url && isRelatedStoryLink(page.url, result.indexUrl)) {
    try {
      const index2 = await read(result.indexUrl, new URL(page.url).origin);
      if (!isRelatedStoryLink(page.url, index2.url)) throw new AppError("El \xEDndice enlazado redirigi\xF3 a otra historia. Se conserva el enlace original.", 422, "index_mismatch");
      const indexExtracted = extractDocument(index2.html, index2.url, selectors);
      const fromIndex = toDiscovery(indexExtracted, index2.url, config?.version || 1);
      if (fromIndex.canImport && (!result.canImport || fromIndex.discoveryMode === "toc" && fromIndex.chapters.length > result.chapters.length)) {
        if (result.sourceChapterCount && !fromIndex.sourceChapterCount) {
          fromIndex.sourceChapterCount = result.sourceChapterCount;
          fromIndex.expectedCount = Math.max(result.sourceChapterCount, fromIndex.expectedCount || 0);
        }
        if (!fromIndex.sampleHtml && result.sampleHtml) fromIndex.sampleHtml = result.sampleHtml;
        fromIndex.warnings.unshift("Se encontr\xF3 el \xEDndice enlazado desde la p\xE1gina inicial. Revisa que corresponda a esta historia.");
        result = fromIndex;
        extracted = indexExtracted;
      }
    } catch (e) {
      result.warnings.push(e instanceof AppError ? `No se pudo leer el \xEDndice enlazado: ${e.message}` : "No se pudo leer el \xEDndice enlazado. Puedes abrirlo y revisar la fuente.");
    }
  }
  if (result.discoveryMode === "toc" || extracted.links.length > 0 && extracted.tocPages?.length) {
    result.chapters = extracted.links;
    return walkIndex(result, extracted, read, deadline, options);
  }
  return result;
}
function forumPending(plan) {
  const pending=[];
  for (const row of plan.rows) {
    for (let n=row.first;n<=row.last;n++) pending.push({url:row.first===row.last ? row.url : sectionUrl(row.url,n),title:"Capítulo "+n});
  }
  return pending;
}
function forumDirectoryMessage(plan) {
  return `${plan.local.length} capítulos con texto en este hilo. El índice enumera otros ${plan.total-plan.local.length} en ${plan.rows.length} publicaciones. Se comprobarán sus textos al descargarlos.`;
}
async function createRemoteBook(db, userId, input) {
  if (input.authorized !== true) throw new AppError("Confirma que puedes recopilar este contenido.");
  const sourceUrl = chapterUrl2(input.sourceUrl);
  enforceSourcePolicy(sourceUrl);
  const source = new URL(sourceUrl);
  const selectors = validateSelectors(input.selectors);
  if (!Array.isArray(input.chapters) || !input.chapters.length) throw new AppError("No hay cap\xEDtulos que recopilar. Analiza un enlace o importa un archivo.");
  const seen = /* @__PURE__ */ new Set();
  const chapterList = input.chapters.map((value2, index2) => {
    if (!value2 || typeof value2 !== "object") throw new AppError("La lista de cap\xEDtulos no es v\xE1lida.");
    const r = value2;
    const url = chapterUrl2(r.url, sourceUrl);
    if (new URL(url).origin !== source.origin) throw new AppError("Los cap\xEDtulos de una recopilaci\xF3n deben pertenecer al mismo sitio.");
    return { url, title: cleanString(r.title, "Cap\xEDtulo " + (index2 + 1), 500) };
  }).filter((c) => {
    if (seen.has(c.url)) return false;
    seen.add(c.url);
    return true;
  });
  const id2 = newId(), now = nowISO();
  const mode = input.discoveryMode === "toc-partial" || input.pagination?.complete === false ? "toc-partial" : input.discoveryMode === "toc" ? "toc" : "chain";
  const expected = positiveCount(input.expectedCount) || positiveCount(input.sourceChapterCount);
  const connector = input.connectorId === "webnovel" && sameWebnovelWork(sourceUrl, sourceUrl) ? "webnovel" : "generic-html";
  if (connector === "webnovel" && chapterList.some(c => !sameWebnovelWork(sourceUrl, c.url) || !bookRoute(c.url)?.chapterId)) {
    throw new AppError("Hay enlaces que no pertenecen a los capítulos de esta obra de WebNovel.",422,"index_mismatch");
  }
  await db.prepare(`INSERT INTO fm_books (id,user_id,title,author,language,source_url,source_host,status,expected_count,connector_id,connector_version,selectors_json,created_at,updated_at,next_run_at,discovery_mode) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(id2, userId, cleanString(input.title, "Historia sin t\xEDtulo", 500), cleanString(input.author, "", 250), cleanString(input.language, "und", 35), sourceUrl, source.hostname, "paused", expected ? Math.max(expected, chapterList.length) : mode === "toc" ? chapterList.length : null, connector, Number.isInteger(input.connectorVersion) && Number(input.connectorVersion) > 0 ? Number(input.connectorVersion) : 1, JSON.stringify(selectors), now, now, 0, mode).run();
  try {
    await batchStatements(db, chapterList.map((c, i) => db.prepare("INSERT INTO fm_chapters (id,book_id,position,title,url,status,updated_at) VALUES (?,?,?,?,?,?,?)").bind(newId(), id2, i, c.title, c.url, "pending", now)));
    if (mode === "toc-partial" && input.pagination) {
      const cursor = readIndexContinuation(input, sourceUrl, selectors);
      if (cursor) await saveIndexCursor(db, id2, cursor);
    }
  } catch {
    const message = "Se interrumpi\xF3 el guardado de la lista de enlaces. Esta obra est\xE1 incompleta; vuelve a analizar la fuente para recuperar la lista completa.";
    await db.prepare("UPDATE fm_books SET status='attention',last_error=? WHERE id=? AND user_id=?").bind(message, id2, userId).run();
    await addEvent(db, id2, "error", message);
    return requireBook(db, userId, id2);
  }
  await db.prepare("UPDATE fm_books SET status='collecting' WHERE id=? AND user_id=?").bind(id2, userId).run();
  rememberIndex(db, id2);
  await addEvent(db, id2, "created", `${chapterList.length} enlaces preparados. El texto se guardar\xE1 cap\xEDtulo por cap\xEDtulo.`);
  if (readingSite(sourceUrl)==="cool18" && Array.isArray(input.warnings)) {
    for (const warning of input.warnings.slice(0,12)) await addEvent(db,id2,"discovery",cleanString(warning,"",3000));
  }
  return requireBook(db, userId, id2);
}
async function attachForumIndex(db,userId,bookId,input) {
  if (input.authorized!==true) throw new AppError("Confirma la descarga de los capítulos enlazados.");
  const index=input.index;
  const source=normalizePublicUrl(index?.source);
  const address=new URL(source);
  if (readingSite(source)!=="cool18" || !Number.isSafeInteger(index.total) || index.total>9999 ||
      !Array.isArray(index.local) || !index.local.length || index.local.some((n,i)=>n!==i+1) ||
      !Array.isArray(index.rows) || !index.rows.length || index.rows.length>index.total) throw new AppError("Índice de Cool18 no válido.");
  const ids=new Set([address.searchParams.get("tid")]);
  let next=index.local.length+1;
  const rows=index.rows.map(entry=>{
    const url=normalizePublicUrl(entry.url,source), target=new URL(url);
    const tid=target.searchParams.get("tid");
    if (readingSite(url)!=="cool18" || target.origin!==address.origin || target.pathname!==address.pathname || ids.has(tid) ||
        entry.first!==next || !Number.isSafeInteger(entry.last) || entry.last<entry.first || entry.last>index.total) throw new AppError("El índice contiene una dirección o un rango incoherente.");
    ids.add(tid);next=entry.last+1;
    return {url,first:entry.first,last:entry.last};
  });
  if (next!==index.total+1) throw new AppError("El índice de capítulos está incompleto.");
  db.transaction(()=>{
    const book=db.statement("SELECT connector_id,source_url FROM fm_books WHERE id=? AND user_id=?").get(bookId,userId);
    if (!book) throw new AppError("No se encontró la obra.",404,"not_found");
    if (book.connector_id!=="local-import") {
      if (book.source_url===source) return;
      throw new AppError("Este índice corresponde a otra obra.");
    }
    const local=db.statement("SELECT id,title,status FROM fm_chapters WHERE book_id=? ORDER BY position,id").all(bookId);
    if (local.length!==index.local.length || local.some((row,i)=>row.status!=="saved" || threadTitle(row.title).start!==i+1)) throw new AppError("Termina de importar los capítulos locales antes de usar este índice.");
    const now=nowISO();
    for (const [i,row] of local.entries()) db.statement("UPDATE fm_chapters SET url=? WHERE id=? AND book_id=?").run(sectionUrl(source,i+1),row.id,bookId);
    const insert=db.statement("INSERT INTO fm_chapters(id,book_id,position,title,url,status,updated_at) VALUES(?,?,?,?,?,'pending',?)");
    let position=local.length;
    for (const entry of forumPending({rows})) insert.run(newId(),bookId,position++,entry.title,entry.url,now);
    db.statement("UPDATE fm_books SET connector_id='generic-html',source_url=?,source_host=?,discovery_mode='toc',status='collecting',expected_count=?,next_run_at=0,last_error=NULL,updated_at=? WHERE id=? AND user_id=?")
      .run(source,address.hostname,index.total,now,bookId,userId);
  });
  return requireBook(db,userId,bookId);
}
async function importChapters(db, userId, input) {
  if (!Array.isArray(input.chapters) || !input.chapters.length) throw new AppError("El archivo no contiene cap\xEDtulos para importar.");
  const batchId = cleanString(input.batchId, newId(), 150), batchKey = userId + ":" + batchId;
  const completed = await db.prepare("SELECT book_id FROM fm_import_batches WHERE id=? AND user_id=?").bind(batchKey, userId).first();
  if (completed) return requireBook(db, userId, completed.book_id);
  const cleaned = [];
  for (let i = 0; i < input.chapters.length; i++) {
    const v = input.chapters[i];
    if (!v || typeof v !== "object") throw new AppError("Uno de los cap\xEDtulos no es v\xE1lido.");
    const r = v;
    const raw = typeof r.html === "string" ? r.html : typeof r.text === "string" ? r.text.split(/\n\s*\n/).map((s) => "<p>" + escapeHtml(s).replace(/\n/g, "<br>") + "</p>").join("") : "";
    const c = sanitizeHtml(raw);
    if (byteLength(c.html) + byteLength(c.text) > 1500 * 1024) throw new AppError(`\xAB${cleanString(r.title, "Cap\xEDtulo " + (i + 1), 80)}\xBB supera el tama\xF1o de un cap\xEDtulo (1,5 MB). Div\xEDdelo en partes para conservarlo completo.`, 413, "chapter_too_large");
    const title = cleanString(r.title, "Cap\xEDtulo " + (i + 1), 500);
    const empty = !c.text.trim();
    cleaned.push({ title, ...c, hash: await contentHash(c.text), url: "import:" + batchId + ":" + i, status: empty ? "suspect" : "saved", error: empty ? "El cap\xEDtulo importado no contiene texto." : null });
  }
  let book = null;
  let id2 = typeof input.bookId === "string" ? input.bookId : "";
  if (id2) {
    book = await requireBook(db, userId, id2);
    if (book.connectorId !== "local-import") throw new AppError("Solo puedes agregar archivos a una obra importada.");
  } else {
    id2 = "local-" + (await contentHash(userId + "|" + batchId)).slice(0, 28);
    book = await getOwnedBook(db, userId, id2);
    if (!book) {
      const now = nowISO();
      await db.prepare(`INSERT INTO fm_books (id,user_id,title,author,language,source_url,source_host,status,expected_count,connector_id,connector_version,selectors_json,created_at,updated_at,next_run_at,discovery_mode) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).bind(id2, userId, cleanString(input.title, "Obra importada", 500), cleanString(input.author, "", 250), cleanString(input.language, detectLanguage(cleaned.map((x) => x.text).join("").slice(0, 5e3)), 35), "", "archivo local", "paused", null, "local-import", 1, "{}", now, now, 0, "import").run();
    }
  }
  const max = await db.prepare("SELECT MAX(position) position FROM fm_chapters WHERE book_id=?").bind(id2).first();
  const start = typeof max?.position === "number" ? max.position + 1 : 0;
  const hashes = /* @__PURE__ */ new Set();
  const existingHashes = await db.prepare("SELECT hash FROM fm_chapters WHERE book_id=? AND hash IS NOT NULL AND text<>''").bind(id2).all();
  for (const r of existingHashes.results) hashes.add(r.hash);
  const statements = cleaned.map((c, i) => {
    const duplicate = c.text && hashes.has(c.hash);
    if (c.text) hashes.add(c.hash);
    return db.prepare("INSERT OR IGNORE INTO fm_chapters (id,book_id,position,title,url,status,char_count,hash,error,attempts,html,text,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)").bind(newId(), id2, start + i, c.title, c.url, duplicate ? "duplicate" : c.status, [...c.text].length, c.hash, duplicate ? "Este texto coincide con otro cap\xEDtulo; se conserva para revisi\xF3n." : c.error, 0, c.html, c.text, nowISO());
  });
  await batchStatements(db, statements);
  const currentCount = await db.prepare("SELECT COUNT(*) n FROM fm_chapters WHERE book_id=?").bind(id2).first();
  const count = currentCount?.n || 0;
  const requestedTotal = Number.isSafeInteger(input.expectedCount) && Number(input.expectedCount) > 0 ? Number(input.expectedCount) : 0;
  const expected = Math.max(count, book?.expectedCount || 0, requestedTotal);
  const partial = count < expected;
  await db.batch([db.prepare("INSERT OR IGNORE INTO fm_import_batches (id,user_id,book_id,created_at) VALUES (?,?,?,?)").bind(batchKey, userId, id2, nowISO()), db.prepare("UPDATE fm_books SET expected_count=?,status=CASE WHEN ? THEN 'paused' WHEN EXISTS (SELECT 1 FROM fm_chapters WHERE book_id=? AND status IN ('suspect','duplicate','error')) THEN 'attention' ELSE 'ready' END,updated_at=?,last_error=? WHERE id=? AND user_id=?").bind(expected, partial ? 1 : 0, id2, nowISO(), partial ? `Importaci\xF3n parcial: ${count} de ${expected} cap\xEDtulos recibidos. Contin\xFAa la importaci\xF3n del archivo para completarla.` : null, id2, userId)]);
  await addEvent(db, id2, "import", `${cleaned.length} cap\xEDtulos procesados del archivo. El texto original se conserva sin traducir.`);
  return requireBook(db, userId, id2);
}
async function setBookProgress(db, userId, id2) {
  const book = await requireBook(db, userId, id2);
  if (book.status !== "collecting") return book;
  if (book.pendingCount === 0) {
    const retry = await db.prepare("SELECT COUNT(*) n FROM fm_chapters WHERE book_id=? AND status='error' AND attempts<3").bind(id2).first();
    if (!retry?.n) {
      const count = book.savedCount + book.suspectCount + book.duplicateCount + book.failedCount;
      const partialIndex = book.discoveryMode === "toc-partial";
      const missing = book.expectedCount !== null && count < book.expectedCount;
      const message = partialIndex ? "El \xEDndice sigue incompleto. Usa Buscar nuevos cap\xEDtulos para continuar desde la p\xE1gina pendiente." : missing ? `Faltan ${book.expectedCount - count} cap\xEDtulos respecto al total informado. La navegaci\xF3n termin\xF3 antes de alcanzar ese total; revisa la fuente o busca nuevos cap\xEDtulos.` : null;
      await db.prepare("UPDATE fm_books SET status=?,updated_at=?,last_error=CASE WHEN ? THEN ? ELSE last_error END WHERE id=? AND user_id=? AND status=?").bind(partialIndex || missing || book.failedCount || book.suspectCount || book.duplicateCount ? "attention" : "ready", nowISO(), message ? 1 : 0, message, id2, userId, "collecting").run();
    }
  }
  return requireBook(db, userId, id2);
}
var TickDeferred = class extends Error {
  constructor(nextRunAt = 0) {
    super("The next request belongs to a later tick.");
    this.nextRunAt = nextRunAt;
  }
};
// Only for the local reader, after tabDocument, HTTP checks, and route validation.
// The tab already supplied plain text. Construct the same <p> elements using
// escaping, never site markup. Ambiguous cases continue through the full parser.
function plainTabChapter(page, book) {
  const data=page.plain;
  if(!data || book.discoveryMode!=="toc" || Object.values(book.selectors||{}).some(Boolean))return null;
  const route=bookRoute(page.url);
  if(!route || data.book!==route.bookId || data.chapter!==route.chapterId)return null;
  const title=shortText(data.name,500);
  if(!title || data.paragraphs.length>4000 || page.html.length>300000)return null;
  const raw=data.paragraphs.join("\n");
  if(/[\u0000-\u0008\u000b-\u001f\u007f]/.test(raw))return null;
  const text=raw.replace(/\u00a0/g," ").replace(/[ \t]+\n/g,"\n").replace(/\n{3,}/g,"\n\n").trim();
  const charCount=/[\ud800-\udbff]/.test(text)?[...text].length:text.length;
  // The full parser applies extra diagnostics to short pages, including access prompts.
  if(charCount<160)return null;
  const html=data.escaped.join("");
  return {title,text,html,charCount,connectorId:"webnovel",diagnosis:{code:"ready"}};
}
async function tickBook(db, userId, id2, fetcher = fetch, options = {}) {
  let book = await requireBook(db, userId, id2);
  const policy = downloadPolicy(options), startedAt = Date.now(), deadline = startedAt + policy.maxDurationMs;
  const webnovelBook=book.connectorId==="webnovel" && !!bookRoute(book.sourceUrl);
  // Only a user-opened reader may wait for a manual check. Background
  // discovery, update scans and direct HTTP retain their normal budgets.
  const interactive=webnovelBook && !!options.verification && !!tabBook(tabKey(book.sourceUrl));
  if(webnovelBook && (interactive || options.webnovelInterval))policy.concurrency=1;
  const micro=interactive && options.background && book.discoveryMode==="toc" &&
    supportsLeases(tabBook(tabKey(book.sourceUrl))) && !!options.remoteQueue;
  if(micro)policy.batchSize=Math.min(3,policy.batchSize);
  const expires=startedAt+(micro?120000:interactive?280000:60000);

  if (policy.signal?.aborted || book.connectorId === "local-import" || book.status !== "collecting" || book.nextRunAt > startedAt) return { book, processed: 0 };
  const token = newId();
  const claim = await db.prepare("UPDATE fm_books SET lease_token=?,lease_until=? WHERE id=? AND user_id=? AND lease_until<=? AND status='collecting' AND next_run_at<=?").bind(token, expires, id2, userId, startedAt, startedAt).run();
  if (!claim.meta.changes) return { book, processed: 0 };
  if(webnovelBook && !interactive)prepareParser();
  let processed = 0, scheduled = 0, halted = false, deferredUntil = 0, fatalError;
  const active = /* @__PURE__ */ new Set();
  let commitTail = Promise.resolve();
  const commit = (work) => {
    const result = commitTail.then(work);
    commitTail = result.catch(() => {
    });
    return result;
  };
  const lease = () => db.prepare("SELECT status,lease_token,lease_until,next_run_at FROM fm_books WHERE id=? AND user_id=?").bind(id2, userId).first();
  const owned = (state) => !!state && state.lease_token === token && state.lease_until > Date.now();
  const latestStart = deadline - Math.min(1e3, Math.max(1, Math.floor(policy.maxDurationMs / 20)));
  const cooldown = async (url, retryAfter) => {
    halted = true;
    const until = Math.min(Number.MAX_SAFE_INTEGER, Date.now() + retryAfter * 1e3);
    deferredUntil = Math.max(deferredUntil, until);
    await db.prepare("INSERT INTO fm_host_schedule (host,next_allowed_at) VALUES (?,?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=MAX(fm_host_schedule.next_allowed_at,excluded.next_allowed_at)").bind(new URL(url).hostname, until).run();
  };
  const gate = async (url, crawlDelayMs) => {
    const host = new URL(url).hostname;
    for (; ; ) {
      // A different book or a settings change can slow this host while waiting.
      const pace=webnovelBook && hosts.has(host) && options.webnovelInterval
        ? options.webnovelInterval(host) : policy.minIntervalMs;
      const interval=Math.max(pace,crawlDelayMs);
      const now = Date.now(), state = await lease();
      if (halted || policy.signal?.aborted || !owned(state) || state.status !== "collecting") throw new TickDeferred();
      if (state.next_run_at > now) throw new TickDeferred(state.next_run_at);
      if (now >= latestStart) throw new TickDeferred();
      if(webnovelBook && options.pressure?.next>now){
        const next=options.pressure.next;
        if(next>=latestStart)throw new TickDeferred(next);
        await waitForDownload(next-now,policy.signal);
        continue;
      }
      const reservation = await db.prepare("INSERT INTO fm_host_schedule (host,next_allowed_at) SELECT ?,? WHERE EXISTS (SELECT 1 FROM fm_books WHERE id=? AND user_id=? AND lease_token=? AND lease_until>? AND status='collecting' AND next_run_at<=?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=excluded.next_allowed_at WHERE fm_host_schedule.next_allowed_at<=?").bind(host, Math.min(Number.MAX_SAFE_INTEGER, now + interval), id2, userId, token, now, now, now).run();
      if (reservation.meta.changes) return interval;
      const hostState = await db.prepare("SELECT next_allowed_at FROM fm_host_schedule WHERE host=?").bind(host).first();
      const due = hostState?.next_allowed_at || now;
      if (policy.batchSize === 1 || due >= latestStart) throw new TickDeferred(due);
      await waitForDownload(due - Date.now(), policy.signal);
    }
  };
  const restore = async (chapter) => {
    await db.prepare("UPDATE fm_chapters SET status=?,attempts=?,updated_at=? WHERE id=? AND book_id=? AND status='fetching' AND EXISTS (SELECT 1 FROM fm_books WHERE id=? AND user_id=? AND lease_token=?)").bind(chapter.status, chapter.attempts - 1, nowISO(), chapter.id, id2, id2, userId, token).run();
  };
  const processChapter = async (chapter, queueSelectMs, pendingAgeMs, entry) => {
    // The next job may wait for its network permit while this one's payload
    // is in transit to loopback. Do not count this pipeline depth as UI wait.
    let unlock;
    if(webnovelBook && options.remoteQueue){
      unlock=await options.remoteQueue.acquire();
      if(halted || policy.signal?.aborted){
        unlock();
        return restore(chapter);
      }
    }
    const remoteDone=timing=>{
      if(!unlock)return;
      const ms=timing?.headers+timing?.body;
      if(Number.isFinite(ms)){
        options.pressure.observe(ms,options.baseInterval);
        const now=Date.now();
        const started=Number.isSafeInteger(timing.startedAt) && Math.abs(now-timing.startedAt)<60000 ?
          Math.min(timing.startedAt,now) : now-Math.ceil(ms);
        const due=started+Math.max(effectiveMs,300);
        options.pressure.next=Math.max(options.pressure.next,due);
      }
      unlock();
      unlock=undefined;
    };
    const metrics = { chapter: chapter.id, queueSelectMs, pendingAgeMs, gateMs: 0, fetchOtherMs: null, parseMs: null, writeQueueMs: null, writeGroupMs: null, outcome: "incomplete" };
    const startedChapter=performance.now();
    if(webnovelBook)options.beginWebnovel?.(id2,startedChapter);
    let manualCheck=false, effectiveMs=0, sourceMs=0, usedBackground=false, readingParts=null;
    const measuredGate = async (...args) => {
      const start = performance.now();
      try {
        effectiveMs=await gate(...args);
        sourceMs=Math.max(sourceMs,args[1]||0);
      }
      finally { metrics.gateMs += performance.now() - start; }
    };
    try {
      let page, extracted;
      const start = performance.now();
      try {
        const target = bookRoute(chapter.url);
        const webnovel = target?.chapterId && sameWebnovelWork(book.sourceUrl, chapter.url);
        const requestUrl = webnovel ? (interactive ? discoveryAddress(chapter.url) : directWebnovelAddress(chapter.url)) : chapter.url;
        const expectedOrigin = new URL(webnovel ? requestUrl : book.sourceUrl).origin;
        const canWait=webnovel && interactive;
        const onVerification=canWait ? ()=>{
          manualCheck=true;
          options.verification(id2,book.title,chapter.title,new URL(requestUrl).hostname);
        } : undefined;
        if(entry && onVerification)onVerification.entry={...entry,release:remoteDone};
        if(onVerification)onVerification.reserve=seconds=>cooldown(requestUrl,seconds);
        try{
          page = await fetchHtml(requestUrl, fetcher, {expectedOrigin,
            deadline:canWait ? Date.now()+235e3 : deadline, onVerification,
            signal:policy.signal, beforeRequest:measuredGate, onRateLimit:cooldown});
          usedBackground=page.plain?.background===true;
          const perf=page.plain?.timing;
          remoteDone(perf);
          if(usedBackground && perf && [perf.headers,perf.body,perf.extract].every(v=>Number.isFinite(v)&&v>=0&&v<=240000)){
            readingParts={headers:perf.headers,body:perf.body,extract:perf.extract};
          }
        }finally{ if(canWait)options.verification(id2); }
        if (target?.chapterId && (!sameWebnovelWork(chapter.url, page.url) || bookRoute(page.url)?.chapterId !== target.chapterId)) {
          throw new AppError("WebNovel redirigió a una página distinta del capítulo solicitado.", 422, "extraction");
        }
      } finally { metrics.fetchOtherMs = performance.now() - start - metrics.gateMs; }
      const parseStart = performance.now();
      try { extracted = (interactive && plainTabChapter(page,book)) || await parseChapterAsync(page.html, page.url, book.selectors, book.discoveryMode !== "chain", readingSite(chapter.url)==="cool18" ? sectionNumber(chapter.url) : null); }
      finally { metrics.parseMs = performance.now() - parseStart; }
      if (extracted.diagnosis?.code === "access_required") throw new AppError(extracted.diagnosis.message, 403, "access");
      if (!extracted.html || !extracted.text) throw new AppError("No se encontr\xF3 el cuerpo del cap\xEDtulo. Revisa los selectores; no se guard\xF3 una p\xE1gina vac\xEDa.", 422, "extraction");
      if (byteLength(extracted.html) + byteLength(extracted.text) > 1500 * 1024) throw new AppError("Este cap\xEDtulo supera el tama\xF1o de almacenamiento por unidad. Importa el contenido dividido en partes.", 413, "chapter_too_large");
      const hash = await contentHash(extracted.text);
      const enqueued = performance.now();
      await commit(async () => {
        const writing = performance.now();
        metrics.writeQueueMs = writing - enqueued;
        try {
          db.transaction(() => {
            if (!owned(db.statement("SELECT lease_token,lease_until FROM fm_books WHERE id=? AND user_id=?").get(id2,userId))) return;
            const announced = positiveCount(extracted.sourceChapterCount);
            if (announced && !(book.connectorId === "webnovel" && book.discoveryMode === "toc")) db.statement("UPDATE fm_books SET expected_count=MAX(COALESCE(expected_count,0),?),connector_id=? WHERE id=? AND user_id=? AND lease_token=?").run(announced, extracted.connectorId || book.connectorId, id2, userId, token);
            const duplicate = db.statement("SELECT id FROM fm_chapters WHERE book_id=? AND hash=? AND id<>? LIMIT 1").get(id2, hash, chapter.id);
            const suspect = extracted.charCount < 80, status = duplicate ? "duplicate" : suspect ? "suspect" : "saved";
            const issue = duplicate ? "El texto coincide con otro cap\xEDtulo. Se conserva para revisi\xF3n." : suspect ? "El texto es corto. Comprueba que sea el cap\xEDtulo completo." : null;
            let canonical = chapterUrl2(page.url);
            if (readingSite(chapter.url) === "cool18") canonical = sectionUrl(page.url, sectionNumber(chapter.url));
            if (sameWebnovelWork(chapter.url, page.url)) canonical = chapterUrl2(chapter.url);
            if (canonical !== chapter.url) db.statement("UPDATE fm_chapters SET url=? WHERE id=? AND book_id=? AND NOT EXISTS (SELECT 1 FROM fm_chapters WHERE book_id=? AND url=? AND id<>?)").run(canonical, chapter.id, id2, id2, canonical, chapter.id);
            const saved = db.statement("UPDATE fm_chapters SET title=?,status=?,char_count=?,hash=?,error=?,html=?,text=?,updated_at=? WHERE id=? AND book_id=? AND EXISTS (SELECT 1 FROM fm_books WHERE id=? AND user_id=? AND lease_token=? AND lease_until>?)").run(extracted.title || chapter.title, status, extracted.charCount, hash, issue, extracted.html, extracted.text, nowISO(), chapter.id, id2, id2, userId, token, Date.now());
            if (!saved.changes) return;
            processed++;
            db.statement("UPDATE fm_books SET last_error=CASE WHEN status='collecting' AND next_run_at<=? THEN NULL ELSE last_error END,updated_at=? WHERE id=? AND user_id=? AND lease_token=?").run(Date.now(), nowISO(), id2, userId, token);
            if (book.discoveryMode === "chain" && duplicate) {
              halted = true;
              db.statement("UPDATE fm_books SET status='attention',last_error=? WHERE id=? AND user_id=? AND lease_token=? AND status='collecting'").run("Se detect\xF3 texto repetido al seguir la navegaci\xF3n. La recopilaci\xF3n se detuvo para evitar una secuencia interminable; revisa los selectores.", id2, userId, token);
            } else if (book.discoveryMode === "chain") {
              const additions = [[extracted.previous, chapter.position - 1, "Cap\xEDtulo anterior"], [extracted.next, chapter.position + 1, "Cap\xEDtulo siguiente"]];
              for (const [url, position, title] of additions) if (url) db.statement("INSERT OR IGNORE INTO fm_chapters (id,book_id,position,title,url,status,updated_at) VALUES (?,?,?,?,?,?,?)").run(newId(), id2, position, title, chapterUrl2(url), "pending", nowISO());
            }
            if (issue) db.statement("INSERT INTO fm_events(id,book_id,kind,message,created_at) VALUES(?,?,?,?,?)").run(newId(),id2,status,issue,nowISO());
            metrics.outcome = status;
          });
        } finally { metrics.writeGroupMs = performance.now() - writing; }
      });
      if(webnovelBook && metrics.outcome==="saved")
        options.committedWebnovel?.(id2,performance.now(),manualCheck);
    } catch (e) {
      halted = true;
      if (e instanceof TickDeferred || e instanceof AppError && e.code === "aborted") {
        if (e instanceof TickDeferred) deferredUntil = Math.max(deferredUntil, e.nextRunAt);
        await restore(chapter);
        return;
      }
      const error = e instanceof AppError ? e : new AppError("No se pudo completar el cap\xEDtulo. El resto de la biblioteca sigue disponible.", 500, "processing");
      if(webnovelBook && !error.readerFailure && ["rate_limit","access_challenge","access"].includes(error.code))
        options.slowDown?.(interactive ? book.sourceHost : "m.webnovel.com",error.code);
      if (error.code === "rate_limit") {
        await cooldown(webnovelBook&&!interactive ? directWebnovelAddress(chapter.url):chapter.url, error.retryAfter || 60);
        await restore(chapter);
        await addEvent(db, id2, "rate_limit", error.message);
        return;
      }
      await commit(async () => {
        if (!owned(await lease())) return;
        const isolated = readingSite(chapter.url)==="cool18" && book.discoveryMode==="toc" && error.code==="access" && error.status===403;
        const isAccess = !isolated && ["source_policy", "robots", "access", "access_challenge", "cross_origin"].includes(error.code);
        const repair = ["extraction", "encoding", "chapter_too_large", "content_type"].includes(error.code), missing = error.code === "missing";
        await db.prepare("UPDATE fm_chapters SET status='error',error=?,attempts=CASE WHEN ? THEN 3 ELSE attempts END,updated_at=? WHERE id=? AND book_id=?").bind(error.message, isolated || missing || repair ? 1 : 0, nowISO(), chapter.id, id2).run();
        const delay2 = (isolated || repair || missing) && book.discoveryMode !== "chain" ? 0 : error.retryAfter || Math.min(300, 10 * Math.pow(2, chapter.attempts));
        const newStatus = isAccess ? "paused" : repair && book.discoveryMode === "chain" ? "attention" : "collecting";
        await db.prepare("UPDATE fm_books SET status=?,last_error=?,next_run_at=MAX(next_run_at,?),updated_at=? WHERE id=? AND user_id=? AND lease_token=? AND (status='collecting' OR (status='attention' AND ?='paused'))").bind(newStatus, error.message, Date.now() + delay2 * 1e3, nowISO(), id2, userId, token, newStatus).run();
        await addEvent(db, id2, "error", error.message);
      });
    } finally {
      remoteDone();
      if(webnovelBook && !manualCheck && metrics.outcome==="saved" && options.reportWebnovel){
        const read=Math.max(0,metrics.fetchOtherMs||0);
        options.reportWebnovel({host:interactive?book.sourceHost:"m.webnovel.com",reader:usedBackground?"segundo plano":interactive?"complemento":"directo",
          effectiveMs,sourceMs,wait:metrics.gateMs,read,readingParts,
          save:Math.max(0,performance.now()-startedChapter-read-metrics.gateMs),bookId:id2});
      }
      if (process.env.FANMERGE_TIMINGS === "1") await log(JSON.stringify({ type: "chapter_timing", ...metrics })).catch(() => {});
    }
  };
  try {
    await db.prepare("UPDATE fm_chapters SET status='pending' WHERE book_id=? AND status='fetching'").bind(id2).run();
    if(micro){
      // Reserve a contiguous run in one short write transaction. A crash,
      // cancellation or end of lease restores every unfinished row.
      const start=performance.now();
      const rows=db.transaction(()=>{
        const owner=db.statement("SELECT status,lease_token,lease_until FROM fm_books WHERE id=? AND user_id=?").get(id2,userId);
        if(!owned(owner)||owner.status!=="collecting")return [];
        const found=db.statement("SELECT id,book_id,position,title,url,status,attempts,updated_at FROM fm_chapters WHERE book_id=? AND (status='pending' OR (status='error' AND attempts<3)) ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END,position,id LIMIT ?").all(id2,policy.batchSize);
        const output=[];
        for(const row of found){
          if(output.length && row.position!==output.at(-1).position+1)break;
          const changed=db.statement("UPDATE fm_chapters SET status='fetching',attempts=attempts+1,updated_at=? WHERE book_id=? AND id=? AND status=?").run(nowISO(),id2,row.id,row.status);
          if(!changed.changes)break;
          output.push(row);
        }
        return output;
      });
      const cost=performance.now()-start;
      const plan={id:newId(),work:id2,until:expires,urls:rows.map(r=>discoveryAddress(r.url))};
      scheduled=policy.batchSize;
      const jobs=rows.map((row,index)=>{
        const chapter=mapChapter(row,true);
        chapter.attempts++;
        return processChapter(chapter,cost/rows.length,Date.now()-Date.parse(row.updated_at),{plan,index})
          .catch(error=>{fatalError??=error;halted=true;});
      });
      await Promise.all(jobs);
    }
    while (!halted && !policy.signal?.aborted && scheduled < policy.batchSize && Date.now() < latestStart) {
      if (active.size >= policy.concurrency) {
        await Promise.race(active);
        continue;
      }
      const state = await lease();
      if (!owned(state) || state.status !== "collecting" || state.next_run_at > Date.now()) break;
      const selectStart = performance.now();
      const row = await db.prepare("SELECT id,book_id,position,title,url,status,attempts,updated_at FROM fm_chapters WHERE book_id=? AND (status='pending' OR (status='error' AND attempts<3)) ORDER BY CASE status WHEN 'pending' THEN 0 ELSE 1 END,position,id LIMIT 1").bind(id2).first();
      if (!row) {
        if (active.size) {
          await Promise.race(active);
          continue;
        }
        break;
      }
      const chapter = mapChapter(row, true);
      const selected = await db.prepare("UPDATE fm_chapters SET status='fetching',attempts=attempts+1,updated_at=? WHERE id=? AND book_id=? AND (status='pending' OR (status='error' AND attempts<3)) AND EXISTS (SELECT 1 FROM fm_books WHERE id=? AND user_id=? AND lease_token=? AND lease_until>? AND status='collecting')").bind(nowISO(), chapter.id, id2, id2, userId, token, Date.now()).run();
      if (!selected.meta.changes) break;
      chapter.attempts++;
      scheduled++;
      const pendingSince = Date.parse(row.updated_at);
      const task = processChapter(chapter, performance.now() - selectStart, Number.isFinite(pendingSince) ? Date.now() - pendingSince : null).catch((error) => {
        fatalError ??= error;
        halted = true;
      }).finally(() => active.delete(task));
      active.add(task);
    }
    await Promise.all(active);
    if (fatalError) throw fatalError;
    const host = await db.prepare("SELECT next_allowed_at FROM fm_host_schedule WHERE host=?").bind(webnovelBook&&!interactive?"m.webnovel.com":book.sourceHost).first();
    await db.prepare("UPDATE fm_books SET next_run_at=MAX(next_run_at,?) WHERE id=? AND user_id=? AND lease_token=? AND status='collecting'").bind(Math.max(deferredUntil, host?.next_allowed_at || 0), id2, userId, token).run();
    book = await setBookProgress(db, userId, id2);
    return { book, processed };
  } finally {
    halted = true;
    await Promise.allSettled(active);
    if(micro && (fatalError || policy.signal?.aborted || deferredUntil>Date.now()+10000 ||
        book.status!=="collecting" || book.nextRunAt>Date.now()+10000))
      stopWatch(tabBook(tabKey(book.sourceUrl)),id2);
    if(micro)db.statement("UPDATE fm_chapters SET status='pending',attempts=MAX(0,attempts-1) WHERE book_id=? AND status='fetching' AND EXISTS(SELECT 1 FROM fm_books WHERE id=? AND lease_token=?)").run(id2,id2,token);
    await db.prepare("UPDATE fm_books SET lease_token=NULL,lease_until=0 WHERE id=? AND user_id=? AND lease_token=?").bind(id2, userId, token).run();
  }
}
async function saveSelectors(db, userId, id2, input) {
  const book = await requireBook(db, userId, id2);
  if (book.connectorId === "local-import") throw new AppError("Los archivos importados no usan selectores de p\xE1ginas.");
  const selectors = validateSelectors(input.selectors);
  const last = await db.prepare("SELECT MAX(version) version FROM fm_connector_versions WHERE user_id=? AND host=?").bind(userId, book.sourceHost).first();
  const version = Math.max(book.connectorVersion, last?.version || 0) + 1;
  const initial = await db.prepare("SELECT id FROM fm_connector_versions WHERE user_id=? AND host=? AND version=?").bind(userId, book.sourceHost, book.connectorVersion).first();
  if (!initial) await db.prepare("INSERT OR IGNORE INTO fm_connector_versions (id,user_id,host,version,selectors_json,created_at) VALUES (?,?,?,?,?,?)").bind(newId(), userId, book.sourceHost, book.connectorVersion, JSON.stringify(book.selectors), nowISO()).run();
  await db.batch([db.prepare("INSERT INTO fm_connector_versions (id,user_id,host,version,selectors_json,created_at) VALUES (?,?,?,?,?,?)").bind(newId(), userId, book.sourceHost, version, JSON.stringify(selectors), nowISO()), db.prepare("UPDATE fm_books SET selectors_json=?,connector_version=?,status='paused',last_error=NULL,next_run_at=0,updated_at=? WHERE id=? AND user_id=?").bind(JSON.stringify(selectors), version, nowISO(), id2, userId), db.prepare("UPDATE fm_chapters SET status='pending',attempts=0,error=NULL WHERE book_id=? AND status='error'").bind(id2)]);
  await addEvent(db, id2, "connector", `Reglas guardadas como versi\xF3n ${version}. Los cap\xEDtulos ya guardados se mantienen; reanuda para aplicar a los pendientes.`);
  return requireBook(db, userId, id2);
}
async function bookAction(db, userId, id2, input, fetcher = fetch, options = {}) {
  const book = await requireBook(db, userId, id2);
  const action = input.action;
  if (action === "pause") {
    await db.prepare("UPDATE fm_books SET status='paused',updated_at=? WHERE id=? AND user_id=?").bind(nowISO(), id2, userId).run();
    await addEvent(db, id2, "paused", "Recopilaci\xF3n pausada. Un cap\xEDtulo ya en curso puede terminar de guardarse.");
  } else if (action === "resume" || action === "retry") {
    if (book.connectorId === "local-import") return book;
    if (action === "retry") await db.prepare("UPDATE fm_chapters SET status='pending',attempts=0,error=NULL WHERE book_id=? AND status='error'").bind(id2).run();
    await db.prepare("UPDATE fm_books SET status='collecting',last_error=NULL,updated_at=? WHERE id=? AND user_id=?").bind(nowISO(), id2, userId).run();
    await addEvent(db, id2, "resumed", "Recopilaci\xF3n reanudada desde los cap\xEDtulos pendientes.");
  } else if (action === "checkUpdates" || action === "scanUpdates") {
    const preview = action === "scanUpdates";
    if (book.connectorId === "local-import") throw new AppError("Los archivos locales se actualizan importando nuevos cap\xEDtulos.");
    const knownThreads=readingSite(book.sourceUrl)==="cool18" ? new Set(db.statement("SELECT url FROM fm_chapters WHERE book_id=? AND status IN ('saved','suspect','duplicate')").all(id2).map(row=>new URL(row.url).searchParams.get("tid"))) : undefined;
    const tail = book.discoveryMode === "chain" ? await db.prepare("SELECT url,position FROM fm_chapters WHERE book_id=? AND status IN ('saved','suspect','duplicate') ORDER BY position DESC,id DESC LIMIT 1").bind(id2).first() : null;
    let index2 = null;
    let pageUrl = book.sourceUrl;
    let previous = null, next = null, announced = null, connector = book.connectorId;
    if (book.discoveryMode === "chain" && (bookRoute(book.sourceUrl) || readingSite(book.sourceUrl)==="cool18")) {
      const candidate = await discover(db,userId,{url:book.sourceUrl,selectors:book.selectors,authorized:true},fetcher,{...options,knownThreads});
      if (candidate.discoveryMode === "toc" && !candidate.canImport) throw new AppError(candidate.diagnosis.message, 403, "access");
      if (candidate.discoveryMode === "toc") index2 = candidate;
    }
    if (index2) {
      pageUrl = index2.sourceUrl;
      announced = positiveCount(index2.diagnosis?.method === "webnovel-catalog" ? index2.expectedCount : index2.sourceChapterCount);
      connector = index2.connectorId;
    } else if (book.discoveryMode === "chain") {
      const read = createIndexReader(db, fetcher, Date.now() + 35e3, options);
      const page = await read(tail?.url || book.sourceUrl, new URL(book.sourceUrl).origin);
      const extracted = extractDocument(page.html, page.url, book.selectors);
      if (extracted.diagnosis?.code === "access_required") throw new AppError(extracted.diagnosis.message, 403, "access");
      pageUrl = page.url;
      previous = extracted.previous;
      next = extracted.next;
      announced = positiveCount(extracted.sourceChapterCount);
      connector = extracted.connectorId || connector;
    } else {
      const continuation = book.discoveryMode === "toc-partial" ? await loadIndexCursor(db, id2) : null;
      index2 = await discover(db, userId, { url: continuation?.sourceUrl || book.sourceUrl, selectors: book.selectors, authorized: true, ...continuation ? { continuation } : {} }, fetcher,{...options,knownThreads});
      if (!index2.canImport || !index2.discoveryMode.startsWith("toc")) throw new AppError(index2.diagnosis?.message || "No se pudo reconocer el \xEDndice. Los cap\xEDtulos anteriores se conservan.", 422, "index_empty");
      pageUrl = index2.sourceUrl;
      announced = positiveCount(index2.diagnosis?.method === "webnovel-catalog" ? index2.expectedCount : index2.sourceChapterCount);
      connector = index2.connectorId;
    }
    const partialIndex = index2?.pagination?.complete === false;
    const rows = await db.prepare("SELECT id,url,position FROM fm_chapters WHERE book_id=? ORDER BY position,id").bind(id2).all();
    if (index2?.diagnosis?.method==="cool18-series") {
      // Preserve previously collected complete posts. Adding slices of that post again would duplicate the text.
      const combined = new Set(rows.results.filter(row=>!sectionNumber(row.url)).map(row=>row.url));
      const used = new Set();
      index2.chapters=index2.chapters.flatMap(entry=>{
        const base=sectionUrl(entry.url,null);
        if (!sectionNumber(entry.url) || !combined.has(base)) return [entry];
        if (used.has(base)) return [];
        used.add(base);
        return [{url:base,title:entry.title}];
      });
      if (!preview) for (const warning of index2.warnings) await addEvent(db,id2,"discovery",warning);
    }
    // Old libraries may store the same chapter under a localized or desktop link.
    if (index2?.diagnosis?.method === "webnovel-catalog") {
      const stored = new Map();
      for (const row of rows.results) {
        const route = bookRoute(row.url);
        if (route?.chapterId && sameWebnovelWork(book.sourceUrl, row.url)) stored.set(route.chapterId, row.url);
      }
      for (const chapter of index2.chapters) {
        const chapterId = bookRoute(chapter.url).chapterId;
        chapter.url = stored.get(chapterId) || chapter.url;
      }
    }
    const known = new Set(rows.results.map((row) => chapterUrl2(row.url)));
    const exact = new Set(rows.results.map((row) => row.url));
    if (!preview) for (const row of rows.results) {
      const canonical = chapterUrl2(row.url);
      if (canonical !== row.url && !exact.has(canonical)) {
        await db.prepare("UPDATE fm_chapters SET url=? WHERE id=? AND book_id=?").bind(canonical, row.id, id2).run();
        exact.add(canonical);
      }
    }
    let position = rows.results.reduce((max, row) => Math.max(max, row.position), -1) + 1;
    const seedPosition = tail?.position ?? rows.results.find((row) => chapterUrl2(row.url) === chapterUrl2(pageUrl))?.position ?? 0;
    const found = !index2 && book.discoveryMode === "chain" ? [{ url: previous, title: "Cap\xEDtulo anterior", position: seedPosition - 1 }, { url: next, title: "Cap\xEDtulo siguiente", position: seedPosition + 1 }].filter((entry) => !!entry.url) : index2.chapters.map((entry) => ({ ...entry, position: position++ }));
    if (options.signal?.aborted) throw options.signal.reason;
    if (preview) {
      // Reuse the downloader's work/URL matching without inserting any pending chapters.
      let count=0, firstTitle="";
      for (const chapter of found) {
        const url=chapterUrl2(chapter.url);
        if (known.has(url)) continue;
        known.add(url);
        if (!count) firstTitle=String(chapter.title || "").slice(0,180);
        count++;
      }
      return {count,firstTitle,partial:partialIndex,version:book.updatedAt};
    }
    let added = 0;
    const additions = [];
    for (const entry of found) {
      const url = chapterUrl2(entry.url);
      if (known.has(url)) continue;
      additions.push(db.prepare("INSERT OR IGNORE INTO fm_chapters (id,book_id,position,title,url,status,updated_at) VALUES (?,?,?,?,?,?,?)").bind(newId(), id2, entry.position, entry.title, url, "pending", nowISO()));
      known.add(url);
    }
    for (let offset = 0; offset < additions.length; offset += 60) {
      const saved = await db.batch(additions.slice(offset, offset + 60));
      added += saved.reduce((n, result) => n + (result.meta.changes || 0), 0);
    }
    if (index2 && !partialIndex) {
      const existing = rows.results.map((row) => ({ ...row, url: chapterUrl2(row.url) }));
      const ordered = reconcileChapterOrder(existing, index2.chapters.map((chapter) => ({ url: chapterUrl2(chapter.url) })));
      const prior = new Map(existing.map((chapter) => [chapter.url, chapter.position]));
      await batchStatements(db, ordered.flatMap((url, position2) => prior.get(url) === position2 ? [] : [db.prepare("UPDATE fm_chapters SET position=? WHERE book_id=? AND url=?").bind(position2, id2, url)]));
    }
    if (index2 && partialIndex) await saveIndexCursor(db, id2, index2);
    const refreshedCatalog = index2?.diagnosis?.method === "webnovel-catalog";
    let expected = book.expectedCount;
    if (refreshedCatalog) expected = known.size;
    else if (announced || index2 && !partialIndex) expected = Math.max(announced || 0, book.expectedCount || 0, known.size);
    const missing = expected !== null && known.size < expected && book.pendingCount + added === 0;
    const resolved = refreshedCatalog || book.discoveryMode === "toc-partial" && index2 && !partialIndex;
    const status = added ? "collecting" : (partialIndex || missing) && book.status === "ready" ? "attention" : resolved && book.status === "attention" && !book.pendingCount && !book.failedCount && !book.suspectCount && !book.duplicateCount && !missing ? "ready" : book.status;
    const message = partialIndex ? `El \xEDndice sigue incompleto. ${index2?.pagination?.reason || "Quedan p\xE1ginas por revisar."} Usa Buscar nuevos cap\xEDtulos para continuar.` : missing ? `La fuente informa de ${expected} cap\xEDtulos, pero se han localizado ${known.size}. La navegaci\xF3n disponible no permite confirmar los restantes.` : added || resolved ? null : book.lastError;
    await db.prepare("UPDATE fm_books SET status=?,expected_count=?,connector_id=?,discovery_mode=?,last_error=?,next_run_at=?,updated_at=? WHERE id=? AND user_id=?").bind(status, expected, connector === "webnovel" ? "webnovel" : book.connectorId, index2 ? partialIndex ? "toc-partial" : "toc" : book.discoveryMode, message, added ? 0 : book.nextRunAt, nowISO(), id2, userId).run();
    if (resolved) await clearIndexCursor(db, id2);
    await addEvent(db, id2, "update", `${added} enlaces nuevos incorporados.${announced ? ` La fuente anuncia ${announced} cap\xEDtulos.` : ""}${partialIndex ? " \xCDndice parcial; el punto de continuaci\xF3n queda guardado." : index2 ? " Orden del \xEDndice reconciliado; se conservan los cap\xEDtulos retirados de la fuente." : ""} El texto de cap\xEDtulos ya guardados se conserva.`);
  } else if (action === "rollback") {
    const version = Number(input.version);
    const previous = Number.isInteger(version) && version > 0 ? await db.prepare("SELECT version,selectors_json FROM fm_connector_versions WHERE user_id=? AND host=? AND version=?").bind(userId, book.sourceHost, version).first() : await db.prepare("SELECT version,selectors_json FROM fm_connector_versions WHERE user_id=? AND host=? AND version<? ORDER BY version DESC LIMIT 1").bind(userId, book.sourceHost, book.connectorVersion).first();
    if (!previous) throw new AppError("No existe una versi\xF3n anterior de estas reglas.");
    await db.prepare("UPDATE fm_books SET selectors_json=?,connector_version=?,status='paused',last_error=NULL,updated_at=? WHERE id=? AND user_id=?").bind(previous.selectors_json, previous.version, nowISO(), id2, userId).run();
    await addEvent(db, id2, "rollback", `Reglas restauradas a versi\xF3n ${previous.version}. El contenido guardado no se modifica.`);
  } else throw new AppError("Esta acci\xF3n no est\xE1 disponible.");
  return requireBook(db, userId, id2);
}
async function reorderChapters(db, userId, id2, input) {
  await requireBook(db, userId, id2);
  if (!Array.isArray(input.ids) || !input.ids.every((x) => typeof x === "string") || new Set(input.ids).size !== input.ids.length) throw new AppError("El orden no es v\xE1lido.");
  const existing = await db.prepare("SELECT id FROM fm_chapters WHERE book_id=?").bind(id2).all();
  const ids = new Set(existing.results.map((x) => x.id));
  if (input.ids.length !== ids.size || input.ids.some((x) => !ids.has(x))) throw new AppError("El orden debe contener una vez cada cap\xEDtulo de la obra.");
  await batchStatements(db, input.ids.map((cid, i) => db.prepare("UPDATE fm_chapters SET position=? WHERE book_id=? AND id=?").bind(i, id2, cid)));
  await db.prepare("UPDATE fm_books SET updated_at=? WHERE id=? AND user_id=?").bind(nowISO(), id2, userId).run();
  await addEvent(db, id2, "order", "Orden de cap\xEDtulos actualizado.");
  return requireBook(db, userId, id2);
}
async function deleteBook(db, userId, id2) {
  await requireBook(db, userId, id2);
  await db.prepare("DELETE FROM fm_books WHERE id=? AND user_id=?").bind(id2, userId).run();
}

// desktop/engine.ts
var DESKTOP_USER = "local-owner";
var DESKTOP_VERSION = "0.8.20-preview";
var DESKTOP_DUE_BOOKS_SQL = "SELECT id FROM fm_books WHERE user_id=? AND status='collecting' AND connector_id<>'local-import' AND next_run_at<=? ORDER BY next_run_at,id";
// Only status codes and coarse stages. No titles, URLs, identifiers or headers.
const webnovelTrace=[];
function webnovelEvent(phase,host,reader,state){
  if(!hosts.has(host))return;
  const detail=typeof state==="number" ? "HTTP "+state : state;
  webnovelTrace.push([phase,host,reader,detail].join(" · "));
  if(webnovelTrace.length>6)webnovelTrace.shift();
}
// Separate the catalogue reservation from the setting for unrelated sources.
// Chapter reservations are serial and measure the gap from the previous start.
const WN_BASE_MS = 200;
// Local recovery after a completed check. No changes to publisher deadlines,
// Retry-After, crawl-delay, or explicit manual intervals. One request at a time.
const WN_RECOVERY_MS=[3000,3000,2000,2000,1500,1500,1000,1000,750,750,500,500];
var defaults = { autoCheck: true, parallelChapters: 2, activeBooks: 2, intervalMs: 1200, webnovelIntervalMs: WN_BASE_MS, webnovelAuto:true, paused: false };
var DesktopEngine = class {
  constructor(store, fetcher, dataDirectory2) {
    this.store = store;
    this.dataDirectory = dataDirectory2;
    this.launching = false;
    this.stopping = false;
    this.imports = /* @__PURE__ */ new Set();
    this.jobs = /* @__PURE__ */ new Map();
    this.dispatched = /* @__PURE__ */ new Map();
    this.completed = [];
    this.startedAt = Date.now();
    this.shutdown = new AbortController();
    this.fetcher = async (input, init) => {
      const signal = init?.signal ? AbortSignal.any([init.signal, this.shutdown.signal]) : this.shutdown.signal;
      if (signal.aborted) throw signal.reason;
      const response = await fetcher(input, { ...init, signal, ...(init?.onVerification?{background:this.settings.webnovelBackground}:{} ) });
      if (response.status === 429) {
        const raw = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        const retry = response.headers.get("retry-after") || "";
        const parsed2 = /^\d+(?:\.\d+)?$/.test(retry.trim()) ? Number(retry) : (Date.parse(retry) - Date.now()) / 1e3;
        const seconds = Number.isFinite(parsed2) ? Math.max(15, Math.ceil(parsed2)) : 60;
        const until = Math.min(Number.MAX_SAFE_INTEGER, Date.now() + seconds * 1e3);
        this.store.statement("INSERT INTO fm_host_schedule(host,next_allowed_at) VALUES(?,?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=MAX(fm_host_schedule.next_allowed_at,excluded.next_allowed_at)").run(new URL(raw).hostname, until);
      }
      return response;
    };
    const saved = store.sqlite.prepare("SELECT json FROM fm_desktop_settings WHERE id=1").get();
    let parsed = {};
    try {
      parsed = saved ? JSON.parse(String(saved.json)) : {};
    } catch {
    }
    // Retain deliberately slower pacing on upgrade. Leave other sites untouched.
    if(parsed && parsed.webnovelIntervalMs===undefined && parsed.intervalMs>defaults.intervalMs)
      parsed.webnovelIntervalMs=parsed.intervalMs;
    // Legacy builds stored the default as 70 (unversioned), then 1200.
    // A manual value, including an explicit 1200, survives a restart.
    if(parsed && parsed.webnovelAuto===undefined && parsed.webnovelIntervalMs!==undefined)
      parsed.webnovelAuto=parsed.webnovelIntervalMs===1200 ||
        (parsed.webnovelIntervalMs===70 && !parsed.webnovelPacingVersion);
    if(parsed?.webnovelAuto===true)parsed.webnovelIntervalMs=WN_BASE_MS;
    this.remoteQueue=new RemoteQueue();
    this.congestion=new LatencyControl();
    this.webnovelChecks=new Map();
    this.webnovelSlowUntil=new Map();
    this.webnovelRecovery=new Map();
    this.webnovelSamples=[];
    this.webnovelSessions=new Map();
    this.lastWebnovelSaved=undefined;
    this.webnovelTimers=new Map();
    this.settings = { ...defaults, ...parsed };
    this.settings = this.validateSettings(this.settings);
    this.updates = new ChapterUpdates(this,DESKTOP_USER,bookAction,AppError);
  }
  validateSettings(value2) {
    const integer = (key2, min, max, fallback) => {
      const current = value2[key2];
      if (current === void 0) return fallback;
      if (!Number.isInteger(current) || Number(current) < min || Number(current) > max) throw new AppError(`El ajuste ${key2} est\xE1 fuera de rango.`);
      return Number(current);
    };
    if (value2.paused !== void 0 && typeof value2.paused !== "boolean") throw new AppError("El estado de pausa no es v\xE1lido.");
    if(value2.webnovelBackground!==undefined && typeof value2.webnovelBackground!=="boolean")throw new AppError("El ajuste de segundo plano no es válido.");
    if (value2.autoCheck !== undefined && typeof value2.autoCheck !== "boolean") throw new AppError("El ajuste de revisión automática no es válido.");
    const auto=typeof value2.webnovelAuto==="boolean" ? value2.webnovelAuto : value2.webnovelIntervalMs!==undefined ? false : this.settings?.webnovelAuto ?? true;
    const manual=Math.max(WN_BASE_MS,integer("webnovelIntervalMs",0,1e4,this.settings?.webnovelIntervalMs ?? defaults.webnovelIntervalMs));
    return { autoCheck: value2.autoCheck ?? this.settings?.autoCheck ?? true, parallelChapters: integer("parallelChapters", 1, 4, this.settings?.parallelChapters ?? defaults.parallelChapters), activeBooks: integer("activeBooks", 1, 3, this.settings?.activeBooks ?? defaults.activeBooks), intervalMs: integer("intervalMs", 750, 1e4, this.settings?.intervalMs ?? defaults.intervalMs),
      webnovelAuto: auto, webnovelBackground:typeof value2.webnovelBackground==="boolean"?value2.webnovelBackground:this.settings?.webnovelBackground??true,
      webnovelPacingVersion: 5, webnovelIntervalMs: auto ? WN_BASE_MS : manual, paused: typeof value2.paused === "boolean" ? value2.paused : this.settings?.paused ?? defaults.paused };
  }
  recoveryMs(host){
    if(!(this.webnovelSlowUntil.get(host)>Date.now()))return 0;
    const state=this.webnovelRecovery.get(host);
    if(!state || state.reason==="rate_limit")return 3000;
    return WN_RECOVERY_MS[state.saved]||0;
  }
  webnovelPace(host){
    return this.congestion.interval(Math.max(this.settings.webnovelIntervalMs,this.recoveryMs(host)));
  }
  slowWebnovel(host,reason="verification"){
    const rateLock=this.webnovelSlowUntil.get(host)>Date.now() && this.webnovelRecovery.get(host)?.reason==="rate_limit";
    this.webnovelRecovery.set(host,{saved:0,reason:rateLock?"rate_limit":reason});
    this.webnovelSamples=this.webnovelSamples.filter(s=>s.host!==host);
    this.webnovelSlowUntil.set(host,Date.now()+600000);
    this.congestion.observe(0,this.settings.webnovelIntervalMs,true);
  }
  verification(id,title,chapter,host){
    if(!host){
      const check=this.webnovelChecks.get(id);
      if(!check)return;
      this.webnovelChecks.delete(id);
      const now=Date.now();
      // Do not immediately fetch the following page after a human check.
      this.webnovelSlowUntil.set(check.host,now+600000);
      this.store.statement("INSERT INTO fm_host_schedule(host,next_allowed_at) VALUES(?,?) ON CONFLICT(host) DO UPDATE SET next_allowed_at=MAX(fm_host_schedule.next_allowed_at,excluded.next_allowed_at)").run(check.host,now+this.webnovelPace(check.host));
      return;
    }
    if(this.webnovelChecks.has(id))return;
    this.webnovelChecks.set(id,{id,title,chapter,host,until:Date.now()+180000});
    this.slowWebnovel(host);
    void log("WebNovel "+host+" espera una verificación manual del capítulo.").catch(()=>{});
  }
  // Records only commits, never attempts or duplicate/suspect chapters.
  // A session lasts until restart. Settings, idle time and verification may
  // clear the short rolling sample but must not erase elapsed time.
  beginWebnovel(id,at){
    const sessions=this.webnovelSessions;
    const entry=sessions.get(id)??{start:at,count:0,manual:0,last:at};
    sessions.delete(id);
    sessions.set(id,entry);
    if(sessions.size>64)sessions.delete(sessions.keys().next().value);
  }
  committedWebnovel(id,at,manual){
    const entry=this.webnovelSessions.get(id);
    if(!entry)return;
    entry.last=at;
    entry.count++;
    if(manual)entry.manual++;
    this.lastWebnovelSaved=id;
  }
  webnovelSession(){
    const t=this.webnovelSessions.get(this.lastWebnovelSaved);
    if(!t || !t.count)return null;
    const elapsed=Math.max(1,Math.round(t.last-t.start));
    return {saved:t.count,elapsed,perChapter:Math.round(elapsed/t.count),
      perMinute:Math.round(t.count*600000/elapsed)/10,manual:t.manual};
  }
  webnovelTimings(){
    const recent=this.webnovelSamples;
    const last=recent.at(-1);
    if(!last || last.bookId!==this.lastWebnovelSaved)return null;
    // Do not average together different books or different readers.
    // Report actual time between commits, including scheduling at batch boundaries.
    const entries=recent.filter(s=>s.bookId===last.bookId && s.reader===last.reader);
    const span=entries.length>1 ? Math.round((last.at-entries[0].at)/(entries.length-1)) : null;
    const measured=entries.length>1?entries.slice(1):entries;
    const avg=k=>Math.round(measured.reduce((n,s)=>n+s[k],0)/measured.length);
    const wait=avg("wait"),read=avg("read"),save=avg("save");
    const queue=span==null?0:Math.max(0,span-wait-read-save);
    let parts=null;
    if(measured.every(s=>s.readingParts && s.readingParts.headers+s.readingParts.body+s.readingParts.extract<=s.read+3)){
      const mean=key=>Math.round(measured.reduce((n,s)=>n+s.readingParts[key],0)/measured.length);
      const headers=mean("headers"),body=mean("body"),extract=mean("extract");
      parts={headers,body,extract,other:Math.max(0,read-headers-body-extract)};
    }
    const row=this.store.statement("SELECT b.status, (SELECT COUNT(*) FROM fm_chapters c WHERE c.book_id=b.id AND (c.status IN ('pending','fetching') OR (c.status='error' AND c.attempts<3))) AS remaining FROM fm_books b WHERE b.id=? AND b.user_id=?").get(last.bookId,DESKTOP_USER);
    if(!row)return null;
    const remaining=Number(row.remaining);
    const eta=span && entries.length>=4 && row.status==="collecting" && remaining>0 ? Math.ceil(remaining*span/1000):null;
    const recovery=this.recoveryMs(last.host);
    const reason=last.sourceMs>0 && last.sourceMs>=last.effectiveMs?"fuente":
      this.congestion.delay>Math.max(300,recovery,this.settings.webnovelIntervalMs)?"latencia":
      recovery>0 && (this.settings.webnovelAuto || recovery>this.settings.webnovelIntervalMs)?
       (this.webnovelRecovery.get(last.host)?.reason==="rate_limit"?"límite HTTP":"recuperación"):
      this.settings.webnovelAuto?"automático":"manual";
    const gaps=entries.slice(1).map((s,i)=>s.at-entries[i].at).sort((a,b)=>a-b);
    const n=gaps.length;
    const median=n?Math.round((gaps[(n-1)>>1]+gaps[n>>1])/2):null;
    const p95=n>=10?Math.round(gaps[Math.ceil(n*0.95)-1]):null;
    return {count:entries.length,median,p95,wait,read,save,queue,span,remaining,eta,reason,recovery,parts,
      ema:Math.round(this.congestion.ema),adaptiveMs:this.congestion.delay,hold:this.congestion.hold,
      reader:last.reader,effective:last.effectiveMs,source:last.sourceMs};
  }
  recordWebnovel(sample){
    const state=this.webnovelRecovery.get(sample.host);
    if(this.recoveryMs(sample.host)>0 && state && state.reason!=="rate_limit"){
      state.saved++;
      if(state.saved>=WN_RECOVERY_MS.length)this.webnovelSlowUntil.delete(sample.host);
    }
    const at=performance.now();
    const last=this.webnovelSamples.at(-1);
    if(last && at-last.at>30000)this.webnovelSamples.length=0;
    this.webnovelSamples.push({...sample,at});
    if(this.webnovelSamples.length>20)this.webnovelSamples.shift();
  }
  scheduleWebnovel(book){
    if(this.stopping || this.settings.paused || book.status!=="collecting" || book.connectorId!=="webnovel")return;
    const due=book.nextRunAt-Date.now();
    // pump() still handles jobs already due. Wake precisely for a short gap
    // between batches instead of relying on the one-second idle sweep.
    if(!(due>0 && due<=1e4))return;
    this.clearWebnovelWake(book.id);
    const wake=()=>{
      if(this.stopping || this.settings.paused){this.clearWebnovelWake(book.id);return;}
      const remaining=book.nextRunAt-Date.now();
      if(remaining>0){this.webnovelTimers.set(book.id,setTimeout(wake,remaining));return;}
      this.webnovelTimers.delete(book.id);
      this.wake();
    };
    this.webnovelTimers.set(book.id,setTimeout(wake,due));
  }
  clearWebnovelWake(id){
    clearTimeout(this.webnovelTimers.get(id));
    this.webnovelTimers.delete(id);
  }
  updateSettings(input) {
    const previous=this.settings;
    this.settings = this.validateSettings(input);
    if(this.settings.webnovelBackground!==previous.webnovelBackground ||
       this.settings.webnovelAuto!==previous.webnovelAuto ||
       this.settings.webnovelIntervalMs!==previous.webnovelIntervalMs ||
       this.settings.paused!==previous.paused){
      this.webnovelSamples.length=0;
    }
    this.store.statement("INSERT INTO fm_desktop_settings(id,json) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET json=excluded.json").run(JSON.stringify(this.settings));
    if (this.settings.paused) for(const id of this.webnovelTimers.keys())this.clearWebnovelWake(id);
    if (this.settings.paused || !this.settings.autoCheck) this.updates.pause();
    if (this.settings.paused) for (const job of this.jobs.values()) job.controller.abort(new AppError("La cola est\xE1 en pausa. El progreso queda guardado.", 499, "aborted"));
    this.wake();
    return this.status();
  }
  status() {
    const now = Date.now();
    this.completed = this.completed.filter((item) => now - item.at < 6e4);
    const rows = this.store.statement("SELECT id,url,status,message,book_id FROM fm_desktop_import_queue ORDER BY created_at DESC,id DESC LIMIT 100").all();
    const memory = process.memoryUsage();
    const metrics = { uptimeSeconds: Math.floor((now - this.startedAt) / 1e3), rssBytes: memory.rss, heapUsedBytes: memory.heapUsed, ...this.store.metrics() };
    return { version: DESKTOP_VERSION, updates:this.updates.status(), metrics, webnovelVerification:[...this.webnovelChecks.values()],
      webnovelSlower:[...this.webnovelSlowUntil.keys()].some(h=>this.recoveryMs(h)>this.settings.webnovelIntervalMs),
      webnovelPaceMs:this.webnovelPace(this.webnovelSamples.at(-1)?.host??[...this.webnovelSlowUntil.keys()].find(h=>this.recoveryMs(h)>0)??"m.webnovel.com"),
      webnovelTrace:[...webnovelTrace],webnovelTimings:this.webnovelTimings(),webnovelSession:this.webnovelSession(), settings: { ...this.settings }, activeJobs: this.jobs.size + this.imports.size, ratePerMinute: this.completed.reduce((total, item) => total + item.count, 0), queuedImports: rows.map((row) => ({ id: String(row.id), url: String(row.url), status: String(row.status), message: row.message == null ? void 0 : String(row.message), bookId: row.book_id == null ? void 0 : String(row.book_id) })), dataDirectory: this.dataDirectory, lastError: this.lastError };
  }
  enqueue(input) {
    if (input.authorized !== true) throw new AppError("Confirma que puedes recopilar las historias de esta lista.");
    if (!Array.isArray(input.urls) || !input.urls.length || input.urls.length > 50) throw new AppError("A\xF1ade entre 1 y 50 enlaces HTTPS por lote.");
    const urls = [...new Set(input.urls.map((value2) => {
      return discoveryAddress(value2);
    }))];
    const queued = this.store.statement("SELECT id FROM fm_desktop_import_queue WHERE url=? AND (status IN ('pending','analyzing') OR (status='added' AND book_id IN (SELECT id FROM fm_books))) LIMIT 1");
    const insert2 = this.store.statement("INSERT INTO fm_desktop_import_queue(id,url,status,created_at) VALUES(?,?,'pending',?)");
    let accepted = 0;
    this.store.sqlite.exec("BEGIN IMMEDIATE");
    try {
      for (const url of urls) if (!queued.get(url)) {
        insert2.run(newId(), url, nowISO());
        accepted++;
      }
      this.store.sqlite.exec("COMMIT");
    } catch (error) {
      this.store.sqlite.exec("ROLLBACK");
      throw error;
    }
    this.wake();
    return { accepted };
  }
  start() {
    if (this.timer) return;
    this.timer = setInterval(() => this.wake(), 1e3);
    this.wake();
  }
  wake() {
    if (!this.stopping && !this.launching) void this.pump().catch((error) => {
      this.lastError = error instanceof Error ? error.message.slice(0, 500) : "El motor no pudo avanzar. Reabre FanMerge para reintentar.";
    });
  }
  nextImport() {
    const schedule = this.store.statement("SELECT next_allowed_at FROM fm_host_schedule WHERE host=?");
    for (const row of this.store.statement("SELECT id,url FROM fm_desktop_import_queue WHERE status='pending' ORDER BY created_at,id").iterate()) {
      const due = schedule.get(new URL(String(row.url)).hostname);
      if (!due || Number(due.next_allowed_at) <= Date.now()) return row;
    }
    return null;
  }
  async importNext(row) {
    this.store.statement("UPDATE fm_desktop_import_queue SET status='analyzing',message=NULL WHERE id=?").run(String(row.id));
    try {
      const found = await discover(this.store.db, DESKTOP_USER, { url: row.url, authorized: true }, this.fetcher, { minIntervalMs: this.settings.intervalMs, webnovelIntervalMs: this.settings.webnovelIntervalMs, signal: this.shutdown.signal });
      if (!found.canImport) throw new AppError(found.diagnosis?.message || "No se pudo identificar la historia.");
      const existing = this.store.statement("SELECT id FROM fm_books WHERE user_id=? AND source_url=? LIMIT 1").get(DESKTOP_USER, found.sourceUrl) || this.store.statement("SELECT id,source_url FROM fm_books WHERE user_id=?").all(DESKTOP_USER).find((book2) => sameWebnovelWork(String(book2.source_url), found.sourceUrl));
      const book = existing ? { id: String(existing.id) } : await createRemoteBook(this.store.db, DESKTOP_USER, { ...found, authorized: true });
      this.store.statement("UPDATE fm_desktop_import_queue SET status='added',book_id=?,message=? WHERE id=?").run(book.id, existing ? "La historia ya estaba en tu biblioteca." : "Historia a\xF1adida a la cola.", String(row.id));
    } catch (error) {
      const deferred = error instanceof AppError && error.code === "rate_limit";
      this.store.statement("UPDATE fm_desktop_import_queue SET status=?,message=? WHERE id=?").run(this.stopping || deferred ? "pending" : "error", this.stopping ? null : error instanceof Error ? error.message.slice(0, 500) : "No se pudo analizar esta fuente.", String(row.id));
    }
  }
  async pump() {
    if (this.launching || this.stopping || this.settings.paused) return;
    this.launching = true;
    try {
      if (this.imports.size < 1) {
        const pending = this.nextImport();
        if (pending) {
          const operation = this.importNext(pending);
          this.imports.add(operation);
          void operation.finally(() => {
            this.imports.delete(operation);
            this.wake();
          }).catch((error) => {
            this.lastError = error instanceof Error ? error.message.slice(0, 500) : "No se pudo actualizar la cola.";
          });
        }
      }
      this.updates.tick();
      if (this.jobs.size >= this.settings.activeBooks) return;
      const books = this.store.statement(DESKTOP_DUE_BOOKS_SQL).all(DESKTOP_USER, Date.now()).map((row) => ({ id: String(row.id) })).filter((book) => !this.jobs.has(book.id)).sort((a, b) => (this.dispatched.get(a.id) || 0) - (this.dispatched.get(b.id) || 0));
      for (const book of books) {
        if (this.stopping || this.settings.paused || this.jobs.size >= this.settings.activeBooks) break;
        const controller = new AbortController();
        this.clearWebnovelWake(book.id);
        this.dispatched.set(book.id, Date.now());
        const operation = tickBook(this.store.db, DESKTOP_USER, book.id, this.fetcher, { batchSize: 8, concurrency: this.settings.parallelChapters, minIntervalMs: this.settings.intervalMs,
          webnovelInterval:host=>this.webnovelPace(host),
          background:this.settings.webnovelBackground, remoteQueue:this.remoteQueue,
          pressure:this.congestion, baseInterval:this.settings.webnovelIntervalMs,
          verification:(...args)=>this.verification(...args),
          slowDown:(host,reason)=>this.slowWebnovel(host,reason),
          beginWebnovel:(id,at)=>this.beginWebnovel(id,at),
          committedWebnovel:(id,at,manual)=>this.committedWebnovel(id,at,manual),
          reportWebnovel:sample=>this.recordWebnovel(sample),
          maxDurationMs: 2e4, signal: controller.signal }).then((result) => {
          if(result.processed)this.scheduleWebnovel(result.book);
          if (result.processed) this.completed.push({ at: Date.now(), count: result.processed });
        }).catch((error) => {
          if (!this.stopping) this.store.statement("UPDATE fm_books SET next_run_at=?,last_error=? WHERE id=?").run(Date.now() + 1e4, error instanceof Error ? error.message.slice(0, 500) : "El motor reintentar\xE1 esta tarea.", book.id);
        }).finally(() => {
          this.webnovelChecks.delete(book.id);
          this.jobs.delete(book.id);
          this.wake();
        });
        this.jobs.set(book.id, { promise: operation, controller });
      }
    } finally {
      this.launching = false;
    }
  }
  async stop() {
    this.stopping = true;
    for(const id of this.webnovelTimers.keys())this.clearWebnovelWake(id);
    if (this.timer) clearInterval(this.timer);
    this.timer = void 0;
    this.shutdown.abort(new AppError("FanMerge se est\xE1 cerrando.", 499, "aborted"));
    for (const job of this.jobs.values()) job.controller.abort(new Error("FanMerge is closing"));
    await this.updates.stop();
    await Promise.allSettled([...this.jobs.values()].map((job) => job.promise).concat([...this.imports]));
  }
};

// lib/fanmerge/exports.ts
var MAX_EPUB_CHAPTERS = 65529;
var encoder = new TextEncoder();
var XML_NS = "http://www.w3.org/1999/xhtml";
function orderedChapterSource(book, ids, load, signal) {
  return async function* () {
    for (let offset = 0; offset < ids.length; offset += 2) {
      if (signal?.aborted) return;
      const batch = ids.slice(offset, offset + 2), rows = new Map((await load(batch)).map((row) => [row.id, row]));
      for (let index2 = 0; index2 < batch.length; index2++) {
        if (signal?.aborted) return;
        const id2 = batch[index2];
        yield rows.get(id2) || {
          id: id2,
          bookId: book.id,
          position: offset + index2 + 1,
          title: `Cap\xEDtulo ${offset + index2 + 1}`,
          url: "",
          status: "error",
          charCount: 0,
          hash: null,
          error: "Este cap\xEDtulo ya no estaba disponible al generar la exportaci\xF3n.",
          attempts: 0,
          updatedAt: book.updatedAt
        };
      }
    }
  };
}
function escapeXml(value2) {
  return String(value2 ?? "").replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\ufffe\uffff]/g, "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&apos;");
}
function publicationLanguage(value2) {
  const normalized = String(value2 || "").trim().replace(/_/g, "-");
  return /^[a-z]{2,8}(?:-[a-z0-9]{1,8})*$/i.test(normalized) ? normalized : "und";
}
function exportCompleteness(book) {
  const partial = book.discoveryMode === "toc-partial" || book.status !== "ready" || book.pendingCount > 0 || book.failedCount > 0 || book.suspectCount > 0 || book.duplicateCount > 0 || book.expectedCount !== null && book.savedCount < book.expectedCount;
  const state = partial ? "partial" : book.expectedCount === null ? "unknown" : "complete";
  const counts = `${book.savedCount} guardados; ${book.pendingCount} pendientes; ${book.failedCount} con error; ${book.suspectCount} por revisar; ${book.duplicateCount} duplicados.`;
  const total = book.expectedCount === null ? "El total de cap\xEDtulos de la fuente es desconocido." : `Total registrado: ${book.expectedCount}.`;
  const label = partial ? "RECOPILACI\xD3N INCOMPLETA" : state === "unknown" ? "TOTAL DE LA FUENTE NO VERIFICADO" : "RECOPILACI\xD3N DEL \xCDNDICE REGISTRADO";
  const explanation = partial ? "Este archivo conserva avisos en los cap\xEDtulos no disponibles. No representa una obra completa." : state === "unknown" ? "Se exportan los cap\xEDtulos guardados; no se afirma que sean todos los de la obra." : "Se guardaron los cap\xEDtulos del \xEDndice registrado. Esto no verifica que la fuente contenga la obra \xEDntegra.";
  return { state, partial, label, message: `${label}. ${explanation} ${counts} ${total}`, counts, total, explanation };
}
var allowedTags2 = new Set("p div section article span br hr h1 h2 h3 h4 h5 h6 blockquote pre code em strong b i u s del ins small sup sub ul ol li dl dt dd table thead tbody tfoot tr th td caption figure figcaption ruby rb rt rp rtc bdi bdo a".split(" "));
var discardedTags = new Set("script style iframe frame frameset object embed form input textarea button select option link meta base audio video canvas svg math template noscript".split(" "));
var voidTags = /* @__PURE__ */ new Set(["br", "hr"]);
function chapterXhtml(html, text) {
  if (!html?.trim()) return (text || "").split(/\n\s*\n/).map((p) => `<p>${escapeXml(p).replace(/\n/g, "<br />")}</p>`).join("\n");
  const document = new DOMParser().parseFromString(`<html><body>${html}</body></html>`, "text/html");
  let visited = 0;
  function serialize(node, depth) {
    if (++visited > 15e4 || depth > 120) throw new Error("Un cap\xEDtulo tiene una estructura HTML demasiado compleja.");
    if (node.nodeType === 3) return escapeXml(node.textContent);
    if (node.nodeType !== 1) return "";
    const element = node;
    const tag = element.localName.toLowerCase();
    if (discardedTags.has(tag)) return "";
    if (tag === "img") return `<span>[Imagen omitida${element.getAttribute("alt") ? `: ${escapeXml(element.getAttribute("alt"))}` : ""}]</span>`;
    const children = Array.from(element.childNodes).map((child) => serialize(child, depth + 1)).join("");
    if (!allowedTags2.has(tag)) return children;
    let attributes2 = "";
    const lang = element.getAttribute("lang") || element.getAttribute("xml:lang");
    if (lang) attributes2 += ` lang="${publicationLanguage(lang)}" xml:lang="${publicationLanguage(lang)}"`;
    const dir = element.getAttribute("dir");
    if (dir && /^(ltr|rtl|auto)$/.test(dir)) attributes2 += ` dir="${dir}"`;
    const id2 = element.getAttribute("id");
    if (id2 && /^[a-zA-Z][a-zA-Z0-9_.:-]{0,127}$/.test(id2)) attributes2 += ` id="${escapeXml(id2)}"`;
    const href = element.getAttribute("href");
    if (tag === "a" && href && /^#[a-zA-Z][a-zA-Z0-9_.:-]{0,127}$/.test(href)) attributes2 += ` href="${escapeXml(href)}"`;
    for (const name of ["colspan", "rowspan"]) {
      const value2 = element.getAttribute(name);
      if ((tag === "td" || tag === "th") && value2 && /^[1-9][0-9]?$/.test(value2)) attributes2 += ` ${name}="${value2}"`;
    }
    return voidTags.has(tag) ? `<${tag}${attributes2} />` : `<${tag}${attributes2}>${children}</${tag}>`;
  }
  return Array.from(document.body.childNodes).map((child) => serialize(child, 0)).join("");
}
function sourceLabel(book) {
  return book.sourceUrl || "Archivo local aportado por el usuario";
}
function chapterBody(chapter) {
  const hasContent = Boolean(chapter.html?.trim() || chapter.text?.trim());
  const warning = chapter.status !== "saved" ? `<aside class="notice"><strong>Cap\xEDtulo ${escapeXml(chapter.status)}.</strong> ${escapeXml(chapter.error || "Revisa este cap\xEDtulo: su contenido no est\xE1 confirmado como guardado correctamente.")}</aside>` : "";
  return warning + (hasContent ? chapterXhtml(chapter.html, chapter.text) : '<p class="notice">[Contenido no disponible al exportar. Este marcador conserva su lugar en el \xEDndice.]</p>');
}
function chapterText(chapter) {
  if (chapter.text?.trim()) return chapter.text;
  if (chapter.html?.trim()) {
    const document = new DOMParser().parseFromString(`<html><body>${chapterXhtml(chapter.html, "")}</body></html>`, "text/html");
    for (const br of document.querySelectorAll("br")) br.replaceWith("\n");
    for (const block of document.querySelectorAll("p,div,section,article,h1,h2,h3,li,blockquote,tr")) block.append("\n");
    return document.body.textContent?.trim() || "[Sin texto disponible]";
  }
  return "[Contenido no disponible al exportar. Se conserva su lugar en el \xEDndice.]";
}
var bookCss = `body{font-family:serif;line-height:1.75;margin:5%;overflow-wrap:anywhere}h1,h2,h3{line-height:1.3;break-after:avoid}p{orphans:3;widows:3}pre{white-space:pre-wrap}img,table{max-width:100%}table{border-collapse:collapse}td,th{border:1px solid #bbb;padding:.3em}.notice{border:1px solid #9d7841;padding:1em;background:#fff8e9;margin:1em 0}.meta{font-size:.85em;color:#555}ruby{ruby-position:over}rt{font-size:.55em}nav ol{padding-left:1.6em}`;
function xhtmlDocument(title, language, body, stylesheet = "style.css") {
  return `<?xml version="1.0" encoding="utf-8"?>
<html xmlns="${XML_NS}" xmlns:epub="http://www.idpf.org/2007/ops" lang="${language}" xml:lang="${language}"><head><title>${escapeXml(title)}</title><meta charset="utf-8" /><link rel="stylesheet" type="text/css" href="${stylesheet}" /></head><body>${body}</body></html>`;
}
function frontMatter(book, exportedAt) {
  const completeness = exportCompleteness(book);
  return `<header><p class="meta">FANMERGE \xB7 RECOPILACI\xD3N PERSONAL</p><h1>${escapeXml(book.title)}</h1><p>${escapeXml(book.author || "Autor no indicado")}</p></header><aside class="notice"><strong>${completeness.label}</strong><p>${escapeXml(completeness.explanation)}</p><p>${escapeXml(completeness.counts)} ${escapeXml(completeness.total)}</p></aside><dl><dt>Fuente</dt><dd>${escapeXml(sourceLabel(book))}</dd><dt>Idioma</dt><dd>${escapeXml(publicationLanguage(book.language))}</dd><dt>Exportado</dt><dd>${escapeXml(exportedAt)}</dd><dt>Adaptador</dt><dd>${escapeXml(book.connectorId)} \xB7 versi\xF3n ${book.connectorVersion}</dd></dl><p class="meta">El orden se fija al iniciar la exportaci\xF3n. Si la recopilaci\xF3n sigue activa, el contenido puede cambiar durante la generaci\xF3n. No se incluyen recursos externos ni ilustraciones enlazadas.</p>`;
}
function exportTime(options) {
  const value2 = options.exportedAt || (/* @__PURE__ */ new Date()).toISOString();
  const parsed = new Date(value2);
  if (!Number.isFinite(parsed.getTime())) throw new Error("Fecha de exportaci\xF3n inv\xE1lida.");
  return parsed.toISOString();
}
var crcTable = new Uint32Array(256).map((_, i) => {
  let value2 = i;
  for (let bit = 0; bit < 8; bit++) value2 = value2 & 1 ? 3988292384 ^ value2 >>> 1 : value2 >>> 1;
  return value2 >>> 0;
});
function crc32(bytes) {
  let crc = 4294967295;
  for (const byte of bytes) crc = crcTable[(crc ^ byte) & 255] ^ crc >>> 8;
  return (crc ^ 4294967295) >>> 0;
}
async function* zipStore(entries2) {
  const directory = [];
  let offset = 0;
  for await (const entry of entries2) {
    if (directory.length >= 65535) throw new Error("El EPUB supera la capacidad de ZIP32; divide la obra en vol\xFAmenes.");
    const name = encoder.encode(entry.name), data = encoder.encode(entry.content), checksum = crc32(data);
    if (name.length > 65535 || data.length > 4294967295 || offset + data.length + name.length + 30 > 4294967295) throw new Error("El EPUB supera 4 GiB; divide la obra en vol\xFAmenes.");
    const local = new Uint8Array(30 + name.length), view = new DataView(local.buffer);
    view.setUint32(0, 67324752, true);
    view.setUint16(4, 20, true);
    view.setUint16(6, 2048, true);
    view.setUint16(12, 33, true);
    view.setUint32(14, checksum, true);
    view.setUint32(18, data.length, true);
    view.setUint32(22, data.length, true);
    view.setUint16(26, name.length, true);
    local.set(name, 30);
    const central = new Uint8Array(46 + name.length), cv = new DataView(central.buffer);
    cv.setUint32(0, 33639248, true);
    cv.setUint16(4, 20, true);
    cv.setUint16(6, 20, true);
    cv.setUint16(8, 2048, true);
    cv.setUint16(14, 33, true);
    cv.setUint32(16, checksum, true);
    cv.setUint32(20, data.length, true);
    cv.setUint32(24, data.length, true);
    cv.setUint16(28, name.length, true);
    cv.setUint32(42, offset, true);
    central.set(name, 46);
    directory.push(central);
    offset += local.length + data.length;
    yield local;
    for (let start = 0; start < data.length; start += 64 * 1024) yield data.subarray(start, start + 64 * 1024);
  }
  const directoryOffset = offset;
  for (const central of directory) {
    offset += central.length;
    yield central;
  }
  if (offset > 4294967295) throw new Error("El EPUB supera 4 GiB; divide la obra en vol\xFAmenes.");
  const end = new Uint8Array(22), ev = new DataView(end.buffer);
  ev.setUint32(0, 101010256, true);
  ev.setUint16(8, directory.length, true);
  ev.setUint16(10, directory.length, true);
  ev.setUint32(12, offset - directoryOffset, true);
  ev.setUint32(16, directoryOffset, true);
  yield end;
}
async function* streamEpub(book, source, options = {}) {
  const exportedAt = exportTime(options), language = publicationLanguage(book.language);
  const identifier = options.identifier || `urn:uuid:${crypto.randomUUID()}`;
  async function* entries2() {
    yield { name: "mimetype", content: "application/epub+zip" };
    yield { name: "META-INF/container.xml", content: '<?xml version="1.0" encoding="utf-8"?><container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container"><rootfiles><rootfile full-path="EPUB/package.opf" media-type="application/oebps-package+xml" /></rootfiles></container>' };
    yield { name: "EPUB/style.css", content: bookCss };
    const index2 = [];
    for await (const chapter of source()) {
      if (index2.length >= MAX_EPUB_CHAPTERS) throw new Error("Demasiados cap\xEDtulos para un EPUB ZIP32; divide la obra en vol\xFAmenes.");
      const id2 = `c${String(index2.length + 1).padStart(6, "0")}`, href = `text/${id2}.xhtml`;
      const title = chapter.title || `Cap\xEDtulo ${index2.length + 1}`;
      index2.push({ id: id2, href, title });
      const content = `<section epub:type="chapter"><h1>${escapeXml(title)}</h1>${chapter.url ? `<p class="meta">Fuente: ${escapeXml(chapter.url)}</p>` : ""}${chapterBody(chapter)}</section>`;
      yield { name: `EPUB/${href}`, content: xhtmlDocument(title, language, content, "../style.css") };
    }
    yield { name: "EPUB/front.xhtml", content: xhtmlDocument(book.title, language, frontMatter(book, exportedAt)) };
    yield { name: "EPUB/nav.xhtml", content: xhtmlDocument("\xCDndice", language, `<nav epub:type="toc" id="toc"><h1>\xCDndice</h1><ol><li><a href="front.xhtml">Datos y estado de la recopilaci\xF3n</a></li>${index2.map((item) => `<li><a href="${item.href}">${escapeXml(item.title)}</a></li>`).join("")}</ol></nav>`) };
    const description = exportCompleteness(book).message;
    yield { name: "EPUB/package.opf", content: `<?xml version="1.0" encoding="utf-8"?><package xmlns="http://www.idpf.org/2007/opf" version="3.0" unique-identifier="publication-id"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:identifier id="publication-id">${escapeXml(identifier)}</dc:identifier><dc:title>${escapeXml(book.title)}</dc:title><dc:creator>${escapeXml(book.author || "Autor no indicado")}</dc:creator><dc:language>${language}</dc:language><dc:source>${escapeXml(sourceLabel(book))}</dc:source><dc:description>${escapeXml(description)}</dc:description><meta property="dcterms:modified">${exportedAt.replace(/\.\d{3}Z$/, "Z")}</meta></metadata><manifest><item id="front" href="front.xhtml" media-type="application/xhtml+xml" /><item id="nav" href="nav.xhtml" media-type="application/xhtml+xml" properties="nav" /><item id="style" href="style.css" media-type="text/css" />${index2.map((item) => `<item id="${item.id}" href="${item.href}" media-type="application/xhtml+xml" />`).join("")}</manifest><spine><itemref idref="front" />${index2.map((item) => `<itemref idref="${item.id}" />`).join("")}</spine></package>` };
  }
  yield* zipStore(entries2());
}
async function* streamMarkdown(book,source) {
  yield encoder.encode("# "+book.title+"\n\n"+(book.author || "")+"\n\n"+exportCompleteness(book).message+"\n");
  for await (const chapter of source()) {
    const notice = chapter.status === "saved" ? "" : "\nEstado: "+chapter.status+"\n";
    yield encoder.encode("\n## "+chapter.title+"\n\n"+(chapter.url || "")+"\n"+notice+"\n"+chapterText(chapter)+"\n");
  }
}
async function* streamTxt(book, source, options = {}) {
  yield encoder.encode(`\uFEFF${book.title}
${book.author || "Autor no indicado"}

${exportCompleteness(book).message}
Fuente: ${sourceLabel(book)}
Idioma: ${publicationLanguage(book.language)}
Exportado: ${exportTime(options)}

`);
  for await (const chapter of source()) {
    const notice = chapter.status === "saved" ? "" : `
[Estado: ${chapter.status}. ${chapter.error || "Contenido pendiente de revisi\xF3n."}]
`;
    yield encoder.encode(`
${"\u2500".repeat(32)}
${chapter.title || `Cap\xEDtulo ${chapter.position}`}
${chapter.url ? `Fuente: ${chapter.url}
` : ""}${notice}
${chapterText(chapter)}
`);
  }
}
async function* streamJsonBackup(book, source, options = {}) {
  const head = { schema: "fanmerge.backup.v1", exportedAt: exportTime(options), completeness: exportCompleteness(book), book };
  yield encoder.encode(JSON.stringify(head).slice(0, -1) + ',"chapters":[');
  let first = true;
  for await (const chapter of source()) {
    yield encoder.encode((first ? "" : ",") + JSON.stringify(chapter));
    first = false;
  }
  yield encoder.encode("]}\n");
}
function readingParagraphs(chapter) {
  if (Array.isArray(chapter.translated)) return chapter.translated;
  if (!chapter.text?.trim() && !chapter.html?.trim()) return [];
  const paragraphs=chapterText(chapter).split(/\r\n?|\n/).map(p=>p.trim()).filter(Boolean);
  // Some sources repeat their own heading as the first paragraph.
  if (paragraphs.length>1 && (paragraphs[0]===chapter.title?.trim() || /^(?:cap[ií]tulo|chapter)\s+\d+\s*$/iu.test(paragraphs[0]))) paragraphs.shift();
  return paragraphs;
}
async function readingPlan(db,book,request,modelKey) {
  const rows=db.statement("SELECT id, length(trim(coalesce(text,''))) + length(trim(coalesce(html,''))) AS readable FROM fm_chapters WHERE book_id=? ORDER BY position,id").all(book.id);
  const entries=rows.map((r,i)=>({id:r.id,n:i+1,readable:r.readable})).filter(r=>r.readable);
  if(!entries.length) throw new AppError("Todavía no hay capítulos con texto para exportar.",409);
  const ids=entries.map(r=>r.id);
  let source=orderedChapterSource(book,ids,batch=>getOwnedChapterBatch(db,DESKTOP_USER,book.id,batch),request.signal);
  if(modelKey) {
    const missing=db.statement("SELECT count(*) AS n FROM fm_chapters c WHERE c.book_id=? AND (length(trim(coalesce(c.text,'')))+length(trim(coalesce(c.html,''))))>0 AND NOT EXISTS(SELECT 1 FROM fm_translations t WHERE t.chapter_id=c.id AND t.model=? AND t.source_version=c.updated_at)").get(book.id,modelKey);
    if(missing.n)throw new AppError("Falta traducir parte del libro. Pulsa Traducir o reanudar.",409);
    const orig=source;
    source=async function*(){
      for await(const c of orig()){
        const row=db.statement("SELECT body FROM fm_translations WHERE chapter_id=? AND source_version=? AND model=?").get(c.id,c.updatedAt,modelKey);
        if(!row)throw new Error("La obra cambió durante la exportación. Reanuda la traducción.");
        yield {...c,translated:JSON.parse(row.body)};
      }
    };
  }
  return {entries,source};
}
async function* streamPrintHtml(book,source,{nonce,entries,allowPartial}) {
  const boxes=['top-left-corner','top-left','top-center','top-right','top-right-corner','bottom-left-corner','bottom-left','bottom-center','bottom-right','bottom-right-corner','left-top','left-middle','left-bottom','right-top','right-middle','right-bottom'].map(n=>'@'+n+'{content:none}').join('');
  yield encoder.encode(`<!doctype html><html lang="es"><meta charset="utf-8"><title>${escapeXml(book.title)}</title><style>body{max-width:46rem;margin:2rem auto;padding:0 1.2rem;font:12pt/1.55 Georgia,serif;color:#141414}button{padding:.6rem 1rem}nav p{margin:.35em 0}a{color:inherit;text-decoration:none}article{break-before:page}article p{white-space:pre-wrap;overflow-wrap:anywhere;orphans:2;widows:2}h1{break-after:avoid}@page{size:auto;margin:0;${boxes}}@media print{aside{display:none}body{max-width:none;margin:0;padding:16mm 18mm;box-decoration-break:clone;-webkit-box-decoration-break:clone}}</style><aside><button id="print" disabled>Guardar como PDF</button> <a href="/lectura.html?book=${encodeURIComponent(book.id)}&amp;allowPartial=${allowPartial?1:0}">Word y traducción</a><p>En la vista previa, desactiva «Encabezados y pies de página» si el navegador muestra la fecha o la dirección.</p></aside><nav><h1>Índice</h1>`);
  for(const e of entries) yield encoder.encode(`<p><a href="#cap-${e.n}">Capítulo ${e.n}</a></p>`);
  yield encoder.encode('</nav><main>');
  const numbers=new Map(entries.map(e=>[e.id,e.n]));
  for await(const chapter of source()){
    const n=numbers.get(chapter.id);
    yield encoder.encode(`<article id="cap-${n}"><h1>Capítulo ${n}</h1>${readingParagraphs(chapter).map(p=>'<p>'+escapeXml(p)+'</p>').join('')}</article>`);
  }
  yield encoder.encode(`</main><script nonce="${nonce}">const b=document.getElementById("print");b.disabled=false;b.onclick=()=>window.print();</script></html>`);
}
function toReadableStream(iterator) {
  const reader = iterator[Symbol.asyncIterator]();
  return new ReadableStream({
    async pull(controller) {
      try {
        const result = await reader.next();
        if (result.done) controller.close();
        else controller.enqueue(result.value);
      } catch (error) {
        controller.error(error);
        await reader.return?.();
      }
    },
    async cancel() {
      await reader.return?.();
    }
  });
}
function downloadDisposition(title, extension) {
  const cleaned = Array.from(String(title || "FanMerge").replace(/[\u0000-\u001f\u007f/\\<>:"|?*]/g, " ").replace(/\s+/g, " ").trim()).slice(0, 100).join("") || "FanMerge";
  const ascii = cleaned.normalize("NFKD").replace(/[\u0300-\u036f]/g, "").replace(/[^a-zA-Z0-9 ._-]/g, "").replace(/^\.+/, "").trim() || "FanMerge";
  const unicode = encodeURIComponent(`${cleaned}.${extension}`).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
  return `attachment; filename="${ascii}.${extension}"; filename*=UTF-8''${unicode}`;
}

// lib/repair-service.ts
var WORDING = /chapter|article|story|novel|prose|entry|content|text|正文|章节|本文|小説|본문|회차/i;
var BAD = /nav|footer|header|comment|cookie|advert|sidebar|menu|paywall|login|captcha/i;
function repairCandidates(html) {
  const { document } = parseHTML(html);
  document.querySelectorAll("script,style,nav,header,footer,aside,form,iframe,svg,template,noscript").forEach((n) => n.remove());
  const candidates = [];
  const seen = /* @__PURE__ */ new Set();
  const nodes = document.querySelectorAll('article,main,section,div,[itemprop="articleBody"]');
  for (const el of Array.from(nodes).slice(0, 12e3)) {
    const labels2 = `${el.id || ""} ${el.className || ""}`;
    if (BAD.test(labels2)) continue;
    const text = (el.textContent || "").replace(/\s+/g, " ").trim();
    if (text.length < 80) continue;
    const paragraphs = el.querySelectorAll("p").length;
    const linkChars = Array.from(el.querySelectorAll("a")).reduce((n, a) => n + (a.textContent || "").length, 0);
    if (linkChars / Math.max(1, text.length) > 0.3) continue;
    let selector = "";
    if (el.id && /^[A-Za-z_][\w-]{0,80}$/.test(el.id)) selector = `#${el.id}`;
    if (!selector) {
      const classes = String(el.className || "").split(/\s+/).filter((v) => /^[A-Za-z_][\w-]{0,80}$/.test(v));
      const meaningful = classes.find((v) => WORDING.test(v));
      if (meaningful) selector = `${el.tagName.toLowerCase()}.${meaningful}`;
    }
    if (!selector && el.getAttribute("itemprop") === "articleBody") selector = '[itemprop="articleBody"]';
    if (!selector && ["ARTICLE", "MAIN"].includes(el.tagName)) selector = el.tagName.toLowerCase();
    if (!selector || seen.has(selector) || document.querySelectorAll(selector).length !== 1) continue;
    if (!WORDING.test(labels2) && !["ARTICLE", "MAIN"].includes(el.tagName) && paragraphs < 3) continue;
    seen.add(selector);
    candidates.push({ selector, charCount: text.length, paragraphs });
  }
  return candidates.sort((a, b) => {
    const score = (c) => Math.min(c.paragraphs, 40) * 8 + Math.log2(c.charCount) * 5 + (/chapter|story|novel|entry|article|正文|本文/.test(c.selector) ? 40 : 0) - (c.selector === "main" ? 60 : 0);
    return score(b) - score(a);
  }).slice(0, 12);
}

// desktop/api.ts
var responseHeaders = { "Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff" };
var json = (data, status = 200) => Response.json(data, { status, headers: responseHeaders });
async function handleDesktopApi(request, engine, shutdown) {
  try {
    const url = new URL(request.url), method = request.method;
    const path = url.pathname.replace(/^\/api\//, "").split("/").filter(Boolean);
    const db = engine.store.db, userId = DESKTOP_USER;
    let input = {};
    if (method === "POST" || method === "PUT") {
      if (!request.headers.get("content-type")?.includes("application/json")) throw new AppError("La solicitud debe usar JSON.", 415, "content_type");
      const bytes = await readBoundedBody(new Response(request.body, { headers: request.headers }), 4 * 1024 * 1024);
      try {
        const value2 = JSON.parse(new TextDecoder().decode(bytes));
        if (!value2 || typeof value2 !== "object" || Array.isArray(value2)) throw new Error();
        input = value2;
      } catch {
        throw new AppError("No se pudo leer la solicitud.");
      }
    }
    const route = path.join("/");
    if(method==="GET" && route==="extension/next-job")
      return json(await panelCommand("next",{client:request.headers.get("x-fanmerge-client"),wait:Number(url.searchParams.get("wait")??20000)},request.signal));
    if(method==="POST" && (route==="extension/job-result" || route==="extension/read-ended"))
      return json(await panelCommand(path[1]==="job-result"?"result":"read-ended",input,request.signal));
    if(method==="POST" && path[0]==="webnovel-tab" && path.length===2) {
      return json(await panelCommand(path[1],input,request.signal));
    }
    if (path[0]==="reading") {
      if (!((method==="GET" && path.length===2 && path[1]==="models") ||
            (path.length===3 && ((method==="GET" && path[2]==="chapters") || (method==="POST" && path[2]==="translate"))))) {
        throw new AppError("Esta ruta no está disponible.",404,"not_found");
      }
      try {
        if(method==="GET" && path[1]==="models") return json({models:await readingModels(request.signal)});
        const book=await requireBook(db,userId,path[1]);
        if(exportCompleteness(book).partial && url.searchParams.get("allowPartial")!=="1") throw new AppError("Confirma primero la exportación parcial.",409);
        if(method==="GET" && path[2]==="chapters") {
          const {entries}=await readingPlan(db,book,request);
          return json({title:book.title,entries:entries.map(({id,n})=>({id,n}))});
        }
        if(method==="POST" && path[2]==="translate") {
          const c=await getOwnedChapter(db,userId,book.id,input.chapter);
          if(!c)throw new AppError("Capítulo no encontrado.",404);
          const model=(await readingModels(request.signal)).find(m=>m.name===input.model && m.digest===input.digest);
          if(!model)throw new AppError("El modelo cambió. Actualiza la lista.",409);
          const key=model.name+"@"+model.digest;
          if(!db.statement("SELECT 1 FROM fm_translations WHERE chapter_id=? AND model=? AND source_version=?").get(c.id,key,c.updatedAt)){
            const body=await translateReading(readingParagraphs(c),model.name,request.signal,book.id);
            if(request.signal.aborted)throw new Error("Traducción detenida.");
            db.statement("INSERT INTO fm_translations(chapter_id,model,source_version,body) SELECT id,?,updated_at,? FROM fm_chapters WHERE id=? AND updated_at=? ON CONFLICT(chapter_id,model) DO UPDATE SET source_version=excluded.source_version,body=excluded.body").run(key,JSON.stringify(body),c.id,c.updatedAt);
          }
          return json({ok:true});
        }
      } catch(e){throw e instanceof AppError?e:new AppError(e.message,422);}
    }
    if (method === "GET" && route === "desktop/status") return json(engine.status());
    if (method === "GET" && route === "desktop/snapshot") {
      const books = await listOwnedBooks(db, userId);
      return json({ books, stats: libraryStats(books), engine: engine.status() });
    }
    if (method === "POST" && route === "desktop/settings") return json(engine.updateSettings(input));
    if (method === "POST" && route === "desktop/batch") return json(engine.enqueue(input), 202);
    if (method === "POST" && route === "desktop/shutdown") {
      setTimeout(shutdown, 100);
      return json({ ok: true });
    }
    if(isMainThread && method==="GET" && isExportRoute(url))return await streamExport(request,engine.store.filename);
    if (method === "GET" && route === "anthology") {
      const ids = [...new Set(url.searchParams.getAll("book"))];
      if (!ids.length || ids.length > 50) throw new AppError("Selecciona entre 1 y 50 obras.");
      const books = [], sources = [];
      let count = 0;
      for (const id of ids) {
        const book = await requireBook(db,userId,id);
        const chapters = await listChapterIds(db,userId,id);
        count += chapters.length;
        if (count > MAX_EPUB_CHAPTERS) throw new AppError("Divide la antología en dos volúmenes.");
        books.push(book);
        sources.push(orderedChapterSource(book,chapters,batch => getOwnedChapterBatch(db,userId,id,batch),request.signal));
      }
      if (!count) throw new AppError("Las obras seleccionadas no tienen capítulos.");
      const incomplete = books.some(book => exportCompleteness(book).partial);
      if (incomplete && url.searchParams.get("partial") !== "1") throw new AppError("Hay obras incompletas. Marca la confirmación para incluirlas.",409);
      const collection = {...books[0],title:cleanString(url.searchParams.get("title"),"Antología",200),
        author:[...new Set(books.map(b => b.author).filter(Boolean))].join(", "),sourceUrl:null,
        status:incomplete?"attention":"ready",discoveryMode:"toc",language:books.every(b=>b.language===books[0].language)?books[0].language:"mul",
        expectedCount:books.every(b=>b.expectedCount!==null)?books.reduce((n,b)=>n+b.expectedCount,0):null};
      for (const key of ["savedCount","suspectCount","duplicateCount","failedCount","pendingCount","charCount"]) collection[key]=books.reduce((n,b)=>n+(b[key]||0),0);
      async function* chapters() {
        for (const [i,source] of sources.entries()) for await (const chapter of source()) yield {...chapter,title:books[i].title+" · "+chapter.title};
      }
      return new Response(toReadableStream(streamEpub(collection,chapters)),{headers:{"Content-Type":"application/epub+zip","Content-Disposition":downloadDisposition(collection.title,"epub")}});
    }
    if (method === "GET" && route === "library") {
      const books = await listOwnedBooks(db, userId);
      return json({ books, stats: libraryStats(books) });
    }
    if (method === "GET" && route === "connectors") return json({ connectors: connectorCatalogue });
    if (method === "GET" && route === "repair/status") return json({ aiEnabled: false, remoteRules: true });
    if (method === "POST" && route === "discover") {
      // Only an explicit action in the connected panel may use a real tab.
      if(input.readingWindow===true && !input.tabClient)
        throw windowError("Actualiza el panel de FanMerge y vuelve a pegar el enlace. El modo directo funciona sin extensión.");
      return json(await discover(db, userId, input, engine.fetcher, { minIntervalMs: engine.settings.intervalMs, webnovelIntervalMs: engine.settings.webnovelIntervalMs, signal: request.signal, foreground:true, readingWindow:input.readingWindow===true && typeof input.tabClient==="string" && input.tabClient ? input.tabClient : false }));
    }
    if (method === "POST" && route === "books") {
      const book = await createRemoteBook(db, userId, input);
      engine.wake();
      return json({ book }, 201);
    }
    if (method === "POST" && route === "import") return json({ book: await importChapters(db, userId, input) }, 201);
    if (method === "GET" && path[0] === "export" && path[1]) return await exportBook(request, engine, path[1], false);
    if (method === "GET" && url.pathname.startsWith("/print/")) return await exportBook(request, engine, decodeURIComponent(url.pathname.slice("/print/".length)), true);
    if (method === "POST" && path[0] === "repair" && path[1]) {
      const book = await getOwnedBook(db, userId, path[1]);
      if (!book) throw new AppError("No se encontr\xF3 esta obra.", 404, "not_found");
      if (!book.sourceUrl) throw new AppError("Los archivos importados no necesitan un conector web.");
      const chapters = await listChapterPage(db, userId, book.id, { limit: 500 });
      const source = chapters.find((chapter) => ["error", "suspect"].includes(chapter.status) && chapter.url.startsWith("https:"))?.url || chapters.find((chapter) => chapter.url.startsWith("https:"))?.url || book.sourceUrl;
      const page = await fetchHtml(source, engine.fetcher, { expectedOrigin: new URL(book.sourceUrl).origin });
      const candidates = repairCandidates(page.html);
      let proposal = candidates.length ? validateSelectors({ ...book.selectors, content: candidates[0].selector }) : null;
      let validation = null;
      if (proposal) {
        const extracted = extractDocument(page.html, page.url, proposal);
        if (extracted.charCount < 80) proposal = null;
        else validation = { charCount: extracted.charCount, paragraphs: (extracted.html.match(/<p[ >]/g) || []).length, sampleHtml: sanitizeHtml(extracted.html.slice(0, 12e3)).html };
      }
      await addEvent(db, book.id, "repair", proposal ? "Se prepar\xF3 una propuesta local para revisar; no se han cambiado las reglas." : "No se encontr\xF3 una propuesta fiable.");
      return json({ method: "rules", proposal, validation, candidates, aiEnabled: false, message: proposal ? "Propuesta sin aplicar. Revisa la muestra antes de guardar la regla." : "No encontramos una propuesta suficientemente clara." });
    }
    if (path[0] === "books" && path[1]) {
      const id2 = path[1], book = await getOwnedBook(db, userId, id2);
      if (!book) throw new AppError("No se encontr\xF3 esta obra en tu biblioteca local.", 404, "not_found");
      const sub = path[2], total = book.savedCount + book.pendingCount + book.failedCount + book.suspectCount + book.duplicateCount;
      if (method === "GET" && sub === "summary") return json({ book, chaptersTotal: total });
      if (method === "GET" && !sub) {
        const [chapters, events] = await Promise.all([listChapterPage(db, userId, id2, { limit: 500 }), listEvents(db, userId, id2)]);
        return json({ book, chapters, events, chaptersTotal: total, nextOffset: total > chapters.length ? chapters.length : null });
      }
      if (method === "GET" && sub === "chapters" && path[3]) {
        const chapter = await getOwnedChapter(db, userId, id2, path[3]);
        if (!chapter) throw new AppError("No se encontr\xF3 este cap\xEDtulo.", 404, "not_found");
        return json({ chapter });
      }
      if (method === "GET" && sub === "chapters") {
        const offset = Math.max(0, parseInt(url.searchParams.get("offset") || "0", 10) || 0), limit = Math.max(1, Math.min(500, parseInt(url.searchParams.get("limit") || "500", 10) || 500));
        const chapters = await listChapterPage(db, userId, id2, { offset, limit });
        return json({ chapters, total, nextOffset: offset + chapters.length < total ? offset + chapters.length : null });
      }
      if (method === "GET" && sub === "diagnostics") return json({ bookId: id2, sourceHost: book.sourceHost, connectorId: book.connectorId, connectorVersion: book.connectorVersion, status: book.status, counts: { saved: book.savedCount, pending: book.pendingCount, errors: book.failedCount, suspect: book.suspectCount, duplicates: book.duplicateCount }, lastError: book.lastError, generatedAt: (/* @__PURE__ */ new Date()).toISOString(), privacy: "No incluye el texto de la obra ni par\xE1metros del enlace." });
      if (method === "POST" && sub === "tick") {
        engine.wake();
        return json({ book, processed: 0, background: true });
      }
      if (method === "POST" && sub === "action") {
        if(input.action==="retry" && input.directWebnovel===true && book.connectorId==="webnovel" && book.status!=="collecting")detachIndex(tabKey(book.sourceUrl));
        if (input.action === "scanUpdates") return json({review:await engine.updates.run(id2,"scanUpdates")});
        const updated = input.action === "checkUpdates"
          ? await engine.updates.run(id2,"checkUpdates")
          : await bookAction(db, userId, id2, input, engine.fetcher);
        if(input.action==="pause" && (engine.webnovelChecks.has(id2) || updated.connectorId==="webnovel"))
          engine.jobs.get(id2)?.controller.abort(new AppError("Lectura detenida. Se conserva el progreso.",499,"aborted"));
        engine.wake();
        return json({ book: updated });
      }
      if (method === "POST" && sub === "selectors") return json({ book: await saveSelectors(db, userId, id2, input) });
      if (method === "POST" && sub === "order") return json({ book: await reorderChapters(db, userId, id2, input) });
      if (method==="POST" && sub==="forum-index") {
        const book=await attachForumIndex(db,userId,id2,input);
        engine.wake();
        return json({book});
      }
      if (method === "POST" && sub === "import") return json({ book: await importChapters(db, userId, { ...input, bookId: id2 }) }, 201);
      if (method === "DELETE" && !sub) {
        await deleteBook(db, userId, id2);
        return json({ ok: true });
      }
    }
    throw new AppError("Esta ruta no est\xE1 disponible.", 404, "not_found");
  } catch (error) {
    const known = error instanceof AppError;
    return json({ error: known ? error.message : "No se pudo completar la operaci\xF3n. Tu biblioteca local permanece guardada.", code: known ? error.code : "internal_error", ...(known && error.offerWindow ? {offerWindow:true} : {}), retryAfter: known ? error.retryAfter : void 0 }, known ? error.status : 500);
  }
}
const exportTasks=new Set();
function isExportRoute(url){
  return /^\/(?:api\/(?:anthology|export\/[^/]+)|print\/[^/]+)\/?$/.test(url.pathname);
}
export async function openExportSnapshot(file,path){
  const url=new URL(path,"http://127.0.0.1");
  if(isMainThread || !workerData?.exporting || !isExportRoute(url))throw Error("Operación no disponible");
  // Never call the main store initializer here. It recovers abandoned leases.
  const store=Object.assign(Object.create(DesktopStore.prototype),{
    sqlite:new DatabaseSync(file,{readOnly:true}),statements:new Map(),prepares:0,hits:0
  });
  store.db=store;
  try{
    store.sqlite.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=5000; PRAGMA cache_size=-8000; BEGIN");
    const response=await handleDesktopApi(new Request(url),{store});
    return {response,close:()=>store.sqlite.close()};
  }catch(error){store.sqlite.close();throw error;}
}
function streamExport(request,file){
  if(exportTasks.size>=2)throw new AppError("Ya hay dos exportaciones en curso.",503,"busy");
  const url=new URL(request.url);
  const worker=new Worker(new URL("./export-worker.mjs",import.meta.url),{
    workerData:{exporting:true,file,path:url.pathname+url.search}
  });
  return new Promise((resolve,reject)=>{
    let finished=false,stream,pending;
    const abort=()=>end(new AppError("Se interrumpió la exportación.",500,"export_failed"));
    const deadline=setTimeout(abort,30*60*1000);
    function end(error,cancelled=false){
      if(finished)return;
      finished=true;
      clearTimeout(deadline);
      exportTasks.delete(abort);
      request.signal.removeEventListener("abort",abort);
      if(!stream)reject(error||new Error("No se inició la exportación."));
      else if(!cancelled){
        if(error)stream.error(error);
        else stream.close();
      }
      pending?.();
      void worker.terminate();
    }
    exportTasks.add(abort);
    worker.once("error",abort);
    worker.once("exit",()=>{if(!finished)abort();});
    worker.on("message",message=>{
      if(finished)return;
      if(message.failed)return abort();
      if(message.done)return end();
      if(message.status){
        const body=new ReadableStream({
          start(controller){stream=controller;},
          pull(){
            if(finished)return;
            return new Promise(done=>{pending=done;worker.postMessage("pull");});
          },
          cancel(){end(null,true);}
        });
        resolve(new Response(body,{status:message.status,headers:message.headers}));
      }else if(message.block){
        stream.enqueue(message.block);
        const release=pending;
        pending=undefined;
        release?.();
      }
    });
    if(request.signal.aborted)abort();
    else request.signal.addEventListener("abort",abort,{once:true});
  });
}

async function exportBook(request, engine, id2, print) {
  const db = engine.store.db, book = await getOwnedBook(db, DESKTOP_USER, id2);
  if (!book) throw new AppError("La obra no existe en tu biblioteca local.", 404, "not_found");
  const url = new URL(request.url), requestedFormat = url.searchParams.get("format") || "epub";
  if (!print && !["epub", "txt", "json","md","docx"].includes(requestedFormat)) throw new AppError("El formato debe ser EPUB, TXT o JSON.");
  const format = requestedFormat;
  const completeness = exportCompleteness(book);
  if (completeness.partial && url.searchParams.get("allowPartial") !== "1") throw new AppError(completeness.message, 409, "partial_confirmation_required");
  const ids = await listChapterIds(db, DESKTOP_USER, id2);
  if (!ids.length) throw new AppError("Todav\xEDa no hay cap\xEDtulos para exportar.", 409, "empty");
  if (format === "epub" && ids.length > MAX_EPUB_CHAPTERS) throw new AppError("La obra supera la capacidad de un EPUB ZIP32. Utiliza TXT o JSON.", 413, "epub_limit");
  const source = orderedChapterSource(book, ids, (batch) => getOwnedChapterBatch(db, DESKTOP_USER, id2, batch), request.signal);
  const options = { exportedAt: (/* @__PURE__ */ new Date()).toISOString() };
  if(print || format==="docx"){
    const plan=await readingPlan(db,book,request,url.searchParams.get("model"));
    if(format==="docx" && !print) return new Response(toReadableStream(wordDocument(plan.entries,plan.source,readingParagraphs)),{headers:{...responseHeaders,"Content-Type":wordMime,"Content-Disposition":downloadDisposition(book.title+(url.searchParams.has("model")?" - Español latino":""),"docx")}});
    const nonce = crypto.randomUUID().replace(/-/g, "");
    return new Response(toReadableStream(streamPrintHtml(book, plan.source, { nonce,entries:plan.entries,allowPartial:url.searchParams.get("allowPartial")==="1" })), { headers: { ...responseHeaders, "Content-Type": "text/html;charset=utf-8", "Content-Security-Policy": `default-src 'none'; script-src 'nonce-${nonce}'; style-src 'unsafe-inline'; img-src 'none'; font-src 'none'; connect-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'` } });
  }
  const stream = format === "md" ? streamMarkdown(book,source) : format === "epub" ? streamEpub(book, source, options) : format === "txt" ? streamTxt(book, source, options) : streamJsonBackup(book, source, options);
  return new Response(toReadableStream(stream), { headers: { ...responseHeaders, "Content-Type": format === "md" ? "text/markdown;charset=utf-8" : format === "epub" ? "application/epub+zip" : format === "txt" ? "text/plain;charset=utf-8" : "application/json;charset=utf-8", "Content-Disposition": downloadDisposition(book.title, format), "X-FanMerge-Completeness": completeness.state } });
}

// desktop/public-fetch.ts
import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { Agent, request as httpsRequest } from "node:https";
import { Readable } from "node:stream";
import { createBrotliDecompress, createGunzip, createInflate } from "node:zlib";
function isPublicAddress(address) {
  if (isIP(address) === 4) {
    const [a, b] = address.split(".").map(Number);
    return !(a === 0 || a === 10 || a === 127 || a >= 224 || a === 169 && b === 254 || a === 172 && b >= 16 && b <= 31 || a === 192 && (b === 168 || b === 0) || a === 100 && b >= 64 && b <= 127 || a === 198 && (b === 18 || b === 19));
  }
  if (isIP(address) === 6) {
    const value2 = address.toLowerCase();
    return /^[23]/.test(value2) && !value2.startsWith("2001:db8:");
  }
  return false;
}
const dnsCache = new Map();
var agent = new Agent({ keepAlive: true, maxSockets: 12, maxFreeSockets: 6 });
var publicNodeFetch = async (input, init = {}) => {
  const raw = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
  const target = normalizePublicUrl(raw);
  enforceSourcePolicy(target);
  const url = new URL(target);
  if (init.method && init.method !== "GET") throw new AppError("El lector remoto solo solicita p\xE1ginas p\xFAblicas.", 400, "method");
  if (init.signal?.aborted) throw init.signal.reason;
  // All requests to the publisher go through the same authorization, robots,
  // redirect, deadline and rate controls. The browser never opens login pages.
  const publisher=hosts.has(url.hostname) && (url.pathname==="/robots.txt" || bookRoute(target) || catalogRoute(target));
  const envProxy=process.env.NODE_USE_ENV_PROXY==="1" && (process.env.HTTPS_PROXY || process.env.https_proxy);
  const phase = url.pathname==="/robots.txt" ? "reglas" : catalogRoute(target) ? "catálogo" : bookRoute(target)?.chapterId ? "capítulo" : "portada";
  const note=(client,status)=>{ if(publisher){
    webnovelEvent(phase,url.hostname,client,status);
    void log("WebNovel "+phase+" "+url.hostname+" "+client+" "+status);
  }};
  async function browserRead(){
    const key=tabKey(target);
    const link=tabBook(key);
    const manualTab=typeof init.readingWindow==="string" && phase==="catálogo";
    if(key && (manualTab || (link && phase==="capítulo"))) {
      const route=catalogRoute(target)||bookRoute(target);
      const cid=route.chapterId;
      if(!manualTab && !link.ids.has(cid))throw windowError("El índice no confirmó este capítulo como público. Vuelve a comprobar el índice.");
      const rules=robotsCache.get(url.origin);
      if(!rules || !robotsAllowed(rules.text,target))throw windowError("El sitio no permite esta lectura.");
      try{
        const info=await requestPage({client:manualTab?init.readingWindow:link.client,target,signal:init.signal,fail:windowError,catalog:manualTab,onVerification:init.onVerification,background:init.background===true});
        if(info.rate){note("complemento",429);return new Response(null,{status:429,headers:{"Retry-After":String(info.retry||120)}});}
        if(typeof info.url!=="string" || !robotsAllowed(rules.text,info.url) ||
           (manualTab && !catalogRoute(info.url)) || (!manualTab && bookRoute(info.url)?.chapterId!==cid))
            throw windowError("La pestaña no corresponde a la dirección solicitada.");
        const escaped=(!manualTab && cid)?[]:null;
        const data=tabDocument(info,{route,chapterId:cid,parse:v=>bookRoute(v)||catalogRoute(v),escape:escapeHtml,fail:windowError,escaped});
        if(!manualTab) link.seen=Date.now();
        note("complemento",info.background?"segundo plano":"página leída");
        const response=new Response(escaped?null:data,{headers:{"content-type":"text/html; charset=utf-8","cache-control":"private, no-store","x-fanmerge-reader":"FanMergeTab"}});
        if(escaped)tabParagraphs.set(response,{document:data,escaped,timing:info.timing,background:info.background===true,book:info.book,chapter:info.chapter,name:info.name,paragraphs:info.paragraphs});
        return response;
      }catch(error){
        note("complemento",init.signal?.aborted?"cancelada":error.message?.includes("volvió a empezar")?"verificación repetida":"sin lectura");
        if(init.signal?.aborted)throw init.signal.reason;
        if(error instanceof AppError)throw error;
        throw windowError("No se pudo validar el contenido de la pestaña de WebNovel.");
      }
    }
    return null;
  }
  // Explicit system proxies resolve the fixed publisher hosts themselves.
  if (publisher && envProxy) {
    const page=await browserRead();
    if(page) return page;
    const reply=await fetch(target,{...init,redirect:"manual"});
    note("directo",reply.status);
    return reply;
  }
  const dnsSignal = init.signal ? AbortSignal.any([init.signal, AbortSignal.timeout(1e4)]) : AbortSignal.timeout(1e4);
  const cached = dnsCache.get(url.hostname);
  const hit = cached && cached.until > Date.now();
  const answers = hit ? cached.answers : await new Promise((resolve3, reject) => {
    const abort = () => reject(dnsSignal.reason);
    dnsSignal.addEventListener("abort", abort, { once: true });
    lookup(url.hostname, { all: true, verbatim: true }).then(resolve3, reject).finally(() => dnsSignal.removeEventListener("abort", abort));
  });
  if (!answers.length || answers.some((answer) => !isPublicAddress(answer.address))) throw new AppError("La direcci\xF3n de esta fuente no es p\xFAblica.", 403, "private_address");
  if (init.signal?.aborted) throw init.signal.reason;
  if (!hit) {
    if (dnsCache.size >= 128) dnsCache.delete(dnsCache.keys().next().value);
    dnsCache.set(url.hostname,{answers,until:Date.now()+60000});
  }
  if (publisher) {
    const page=await browserRead();
    if(page) return page;
  }
  const headers = Object.fromEntries(new Headers(init.headers).entries());
  headers["accept-encoding"] = "gzip, br, deflate";
  const pinnedLookup = ((_hostname, options, callback) => {
    if (options && typeof options === "object" && "all" in options && options.all) callback(null, answers);
    else callback(null, answers[0].address, answers[0].family);
  });
  return new Promise((resolve3, reject) => {
    const req = httpsRequest(url, { method: "GET", headers, agent, lookup: pinnedLookup, signal: init.signal ?? void 0 }, (incoming) => {
      const responseHeaders2 = new Headers();
      for (const [key2, value2] of Object.entries(incoming.headers)) {
        if (value2 !== void 0) responseHeaders2.set(key2, Array.isArray(value2) ? value2.join(", ") : value2);
      }
      const encoding = (responseHeaders2.get("content-encoding") || "").toLowerCase();
      const decoder = encoding === "gzip" ? createGunzip() : encoding === "br" ? createBrotliDecompress() : encoding === "deflate" ? createInflate() : null;
      if (encoding && encoding !== "identity" && !decoder) {
        incoming.destroy();
        reject(new AppError("No se reconoce la compresi\xF3n de esta fuente.", 422, "encoding"));
        return;
      }
      const stream = decoder ? incoming.pipe(decoder) : incoming;
      if (decoder) {
        incoming.once("error", (error) => decoder.destroy(error));
        responseHeaders2.delete("content-encoding");
        responseHeaders2.delete("content-length");
      }
      const body = Readable.toWeb(stream);
      const status = incoming.statusCode || 502;
      note("directo",status);
      resolve3(new Response([204, 205, 304].includes(status) ? null : body, { status, headers: responseHeaders2 }));
    });
    req.once("error", reject);
    req.end();
  });
};
function createReadCache(fetcher, maxBytes = 16 * 1024 * 1024, ttlMs = 12e4) {
  const entries2 = /* @__PURE__ */ new Map();
  let size = 0;
  return async (input, init) => {
    if (init?.signal?.aborted) throw init.signal.reason;
    const key2 = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    // Never cache WebNovel challenges, redirects, or chapter payloads. The
    // public chapter is already saved in SQLite. Skip cloning the HTTP stream.
    if(hosts.has(new URL(key2).hostname))return fetcher(input,init);
    const entry = entries2.get(key2);
    if (entry && Date.now() - entry.at < ttlMs) return new Response(entry.bytes.slice(), { status: entry.status, headers: entry.headers });
    if (entry) {
      size -= entry.bytes.byteLength;
      entries2.delete(key2);
    }
    const response = await fetcher(input, init);
    if (response.status === 200 && !catalogRoute(key2) && !/no-store|private/i.test(response.headers.get("cache-control") || "") && /(text\/html|application\/xhtml\+xml)/i.test(response.headers.get("content-type") || "") && !response.headers.has("set-cookie")) {
      const clone2 = response.clone();
      void readBoundedBody(clone2, 2 * 1024 * 1024, init?.signal || void 0).then((bytes) => {
        const existing = entries2.get(key2);
        if (existing) size -= existing.bytes.byteLength;
        entries2.delete(key2);
        while ((size + bytes.byteLength > maxBytes || entries2.size >= 128) && entries2.size) {
          const oldest = entries2.keys().next().value;
          size -= entries2.get(oldest).bytes.byteLength;
          entries2.delete(oldest);
        }
        if (bytes.byteLength <= maxBytes) {
          entries2.set(key2, { at: Date.now(), bytes, status: response.status, headers: [...response.headers.entries()] });
          size += bytes.byteLength;
        }
      }).catch(() => {
      });
    }
    return response;
  };
}

// desktop/server.ts
var mime = { ".html": "text/html;charset=utf-8", ".js": "text/javascript;charset=utf-8", ".mjs": "text/javascript;charset=utf-8", ".css": "text/css;charset=utf-8", ".svg": "image/svg+xml", ".ico": "image/x-icon", ".png": "image/png", ".woff2": "font/woff2", ".json": "application/json" };
function constantEqual(value2, expected) {
  const a = Buffer.from(value2), b = Buffer.from(expected);
  return a.length === b.length && timingSafeEqual(a, b);
}
async function bodyBytes(request) {
  if (Number(request.headers["content-length"] || 0) > 4 * 1024 * 1024) throw new Error("body_too_large");
  const parts = [];
  let size = 0;
  for await (const part of request) {
    const bytes = Buffer.isBuffer(part) ? part : Buffer.from(part);
    size += bytes.length;
    if (size > 4 * 1024 * 1024) throw new Error("body_too_large");
    parts.push(bytes);
  }
  return new Uint8Array(Buffer.concat(parts));
}
async function startDesktopServer(options) {
  const store = new DesktopStore(join(options.dataDirectory, "library.sqlite"), options.schemaPath);
  const engine = new DesktopEngine(store, createReadCache(options.fetcher || publicNodeFetch), options.dataDirectory);
  const launchToken = options.launchToken || randomBytes(32).toString("hex");
  const sessions = /* @__PURE__ */ new Map();
  let origin = "", closing;
  const baseHeaders = { "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer", "Cross-Origin-Resource-Policy": "same-origin", "Cache-Control": "no-store", "Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'self'; worker-src 'self' blob:; base-uri 'none'; frame-ancestors 'none'" };
  const close = () => closing ??= (async () => {
    for(const cancel of exportTasks)cancel();
    closeTabs();
    await engine.stop();
    await new Promise((resolveClose) => {
      server.close(() => resolveClose());
      server.closeIdleConnections();
    });

    agent.destroy();
    closeTurbo();
    store.close();
    options.onClosed?.();
  })();
  const server = createServer(async (request, response) => {
    try {
      for (const [key2, value2] of Object.entries(baseHeaders)) response.setHeader(key2, value2);
      const port=new URL(origin).port;
      const allowedHost=request.headers.host;
      if(allowedHost!=="127.0.0.1:"+port && allowedHost!=="localhost:"+port){
        response.writeHead(403).end("Host no permitido");
        return;
      }
      const panelOrigin="http://"+allowedHost;
      const url=new URL(request.url||"/",panelOrigin);
      if(url.origin!==panelOrigin){
        response.writeHead(403).end("Origen no permitido");
        return;
      }
      const suppliedOrigin = request.headers.origin, fetchSite = request.headers["sec-fetch-site"];
      if (suppliedOrigin!==undefined && suppliedOrigin!==panelOrigin || fetchSite && fetchSite !== "same-origin" && fetchSite !== "none") {
        response.writeHead(403).end("La solicitud debe salir de FanMerge en este equipo.");
        return;
      }
      if (url.pathname === "/api/health" && request.method === "GET") {
        response.setHeader("Content-Type", "application/json");
        response.end(JSON.stringify({ service: "fanmerge-desktop", version: DESKTOP_VERSION }));
        return;
      }
      if (url.pathname === "/launch" && request.method === "GET") {
        if (!constantEqual(url.searchParams.get("token") || "", launchToken)) {
          response.writeHead(403).end("Reabre FanMerge desde su acceso directo.");
          return;
        }
        const session = randomBytes(32).toString("hex");
        sessions.set(session, Date.now() + 24 * 60 * 60 * 1e3);
        if (sessions.size > 20) sessions.delete(sessions.keys().next().value);
        response.setHeader("Set-Cookie", `fanmerge_session=${session}; HttpOnly; SameSite=Strict; Path=/; Max-Age=86400`);
        response.writeHead(303, { Location: "/" }).end();
        return;
      }
      const cookie = (request.headers.cookie || "").split(";").map((value2) => value2.trim()).find((value2) => value2.startsWith("fanmerge_session="))?.slice("fanmerge_session=".length) || "";
      const bearer=/^Bearer ([0-9a-f]+)$/.exec(request.headers.authorization||"")?.[1];
      const localCLI=!!bearer && constantEqual(bearer,launchToken) && !fetchSite && !suppliedOrigin;
      const session=(sessions.get(cookie)||0)>Date.now();
      const mutating=!["GET","HEAD"].includes(request.method);
      if (mutating && suppliedOrigin!==panelOrigin && !localCLI) {
        response.writeHead(403).end("Falta el origen local autorizado.");
        return;
      }
      const authorized=session || (!!bearer && constantEqual(bearer,launchToken));
      if (!authorized) {
        response.writeHead(401, { "Content-Type": "application/json;charset=utf-8" }).end(JSON.stringify({ error: "Reabre FanMerge desde el acceso directo de tu PC para recuperar la sesi\xF3n local.", code: "local_session_required" }));
        return;
      }
      if (closing) {
        response.writeHead(503).end("El motor se est\xE1 cerrando.");
        return;
      }
      if (url.pathname.startsWith("/api/") || url.pathname.startsWith("/print/")) {
        const headers = new Headers();
        for (const [key2, value2] of Object.entries(request.headers)) if (value2 !== void 0) headers.set(key2, Array.isArray(value2) ? value2.join(", ") : value2);
        const controller = new AbortController();
        response.once("close", () => {
          if (!response.writableEnded) controller.abort();
        });
        const body = ["GET", "HEAD"].includes(request.method || "GET") ? void 0 : await bodyBytes(request);
        const webRequest = new Request(url, { method: request.method, headers, body, signal: controller.signal });
        const result = await handleDesktopApi(webRequest, engine, () => {
          void close();
        });
        response.statusCode = result.status;
        result.headers.forEach((value2, key2) => response.setHeader(key2, value2));
        if (result.body) await pipeline(Readable2.fromWeb(result.body), response);
        else response.end();
        return;
      }
      if (request.method !== "GET" && request.method !== "HEAD") {
        response.writeHead(405).end();
        return;
      }
      const root = resolve(options.uiDirectory), requested = decodeURIComponent(url.pathname);
      const path = resolve(root, "." + (requested === "/" ? "/index.html" : requested));
      if (!path.startsWith(root + sep)) {
        response.writeHead(404).end();
        return;
      }
      const file = path;
      try {
        if (!(await stat(file)).isFile()) throw new Error();
      } catch {
        response.writeHead(404).end("Archivo no encontrado");
        return;
      }
      response.setHeader("Content-Type", mime[extname(file)] || "application/octet-stream");
      const data = await readFile(file);
      response.setHeader("Content-Length", data.length);
      if (request.method === "HEAD") response.end();
      else response.end(data);
    } catch (error) {
      if (!response.headersSent) {
        response.statusCode = error instanceof Error && error.message === "body_too_large" ? 413 : 500;
        response.setHeader("Content-Type", "application/json");
        response.end(JSON.stringify({ error: "No se pudo completar la solicitud local." }));
      } else response.destroy();
    }
  });
  server.requestTimeout = 45e3;
  server.headersTimeout = 1e4;
  await new Promise((resolveListen, reject) => {
    server.once("error", reject);
    server.listen(options.port || 0, "127.0.0.1", () => resolveListen());
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Local address unavailable");
  origin = `http://127.0.0.1:${address.port}`;
  if (options.startEngine !== false) engine.start();
  return { origin, launchToken, engine, store, server, close };
}

// desktop/server-entry.ts
var args = process.argv.slice(2);
var value = (name) => {
  const index2 = args.indexOf(name);
  return index2 >= 0 ? args[index2 + 1] : void 0;
};
var applicationDirectory = dirname2(fileURLToPath(import.meta.url));
var defaultDirectory = process.platform === "win32" ? join2(process.env.LOCALAPPDATA || join2(homedir(), "AppData", "Local"), "FanMerge", "data") : process.platform === "darwin" ? join2(homedir(), "Library", "Application Support", "FanMerge") : join2(process.env.XDG_DATA_HOME || join2(homedir(), ".local", "share"), "fanmerge");
var dataDirectory = resolve2(value("--data-dir") || defaultDirectory);
var statePath = join2(dataDirectory, "engine-state.json");
var lockPath = join2(dataDirectory, "engine.lock");
var logPath = join2(dataDirectory, "engine.log");
var delay = (ms) => new Promise((resolveDelay) => setTimeout(resolveDelay, ms));
async function log(message) {
  await appendFile(logPath, `${(/* @__PURE__ */ new Date()).toISOString()} ${message}
`, { mode: 384 }).catch(() => {
  });
}
async function readInstance() {
  try {
    const data = JSON.parse(await readFile2(statePath, "utf8"));
    return Number.isInteger(data.pid) && data.pid > 0 && data.pid <= 2147483647 && Number.isInteger(data.port) && data.port > 0 && data.port < 65536 && typeof data.launchToken === "string" && /^[a-f0-9]{64}$/.test(data.launchToken) ? data : null;
  } catch {
    return null;
  }
}
async function liveInstance() {
  const instance = await readInstance();
  if (!instance) return null;
  try {
    const response = await fetch(`http://127.0.0.1:${instance.port}/api/desktop/status`, { headers: { Authorization: `Bearer ${instance.launchToken}` }, signal: AbortSignal.timeout(1500) });
    const data = await response.json();
    return response.ok && typeof data.version === "string" ? { ...instance, version: data.version } : null;
  } catch {
    return null;
  }
}
function processIsRunning(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code === "EPERM";
  }
}
async function exists(path) {
  try {
    await access(path);
    return true;
  } catch {
    return false;
  }
}
async function lockSnapshot() {
  let handle;
  try {
    handle = await open(lockPath, "r");
    const info = await handle.stat();
    return { text: info.size <= 4096 ? await handle.readFile("utf8") : null, dev: info.dev, ino: info.ino, mtimeMs: info.mtimeMs, size: info.size };
  } catch (error) {
    if (error.code === "ENOENT") return null;
    return { text: null, dev: -1, ino: -1, mtimeMs: -1, size: -1 };
  } finally {
    await handle?.close().catch(() => {
    });
  }
}
function sameLock(a, b) {
  return !!b && a.text !== null && a.text === b.text && a.dev === b.dev && a.ino === b.ino && a.mtimeMs === b.mtimeMs && a.size === b.size;
}
function deadProcess(pid) {
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    return error.code === "ESRCH";
  }
}
async function startupGuard() {
  const canonical = await realpath(dataDirectory);
  const identity = process.platform === "win32" ? canonical.toLowerCase() : canonical;
  const port = 49152 + createHash("sha256").update(identity).digest().readUInt16BE(0) % 16384;
  const guard = createGuardServer((socket) => socket.destroy());
  guard.maxConnections = 1;
  await new Promise((resolveGuard, reject) => {
    guard.once("error", reject);
    guard.listen({ host: "127.0.0.1", port, exclusive: true }, () => resolveGuard());
  });
  guard.unref();
  return guard;
}
async function releaseGuard(guard) {
  if (guard.listening) await new Promise((resolveGuard) => guard.close(() => resolveGuard()));
}
async function claimLock() {
  const text = JSON.stringify({ pid: process.pid, startedAt: (/* @__PURE__ */ new Date()).toISOString(), nonce: randomBytes2(16).toString("hex") });
  const candidate = lockPath + "." + process.pid + "." + randomBytes2(8).toString("hex") + ".tmp";
  await writeFile(candidate, text, { flag: "wx", mode: 384 });
  try {
    for (let attempt = 0; attempt < 16; attempt++) {
      const before2 = await lockSnapshot();
      if (before2) {
        let pid;
        try {
          const parsed = JSON.parse(before2.text || "");
          if (Number.isInteger(parsed.pid) && parsed.pid > 0 && parsed.pid <= 2147483647) pid = parsed.pid;
        } catch {
        }
        if (pid === void 0) {
          if (attempt < 15) {
            await delay(300);
            continue;
          }
          throw new Error("El registro de otra instancia est\xE1 incompleto o no se puede leer. No se ha abierto ni modificado la biblioteca.");
        }
        if (!deadProcess(pid)) throw new Error("Otra instancia de FanMerge est\xE1 iniciando o cerrando. Espera y vuelve a abrirla.");
        if (!sameLock(before2, await lockSnapshot()) || !deadProcess(pid)) continue;
        try {
          await unlink(lockPath);
        } catch (error) {
          if (error.code === "ENOENT") continue;
          throw error;
        }
      }
      try {
        await link(candidate, lockPath);
        return text;
      } catch (error) {
        if (error.code !== "EEXIST") throw error;
      }
    }
    throw new Error("No se pudo reservar esta biblioteca. Espera y vuelve a abrir FanMerge.");
  } finally {
    await unlink(candidate).catch(() => {
    });
  }
}
async function openPanel(instance) {
  const url = `http://127.0.0.1:${instance.port}/launch?token=${instance.launchToken}`;
  let executable, parameters = [];
  if (process.platform === "win32") {
    const candidates = [process.env["ProgramFiles(x86)"] && join2(process.env["ProgramFiles(x86)"], "Microsoft", "Edge", "Application", "msedge.exe"), process.env.ProgramFiles && join2(process.env.ProgramFiles, "Microsoft", "Edge", "Application", "msedge.exe"), process.env.LOCALAPPDATA && join2(process.env.LOCALAPPDATA, "Microsoft", "Edge", "Application", "msedge.exe"), process.env.ProgramFiles && join2(process.env.ProgramFiles, "Google", "Chrome", "Application", "chrome.exe")].filter((path) => !!path);
    for (const candidate of candidates) {
      try {
        await access(candidate);
        executable = candidate;
        parameters = [`--app=${url}`, "--new-window"];
        break;
      } catch {
      }
    }
    if (!executable) {
      executable = "rundll32.exe";
      parameters = ["url.dll,FileProtocolHandler", url];
    }
  } else if (process.platform === "darwin") {
    executable = "open";
    parameters = [url];
  } else {
    executable = "xdg-open";
    parameters = [url];
  }
  const child = spawn(executable, parameters, { detached: true, stdio: "ignore", windowsHide: true });
  child.once("error", () => {
    void log("No se pudo abrir el panel. Vuelve a ejecutar el acceso directo de FanMerge.");
  });
  child.unref();
}
function olderDesktop(version) {
  const parts = /^(\d+)\.(\d+)\.(\d+)(?:-[a-zA-Z0-9.-]+)?$/.exec(version);
  if (!parts) return false;
  const current = DESKTOP_VERSION.split("-")[0].split(".").map(Number);
  for (const [i, value] of current.entries()) {
    const other = Number(parts[i + 1]);
    if (other !== value) return other < value;
  }
  return false;
}
async function stopDesktop(existing) {
  const closingInstance = existing || await readInstance();
  if (!closingInstance || !processIsRunning(closingInstance.pid)) {
    console.log("FanMerge no est\xE1 activo.");
    return;
  }
  if (existing) {
    const response = await fetch(`http://127.0.0.1:${existing.port}/api/desktop/shutdown`, { method: "POST", headers: { Authorization: `Bearer ${existing.launchToken}`, "Content-Type": "application/json" }, body: "{}", signal: AbortSignal.timeout(5e3) });
    if (!response.ok && response.status !== 503) throw new Error("No se pudo solicitar el cierre. Cierra el motor desde su panel.");
  }
  for (let attempt = 0; attempt < 100; attempt++) {
    await delay(400);
    // On Windows the executable stays locked until the old process actually exits.
    if (!processIsRunning(closingInstance.pid) || (process.platform !== "win32" && !await exists(statePath) && !await exists(lockPath))) {
      console.log("FanMerge cerrado.");
      return;
    }
  }
  throw new Error("El motor sigue cerrando una operación. Espera unos segundos antes de actualizar.");
}
async function main() {
  await mkdir(dataDirectory, { recursive: true, mode: 448 });
  try {
    if ((await stat2(logPath)).size > 1024 * 1024) await rename(logPath, logPath + ".1");
  } catch {
  }
  const existing = await liveInstance();
  if (args.includes("--stop-for-update")) {
    if (existing && existing.version !== DESKTOP_VERSION && !olderDesktop(existing.version)) {
      throw new Error("Ya está activo FanMerge " + existing.version + ". Usa la versión más reciente de la aplicación.");
    }
    return stopDesktop(existing);
  }
  if (args.includes("--stop")) return stopDesktop(existing);
  if (existing) {
    if (!args.includes("--open") || !olderDesktop(existing.version)) {
      if (args.includes("--open")) await openPanel(existing);
      console.log("FanMerge ya está activo.");
      return;
    }
    await log("Actualizando el motor de " + existing.version + " a " + DESKTOP_VERSION + ".");
    await stopDesktop(existing);
  }
  let guard;
  for (let attempt = 0; attempt < 16; attempt++) {
    try {
      guard = await startupGuard();
      break;
    } catch (error) {
      if (error.code !== "EADDRINUSE") throw error;
      const started = await liveInstance();
      if (started) {
        if (olderDesktop(started.version)) throw new Error("Se inició una versión anterior. Cierra FanMerge y abre la carpeta de la nueva versión.");
        if (args.includes("--open")) await openPanel(started);
        console.log("FanMerge ya est\xE1 activo.");
        return;
      }
      if (attempt < 15) await delay(300);
    }
  }
  if (!guard) throw new Error("No se pudo reservar el acceso exclusivo a esta biblioteca local. Otra instancia est\xE1 iniciando o cerrando, o su reserva local est\xE1 ocupada.");
  let owned;
  const cleanup = async () => {
    const ownText = owned;
    owned = void 0;
    try {
      if (ownText && (await lockSnapshot())?.text === ownText) {
        await unlink(statePath).catch(() => {
        });
        await unlink(lockPath).catch(() => {
        });
      }
    } finally {
      await releaseGuard(guard);
    }
  };
  try {
    owned = await claimLock();
    const launchToken = randomBytes2(32).toString("hex");
    const runtime = await startDesktopServer({ dataDirectory, uiDirectory: join2(applicationDirectory, "ui"), schemaPath: join2(applicationDirectory, "schema.sql"), launchToken, onClosed: () => {
      void cleanup().then(() => log("Motor cerrado."));
    } });
    const instance = { pid: process.pid, port: Number(new URL(runtime.origin).port), launchToken, startedAt: (/* @__PURE__ */ new Date()).toISOString(), version: DESKTOP_VERSION };
    await writeFile(statePath, JSON.stringify(instance), { mode: 384 });
    await log(`FanMerge ${DESKTOP_VERSION} iniciado. Biblioteca local abierta.`);
    console.log(`FanMerge ${DESKTOP_VERSION} activo en este equipo. Usa --stop para cerrarlo.`);
    if (args.includes("--open")) await openPanel(instance);
    for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => {
      void runtime.close();
    });
  } catch (error) {
    await cleanup();
    throw error;
  }
}
if (!isMainThread && !workerData?.exporting) {
  parentPort.on("message", args => {
    try { parentPort.postMessage({ok:true,value:extractDocument(...args)}); }
    catch(error) { parentPort.postMessage({ok:false,message:error.message}); }
  });
} else if(isMainThread)main().catch(async (error) => {
  const message = error instanceof Error ? error.message : "No se pudo iniciar FanMerge.";
  await log(message);
  console.error(message);
  process.exitCode = 1;
});
