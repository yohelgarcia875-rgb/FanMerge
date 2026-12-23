import { spawn } from 'node:child_process';
import { join } from 'node:path';

const HOUR = 3600_000;
const PERIOD = 6 * HOUR;

// Only static text is passed to the Windows notification area. The library
// keeps the notice if the system suppresses notifications or the UI is closed.
function notifyDesktop() {
  if (process.platform !== 'win32' || !process.env.SystemRoot) return;
  const exe = join(process.env.SystemRoot, 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe');
  const command = [
    "$ErrorActionPreference='Stop'",
    "Add-Type -AssemblyName System.Windows.Forms",
    "Add-Type -AssemblyName System.Drawing",
    "$icon=New-Object System.Windows.Forms.NotifyIcon",
    "try { $icon.Icon=[System.Drawing.SystemIcons]::Information; $icon.Text='FanMerge'; $icon.Visible=$true; $icon.ShowBalloonTip(8000,'FanMerge','Hay capítulos nuevos. Abre la biblioteca para descargarlos.',[System.Windows.Forms.ToolTipIcon]::Info); Start-Sleep -Seconds 10 } finally { $icon.Dispose() }"
  ].join('; ');
  try {
    const child=spawn(exe,['-NoLogo','-NoProfile','-NonInteractive','-Command',command],{stdio:'ignore',windowsHide:true,timeout:18000});
    child.on('error',()=>{});
    child.unref();
  } catch { /* In-app notices are independent of the Windows shell. */ }
}

export function rememberIndex(store, id) {
  const now=Date.now();
  store.statement(`INSERT OR REPLACE INTO fm_chapter_updates
    (book_id,checked_at,next_at) SELECT id,?,? FROM fm_books WHERE id=?`).run(now,now+PERIOD,id);
}

export class ChapterUpdates {
  constructor(engine, userId, action, AppError) {
    this.engine=engine;
    this.store=engine.store;
    this.owner=userId;
    this.action=action;
    this.AppError=AppError;
    this.active=new Map();
    // Let the desktop finish startup or a rapid restart before opening remote connections.
    this.nextPoll=Date.now()+3000;
    this.lastNotice=0;
    this.store.sqlite.exec(`CREATE TABLE IF NOT EXISTS fm_chapter_updates (
      book_id TEXT PRIMARY KEY REFERENCES fm_books(id) ON DELETE CASCADE,
      checked_at INTEGER, next_at INTEGER NOT NULL, available INTEGER NOT NULL DEFAULT 0,
      first_title TEXT NOT NULL DEFAULT '', partial INTEGER NOT NULL DEFAULT 0, error TEXT
    )`);
  }
  status() {
    return this.store.statement(`SELECT w.book_id AS id, b.title, w.available AS count, w.first_title AS firstTitle,
      w.checked_at AS checkedAt, w.partial, w.error FROM fm_chapter_updates w JOIN fm_books b ON b.id=w.book_id
      WHERE b.user_id=? AND b.connector_id<>'local-import' ORDER BY w.checked_at DESC,b.id`).all(this.owner);
  }
  tick() {
    const now=Date.now();
    const engine=this.engine;
    if (now<this.nextPoll || this.active.size || !engine.settings.autoCheck ||
        engine.settings.paused || engine.stopping || engine.jobs.size || engine.imports.size) return;
    this.nextPoll=now+10000;
    const row=this.store.statement(`SELECT b.id FROM fm_books b LEFT JOIN fm_chapter_updates w ON b.id=w.book_id
      LEFT JOIN fm_host_schedule host ON host.host=b.source_host
      WHERE b.user_id=? AND b.connector_id<>'local-import' AND b.source_url LIKE 'https://%'
      AND b.status IN ('ready','attention') AND b.discovery_mode IN ('toc','chain')
      AND COALESCE(w.next_at,0)<=? AND COALESCE(host.next_allowed_at,0)<=?
      AND NOT EXISTS (SELECT 1 FROM fm_chapters c WHERE c.book_id=b.id AND c.status IN ('pending','fetching'))
      ORDER BY COALESCE(w.next_at,0),b.updated_at DESC,b.id LIMIT 1`).get(this.owner,now,now);
    if (row) void this.run(row.id,'scanUpdates',true).catch(()=>{ /* Retry time and reason are stored per book. */ });
  }
  run(id,action,automatic=false) {
    const current=this.active.get(id);
    if (current) {
      if (action===current.action) return current.promise;
      throw new this.AppError('Hay una revisión en curso. Espera un momento y vuelve a intentarlo.',409,'review_busy');
    }
    const controller=new AbortController();
    const signal=AbortSignal.any([controller.signal,this.engine.shutdown.signal]);
    const promise=this.perform(id,action,automatic,signal).finally(()=>this.active.delete(id));
    this.active.set(id,{action,automatic,controller,promise});
    return promise;
  }
  async perform(id,action,automatic,signal) {
    const preview=action==='scanUpdates';
    const db=this.store;
    try {
      const result=await this.action(db.db,this.owner,id,{action},this.engine.fetcher,{
        signal,minIntervalMs:this.engine.settings.intervalMs
      });
      if (!preview) {
        rememberIndex(db,id);
        return result;
      }
      if (signal.aborted) throw signal.reason;
      const before=db.statement("SELECT available FROM fm_chapter_updates WHERE book_id=?").get(id);
      const now=Date.now();
      const saved=db.statement(`INSERT OR REPLACE INTO fm_chapter_updates
        (book_id,checked_at,next_at,available,first_title,partial)
        SELECT id,?,?,?,?,? FROM fm_books WHERE id=? AND user_id=? AND updated_at=?`)
        .run(now,now+PERIOD,result.count,result.firstTitle,Number(result.partial),id,this.owner,result.version);
      if (!saved.changes) throw new this.AppError('La historia cambió durante la revisión. Vuelve a comprobarla.',409,'changed');
      if (automatic && result.count>(before?.available || 0) && now-this.lastNotice>60000) {
        this.lastNotice=now;
        notifyDesktop();
      }
      return result;
    } catch (error) {
      if (!signal.aborted && error.code!=='changed' && error.code!=='not_found') {
        const wait=Math.max(error.status===403 ? PERIOD : HOUR, (error.retryAfter || 0)*1000);
        // A transient failure must never clear an already confirmed notice.
        db.statement(`INSERT INTO fm_chapter_updates(book_id,next_at,error)
          SELECT id,?,? FROM fm_books WHERE id=? AND user_id=?
          ON CONFLICT(book_id) DO UPDATE SET next_at=excluded.next_at,error=excluded.error`)
          .run(Date.now()+wait,String(error.message || 'Falló la consulta del índice.').slice(0,350),id,this.owner);
      }
      throw error;
    }
  }
  pause() {
    for (const op of this.active.values()) if (op.automatic) op.controller.abort();
  }
  stop() {
    return Promise.allSettled([...this.active.values()].map(op=>op.promise));
  }
}
