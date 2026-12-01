// One machine's side of the sync. It keeps, per key, the value it last agreed
// on with the hub plus that change's sequence number ("record"), and a stat
// cache so unchanged files are never re-read. Local changes are proposed
// against the record; incoming changes are applied only when the local file
// still matches the record.
//
// Conflicts (a local edit the hub hasn't seen, plus an incoming change):
//   text on both sides with a known base -> 3-way merge, the result is proposed
//   otherwise -> the local file goes to the backup folder, the incoming one wins
// A key with no record is "fresh" (first sync of a folder here): the shared
// copy wins over a differing local file (backed up), local-only files go up,
// and nothing is deleted. A remote delete moves the local file into the
// backup folder rather than erasing it.
import { Database } from 'bun:sqlite';
import { cpSync, existsSync, mkdirSync, promises as fs, readdirSync, renameSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { diff3Merge } from 'node-diff3';
import {
  ABSENT, TEXT_MAX, contentValue, hashFile, hashBytes, hashOf, isContent, isText, linkValue, lstat, modeFor,
  prune, statKey, tempPath, throughLink, tilde, untilde, type Value,
} from './files.ts';
import type { Changes, Entry, Proposal, Verdict } from './hub.ts';

export interface Link {
  propose(p: Proposal): Promise<Verdict>;
  upload(hash: string, path: string): Promise<boolean>;
  // Write the bytes for hash to dst; false if unavailable or they don't match.
  download(hash: string, key: string, dst: string): Promise<boolean>;
}

export type Folder = { name: string; rel: string };
export type NodeOptions = {
  dir: string; // state directory
  home: string;
  backupDir: string;
  folders: () => Folder[];
  ignored: (key: string, dir: boolean) => boolean;
  log: (...a: unknown[]) => void;
};

type Rec = { value: Value; seq: number }; // value "D" = known deleted (not fresh)

const RETRY_MS = 3000;
const split = (s: string) => s.split(/(?<=\n)/);
const like = (prefix: string) => prefix.replace(/[\\%_]/g, '\\$&') + '/%';

export class Node {
  readonly db: Database;
  link?: Link;
  private queue: Promise<unknown> = Promise.resolve();
  private pending = new Map<string, Entry>();
  private retry?: ReturnType<typeof setTimeout>;
  private retryMs = RETRY_MS;
  private stamp = '';
  private notes = new Map<string, string[]>();
  private noteTimer?: ReturnType<typeof setTimeout>;
  private warned = new Set<string>();

  constructor(private o: NodeOptions) {
    mkdirSync(o.dir, { recursive: true });
    this.db = new Database(join(o.dir, 'state.db'), { create: true, strict: true });
    this.db.run('PRAGMA journal_mode = WAL');
    this.db.run('PRAGMA synchronous = NORMAL');
    this.db.run('CREATE TABLE IF NOT EXISTS rec (key TEXT PRIMARY KEY, value TEXT NOT NULL, seq INTEGER NOT NULL)');
    this.db.run('CREATE TABLE IF NOT EXISTS stat (key TEXT PRIMARY KEY, sk TEXT NOT NULL, value TEXT NOT NULL)');
    this.db.run('CREATE TABLE IF NOT EXISTS base (key TEXT PRIMARY KEY, value TEXT NOT NULL, data BLOB NOT NULL)');
    this.db.run('CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)');
  }

  meta(k: string): string | undefined {
    return (this.db.query('SELECT v FROM meta WHERE k = ?').get(k) as { v: string } | null)?.v;
  }
  setMeta(k: string, v: string) {
    this.db.run('INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)', [k, v]);
  }

  // A different hub: every key becomes fresh again (re-proposed, nothing deleted).
  adoptEpoch(epoch: string) {
    if (this.meta('epoch') === epoch) return false;
    this.db.run('DELETE FROM rec');
    this.db.run('DELETE FROM base');
    this.setMeta('epoch', epoch);
    this.setMeta('seq', '0');
    this.pending.clear();
    return true;
  }

  // Ask for the full index on the next exchange (a folder or ignore rule changed).
  get needFull() {
    return this.meta('full') === '1';
  }
  set needFull(v: boolean) {
    this.setMeta('full', v ? '1' : '0');
  }

  // Serialize every pass: incoming and local changes never interleave.
  run<T>(fn: () => Promise<T> | T): Promise<T> {
    const next = this.queue.then(fn, fn).finally(() => {
      if (this.notes.size && !this.noteTimer) this.noteTimer = setTimeout(() => this.flushNotes(), 500);
    });
    this.queue = next.catch(() => {});
    return next;
  }

  private note(kind: string, key: string) {
    const list = this.notes.get(kind) ?? [];
    list.push(key);
    this.notes.set(kind, list);
  }

  private flushNotes() {
    this.noteTimer = undefined;
    for (const [kind, keys] of this.notes) {
      this.o.log(`[${kind}] ${keys.length}: ${keys.slice(0, 5).join(', ')}${keys.length > 5 ? ', …' : ''}`);
    }
    this.notes.clear();
  }

  private warn(msg: string) {
    if (this.warned.has(msg)) return;
    this.warned.add(msg);
    this.o.log(msg);
  }

  // ---------- keys and paths ----------

  private folderOf(key: string): Folder | undefined {
    for (const f of this.o.folders()) if (key === f.name || key.startsWith(f.name + '/')) return f;
  }

  rootOf(f: Folder) {
    return join(this.o.home, f.rel);
  }

  // Absolute path for a key on this machine, or undefined when it can't sync here.
  pathOf(key: string): string | undefined {
    if (key.split('/').some((p) => !p || p === '.' || p === '..' || p.includes('\0'))) return;
    const f = this.folderOf(key);
    if (!f || this.o.ignored(key, false)) return;
    const rel = f.rel + key.slice(f.name.length);
    if (throughLink(this.o.home, rel)) return;
    return join(this.o.home, rel);
  }

  private rec(key: string): Rec | undefined {
    return (this.db.query('SELECT value, seq FROM rec WHERE key = ?').get(key) as Rec | null) ?? undefined;
  }

  hasRecords(name: string) {
    return !!this.db.query("SELECT 1 FROM rec WHERE (key = ? OR key LIKE ? ESCAPE '\\') AND value != 'D' LIMIT 1").get(name, like(name));
  }

  // Current value on disk, hashing only when the stat changed.
  async disk(key: string, path = this.pathOf(key)): Promise<Value> {
    const st = path ? lstat(path) : undefined;
    if (!path || !st || !(st.isFile() || st.isSymbolicLink())) {
      this.db.run('DELETE FROM stat WHERE key = ?', [key]);
      return ABSENT;
    }
    if (st.isSymbolicLink()) return linkValue(path);
    const sk = statKey(st);
    const hit = this.db.query('SELECT sk, value FROM stat WHERE key = ?').get(key) as { sk: string; value: string } | null;
    if (hit?.sk === sk) return hit.value;
    const value = contentValue(await hashFile(path, st.size), (st.mode & 0o100) !== 0);
    this.db.run('INSERT OR REPLACE INTO stat (key, sk, value) VALUES (?, ?, ?)', [key, sk, value]);
    return value;
  }

  private setRec(key: string, value: Value, seq: number, text?: Uint8Array) {
    this.db.run('INSERT OR REPLACE INTO rec (key, value, seq) VALUES (?, ?, ?)', [key, value, seq]);
    if (text && isContent(value) && isText(text) && hashBytes(text) === hashOf(value)) {
      this.db.run('INSERT OR REPLACE INTO base (key, value, data) VALUES (?, ?, ?)', [key, value, text]);
    } else this.db.run('DELETE FROM base WHERE key = ?', [key]);
  }

  private async smallBytes(path: string) {
    const st = lstat(path);
    if (st?.isFile() && st.size <= TEXT_MAX) return new Uint8Array(await fs.readFile(path));
  }

  // Every syncable key under a path, plus every key we hold a record for there.
  keysUnder(prefix: string): Set<string> {
    const out = new Set<string>();
    const f = this.folderOf(prefix);
    if (f) {
      const rel = f.rel + prefix.slice(f.name.length);
      const walk = (abs: string, key: string) => {
        const st = lstat(abs);
        if (!st) return;
        if (st.isDirectory()) {
          if (key !== f.name && this.o.ignored(key, true)) return;
          let names: string[] = [];
          try { names = readdirSync(abs); } catch { return; }
          for (const n of names) walk(join(abs, n), `${key}/${n}`);
        } else if ((st.isFile() || st.isSymbolicLink()) && !this.o.ignored(key, false)) out.add(key);
      };
      if (!throughLink(this.o.home, rel)) walk(join(this.o.home, rel), prefix);
    }
    for (const r of this.db.query("SELECT key FROM rec WHERE (key = ? OR key LIKE ? ESCAPE '\\') AND value != 'D'").all(prefix, like(prefix)) as { key: string }[]) out.add(r.key);
    return out;
  }

  allKeys(): Set<string> {
    const out = new Set<string>();
    for (const f of this.o.folders()) for (const k of this.keysUnder(f.name)) out.add(k);
    return out;
  }

  // A folder whose local path changed starts over as fresh. Call inside run().
  forget(name: string) {
    for (const t of ['rec', 'stat', 'base']) this.db.run(`DELETE FROM ${t} WHERE key = ? OR key LIKE ? ESCAPE '\\'`, [name, like(name)]);
  }

  // A folder whose root vanished or emptied while we hold records for it was
  // most likely moved or unmounted, not deliberately emptied: don't spread that.
  private deletionsBlocked(f: Folder) {
    const root = this.rootOf(f);
    if (!this.hasRecords(f.name)) return false;
    const st = lstat(root);
    let empty = !st;
    if (st?.isDirectory()) {
      try { empty = readdirSync(root).length === 0; } catch { empty = true; }
    }
    if (empty) this.warn(`~/${f.rel} is missing or empty but had synced files; not deleting them elsewhere. Restore it, or \`localsync rm ${f.name}\`.`);
    return empty;
  }

  // ---------- local -> hub ----------

  async pushKeys(keys: Iterable<string>) {
    const link = this.link;
    if (!link) return;
    const blocked = new Map<string, boolean>();
    for (const key of keys) {
      try {
        await this.pushOne(key, link, blocked);
      } catch (err) {
        if (/not connected|disconnected|timed out/.test((err as Error).message)) throw err; // retried on reconnect
        this.warn(`cannot sync ${key}: ${(err as Error).message}`);
      }
    }
  }

  private async pushOne(key: string, link: Link, blocked: Map<string, boolean>) {
    {
      for (let attempt = 0; attempt < 3; attempt++) {
        const path = this.pathOf(key);
        if (!path) break;
        const d = await this.disk(key, path);
        const r = this.rec(key);
        const base = r?.value ?? ABSENT;
        if (d === base) break;
        if (d === ABSENT) {
          const f = this.folderOf(key)!;
          if (!blocked.has(f.name)) blocked.set(f.name, this.deletionsBlocked(f));
          if (blocked.get(f.name)) break;
        }
        let v = await link.propose({ key, base, value: d });
        if (!v.ok && 'need' in v) {
          if (!(await link.upload(hashOf(d), path))) break; // changed mid-upload; the watcher will bring it back
          v = await link.propose({ key, base, value: d });
        }
        if (v.ok) {
          this.setRec(key, d, v.seq, isContent(d) ? await this.smallBytes(path) : undefined);
          this.note('push', d === ABSENT ? '-' + key : key);
          break;
        }
        if ('current' in v) await this.applyOne(v.current); // someone else got there first: reconcile, then retry
        else break;
      }
    }
  }

  // The hub couldn't serve these bytes: send them if this machine has them.
  async offer(hash: string, key: string) {
    const path = this.pathOf(key);
    if (!path || !this.link) return;
    const d = await this.disk(key, path);
    if (isContent(d) && hashOf(d) === hash) await this.link.upload(hash, path);
  }

  // ---------- hub -> local ----------

  async receive(c: Changes) {
    const keys: string[] = [];
    for (const e of c.entries) {
      let ok = false;
      try {
        ok = await this.applyOne(e);
      } catch (err) {
        this.warn(`cannot apply ${e.key}: ${(err as Error).message}`);
      }
      if (ok) this.pending.delete(e.key);
      else this.pending.set(e.key, e);
      keys.push(e.key);
    }
    // Never checkpoint past something still pending, from this batch or an earlier one.
    let seq = c.seq;
    for (const e of this.pending.values()) seq = Math.min(seq, e.seq - 1);
    if (c.full && !this.pending.size) this.needFull = false;
    if (seq > Number(this.meta('seq') ?? 0) || c.full) this.setMeta('seq', String(seq));
    if (this.pending.size) this.scheduleRetry();
    else this.retryMs = RETRY_MS;
    await this.pushKeys(keys); // merged results, or local edits that survived a remote delete
  }

  private scheduleRetry() {
    clearTimeout(this.retry);
    this.retry = setTimeout(() => {
      void this.run(async () => {
        const entries = [...this.pending.values()]; // snapshot now, after anything queued before us
        if (entries.length) await this.receive({ seq: Number(this.meta('seq') ?? 0), entries });
      }).catch((e) => this.o.log('retry failed:', (e as Error).message));
    }, this.retryMs);
    this.retryMs = Math.min(this.retryMs * 2, 120_000); // something stuck shouldn't spin
  }

  // Returns false when the change couldn't be applied yet (retried later).
  async applyOne(e: Entry): Promise<boolean> {
    const path = this.pathOf(e.key);
    if (!path) return true; // not synced here
    const row = this.rec(e.key);
    if (row && e.seq <= row.seq) return true; // older than what we already have
    const r = row?.value;
    const d = await this.disk(e.key, path);
    if (d === e.value) {
      this.setRec(e.key, e.value, e.seq, isContent(d) ? await this.smallBytes(path) : undefined);
      return true;
    }
    if (row && e.value === r) {
      // Nothing new (e.g. our own change coming back); a local edit since then gets proposed.
      this.db.run('UPDATE rec SET seq = ? WHERE key = ?', [e.seq, e.key]);
      return true;
    }
    if (e.value === ABSENT) {
      if (row && d === r) {
        await this.trash(e.key, path);
        this.note('pull', '-' + e.key);
      }
      this.setRec(e.key, ABSENT, e.seq); // a fresh or locally edited file stays and is proposed as new
      return true;
    }
    if (lstat(path)?.isDirectory()) {
      this.warn(`cannot write ${tilde(path)}: a local directory is in the way; leaving it alone`);
      return true;
    }
    if (row && d !== r && d !== ABSENT) {
      if (await this.merge(e, path, d, row)) return true;
      this.backup(e.key, path);
    } else if (!row && d !== ABSENT) this.backup(e.key, path);
    const ok = await this.write(e, path, d);
    if (ok) this.note('pull', e.key);
    return ok;
  }

  // A remote delete: move the file to the backup folder, then tidy empty directories.
  private async trash(key: string, path: string) {
    this.backup(key, path, true);
    this.db.run('DELETE FROM stat WHERE key = ?', [key]);
    const f = this.folderOf(key);
    if (f) await prune(this.rootOf(f), path);
  }

  // Write the incoming value, unless the local file changed since we looked at it.
  private async write(e: Entry, path: string, expected: Value, bytes?: Uint8Array): Promise<boolean> {
    const link = this.link;
    if (!link) return false;
    await fs.mkdir(dirname(path), { recursive: true });
    if (e.value.startsWith('L:')) {
      if ((await this.disk(e.key, path)) !== expected) return false;
      await fs.rm(path, { force: true });
      await fs.symlink(untilde(e.value.slice(2)), path);
      this.setRec(e.key, e.value, e.seq);
      return true;
    }
    const tmp = tempPath(path);
    try {
      if (bytes) await fs.writeFile(tmp, bytes);
      else if (!(await link.download(hashOf(e.value), e.key, tmp))) return false;
      await fs.chmod(tmp, modeFor(path, e.value[0] === 'X'));
      const small = bytes ?? (await this.smallBytes(tmp));
      if ((await this.disk(e.key, path)) !== expected) return false; // edited while downloading
      if (lstat(path)?.isSymbolicLink()) await fs.rm(path, { force: true });
      await fs.rename(tmp, path);
      const st = lstat(path)!;
      const value = bytes ? contentValue(hashBytes(bytes), e.value[0] === 'X') : e.value;
      this.db.run('INSERT OR REPLACE INTO stat (key, sk, value) VALUES (?, ?, ?)', [e.key, statKey(st), value]);
      if (!bytes) this.setRec(e.key, e.value, e.seq, small);
      return true;
    } finally {
      await fs.rm(tmp, { force: true });
    }
  }

  // Both sides changed a text file since the base: merge line by line.
  private async merge(e: Entry, path: string, d: Value, row: Rec): Promise<boolean> {
    if (!isContent(e.value) || !isContent(d) || !this.link) return false;
    const base = this.db.query('SELECT value, data FROM base WHERE key = ?').get(e.key) as { value: string; data: Uint8Array } | null;
    if (!base || base.value !== row.value) return false;
    const local = await this.smallBytes(path);
    if (!local || !isText(local)) return false;
    const tmp = tempPath(path);
    let remote: Uint8Array | undefined;
    try {
      if (!(await this.link.download(hashOf(e.value), e.key, tmp))) return false;
      remote = await this.smallBytes(tmp);
    } finally {
      await fs.rm(tmp, { force: true });
    }
    if (!remote || !isText(remote)) return false;
    const dec = new TextDecoder();
    const regions = diff3Merge(split(dec.decode(local)), split(dec.decode(base.data)), split(dec.decode(remote)), { excludeFalseConflicts: true });
    if (regions.some((x) => 'conflict' in x && x.conflict)) return false;
    const merged = new TextEncoder().encode(regions.flatMap((x) => ('ok' in x && x.ok ? x.ok : [])).join(''));
    if (!(await this.write(e, path, d, merged))) return false;
    this.setRec(e.key, e.value, e.seq, remote); // the merge result differs from the record, so it gets proposed
    this.note('merge', e.key);
    return true;
  }

  // Copy (or move, for a remote delete) a local file into the backup folder.
  private backup(key: string, path: string, move = false) {
    if (!lstat(path)) return;
    if (!this.stamp) {
      this.stamp = new Date().toISOString().replace(/[:.]/g, '-');
      setTimeout(() => (this.stamp = ''), 60_000);
    }
    const dst = join(this.o.backupDir, this.stamp, path.slice(this.o.home.length + 1));
    mkdirSync(dirname(dst), { recursive: true });
    if (move && !existsSync(dst)) {
      try { return renameSync(path, dst); } catch {} // another volume: fall back to copy + remove
    }
    cpSync(path, dst, { verbatimSymlinks: true, recursive: true });
    if (move) rmSync(path, { force: true });
    else this.note('backup', `${tilde(path)} -> ${tilde(dst)}`);
  }
}
