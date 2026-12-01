// The hub runs on the host. It holds the canonical index (key -> value, plus
// a sequence number per change) and the registry, accepts proposals from
// machines, and pushes every accepted change to every connected machine.
//
// A proposal says "key goes from <base> to <value>". It is accepted only when
// the canonical value is still <base>, so a machine can never overwrite a
// change it hasn't seen; it gets the current value back and reconciles.
//
// File contents never pass through the index. The hub serves them from the
// host's own copy when it matches, else from a blob a machine uploaded.
import { Database } from 'bun:sqlite';
import { mkdirSync, promises as fs, existsSync } from 'node:fs';
import { join } from 'node:path';
import { ABSENT, hashFile, hashOf, isContent, type Value } from './files.ts';

export type Entry = { key: string; value: Value; seq: number };
export type Changes = { seq: number; entries: Entry[]; full?: boolean };
export type Proposal = { key: string; base: Value; value: Value };
export type Verdict = { ok: true; seq: number } | { ok: false; current: Entry } | { ok: false; need: true };
export type Subscriber = { changes(c: Changes): void; registry(text: string): void; want?(hash: string, key: string): void };

// Where the hub can read a file's bytes on the host itself (the host's own machine).
export type LocalSource = (key: string, hash: string) => Promise<string | undefined>;

export class Hub {
  readonly db: Database;
  readonly epoch: string;
  readonly blobs: string;
  private seq: number;
  private subs = new Set<Subscriber>();
  private batch: Entry[] = [];
  local: LocalSource = async () => undefined;

  constructor(dir: string, initialRegistry?: string) {
    mkdirSync(dir, { recursive: true });
    this.blobs = join(dir, 'blobs');
    mkdirSync(this.blobs, { recursive: true });
    this.db = new Database(join(dir, 'hub.db'), { create: true, strict: true });
    this.db.run('PRAGMA journal_mode = WAL');
    this.db.run('PRAGMA synchronous = NORMAL');
    this.db.run('CREATE TABLE IF NOT EXISTS entries (key TEXT PRIMARY KEY, value TEXT NOT NULL, seq INTEGER NOT NULL)');
    this.db.run('CREATE INDEX IF NOT EXISTS entries_seq ON entries(seq)');
    this.db.run('CREATE INDEX IF NOT EXISTS entries_value ON entries(value)');
    this.db.run('CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)');
    const get = (k: string) => (this.db.query('SELECT v FROM meta WHERE k = ?').get(k) as { v: string } | null)?.v;
    let epoch = get('epoch');
    if (!epoch) {
      epoch = crypto.randomUUID();
      this.db.run('INSERT INTO meta (k, v) VALUES (?, ?)', ['epoch', epoch]);
      this.db.run('INSERT OR REPLACE INTO meta (k, v) VALUES (?, ?)', ['registry', initialRegistry ?? '']);
    }
    this.epoch = epoch;
    this.seq = Number(get('seq') ?? 0);
  }

  get registry(): string {
    return (this.db.query("SELECT v FROM meta WHERE k = 'registry'").get() as { v: string } | null)?.v ?? '';
  }

  // Registry ops from any machine: "+\tname\trel" adds, "-\tname" removes. Local path ops never reach the hub.
  applyRegistryOps(ops: string[]) {
    const reg = new Map<string, string>();
    for (const line of this.registry.split('\n')) {
      const [name, rel] = line.split('\t');
      if (name && rel) reg.set(name, rel);
    }
    for (const line of ops) {
      const [op, name, rel] = line.split('\t');
      if (op === '+' && name && rel) reg.set(name, rel);
      else if (op === '-' && name) reg.delete(name);
    }
    this.setRegistry([...reg].map(([n, r]) => `${n}\t${r}\n`).join(''));
  }

  setRegistry(text: string) {
    if (text === this.registry) return;
    this.db.run("INSERT OR REPLACE INTO meta (k, v) VALUES ('registry', ?)", [text]);
    for (const s of this.subs) s.registry(text);
  }

  subscribe(s: Subscriber) {
    this.subs.add(s);
    return () => this.subs.delete(s);
  }

  current(key: string): Entry {
    const row = this.db.query('SELECT key, value, seq FROM entries WHERE key = ?').get(key) as Entry | null;
    return row ?? { key, value: ABSENT, seq: 0 };
  }

  since(seq: number): Changes {
    const entries = this.db.query('SELECT key, value, seq FROM entries WHERE seq > ? ORDER BY seq').all(seq) as Entry[];
    return { seq: this.seq, entries, full: seq === 0 };
  }

  // Nobody can serve these bytes from the hub: ask the machines (rate-limited per hash).
  private asked = new Map<string, number>();
  want(hash: string, key: string) {
    const now = Date.now();
    if ((this.asked.get(hash) ?? 0) > now - 10_000) return;
    this.asked.set(hash, now);
    for (const s of this.subs) s.want?.(hash, key);
  }

  // Bytes for this hash: a blob, or any host file that currently has it.
  async source(hash: string, key?: string): Promise<string | undefined> {
    const blob = join(this.blobs, hash);
    if (existsSync(blob)) return blob;
    const keys = key ? [key] : [];
    for (const v of ['F:' + hash, 'X:' + hash]) {
      for (const r of this.db.query('SELECT key FROM entries WHERE value = ?').all(v) as { key: string }[]) keys.push(r.key);
    }
    for (const k of new Set(keys)) {
      const path = await this.local(k, hash);
      if (path) return path;
    }
  }

  async propose(p: Proposal): Promise<Verdict> {
    const cur = this.current(p.key);
    if (cur.value === p.value) return { ok: true, seq: cur.seq };
    if (cur.value !== p.base) return { ok: false, current: cur };
    if (isContent(p.value) && !(await this.source(hashOf(p.value), p.key))) return { ok: false, need: true };
    // Re-check: the content lookup awaited, and another proposal may have landed.
    const now = this.current(p.key);
    if (now.value !== p.base) return now.value === p.value ? { ok: true, seq: now.seq } : { ok: false, current: now };
    const seq = ++this.seq;
    this.db.transaction(() => {
      this.db.run('INSERT OR REPLACE INTO entries (key, value, seq) VALUES (?, ?, ?)', [p.key, p.value, seq]);
      this.db.run("INSERT OR REPLACE INTO meta (k, v) VALUES ('seq', ?)", [String(seq)]);
    })();
    this.batch.push({ key: p.key, value: p.value, seq });
    if (this.batch.length === 1) queueMicrotask(() => this.flush());
    return { ok: true, seq };
  }

  private flush() {
    const entries = this.batch;
    this.batch = [];
    if (!entries.length) return;
    const c = { seq: this.seq, entries };
    for (const s of this.subs) s.changes(c);
  }

  // Store an uploaded file if its bytes match the claimed hash.
  async receive(hash: string, body: ReadableStream<Uint8Array> | null): Promise<boolean> {
    if (!/^[a-f0-9]{32}$/.test(hash) || !body) return false;
    const dst = join(this.blobs, hash);
    if (existsSync(dst)) return true;
    const tmp = `${dst}.part-${Math.random().toString(36).slice(2, 8)}`;
    try {
      const size = await Bun.write(tmp, new Response(body));
      if ((await hashFile(tmp, size)) !== hash) return false;
      await fs.rename(tmp, dst);
      return true;
    } finally {
      await fs.rm(tmp, { force: true });
    }
  }

  // Drop blobs nothing needs: unreferenced, or available from the host's own files.
  async gc() {
    for (const name of await fs.readdir(this.blobs)) {
      const path = join(this.blobs, name);
      if (name.includes('.part-')) {
        const st = await fs.stat(path).catch(() => undefined);
        if (st && Date.now() - st.mtimeMs > 3600_000) await fs.rm(path, { force: true });
        continue;
      }
      const keys = (this.db.query('SELECT key FROM entries WHERE value IN (?, ?)').all('F:' + name, 'X:' + name) as { key: string }[]).map((r) => r.key);
      let needed = false;
      for (const k of keys) if (!(await this.local(k, name))) { needed = true; break; }
      if (!needed) await fs.rm(path, { force: true });
    }
  }

  // HTTP + WebSocket front end, bound to the tailnet address only.
  serve(hostname: string, port: number, log: (...a: unknown[]) => void) {
    const hub = this;
    type Ws = { send(s: string): void; data: { unsubscribe?: () => void; name?: string } };
    return Bun.serve<{ unsubscribe?: () => void; name?: string }>({
      hostname,
      port,
      async fetch(req, server) {
        const url = new URL(req.url);
        if (url.pathname === '/sync') {
          return server.upgrade(req, { data: {} }) ? undefined : new Response('upgrade failed', { status: 400 });
        }
        const m = /^\/blob\/([a-f0-9]{32})$/.exec(url.pathname);
        if (m && req.method === 'GET') {
          const key = url.searchParams.get('key') ?? undefined;
          const path = await hub.source(m[1], key);
          if (path) return new Response(Bun.file(path));
          if (key) hub.want(m[1], key);
          return new Response('gone', { status: 404 });
        }
        if (m && req.method === 'PUT') {
          return (await hub.receive(m[1], req.body)) ? new Response('ok') : new Response('hash mismatch', { status: 409 });
        }
        return new Response('localsync hub', { status: url.pathname === '/' ? 200 : 404 });
      },
      websocket: {
        idleTimeout: 120,
        async message(ws: Ws, raw) {
          let msg: any;
          try { msg = JSON.parse(String(raw)); } catch { return; }
          const send = (o: unknown) => ws.send(JSON.stringify(o));
          if (msg.t === 'hello') {
            ws.data.name = String(msg.name ?? 'peer');
            ws.data.unsubscribe?.();
            const since = msg.epoch === hub.epoch ? Number(msg.since) || 0 : 0;
            send({ t: 'welcome', epoch: hub.epoch });
            send({ t: 'registry', text: hub.registry });
            send({ t: 'changes', ...hub.since(since) });
            ws.data.unsubscribe = hub.subscribe({
              changes: (c) => send({ t: 'changes', ...c }),
              registry: (text) => send({ t: 'registry', text }),
              want: (hash, key) => send({ t: 'want', hash, key }),
            });
            log(`peer connected: ${ws.data.name}`);
          } else if (msg.t === 'resync') {
            send({ t: 'changes', ...hub.since(0) });
          } else if (msg.t === 'propose') {
            const verdict = await hub.propose({ key: String(msg.key), base: String(msg.base), value: String(msg.value) });
            send({ t: 'result', id: msg.id, ...verdict });
          } else if (msg.t === 'regops' && Array.isArray(msg.ops)) {
            hub.applyRegistryOps(msg.ops.map(String));
            send({ t: 'result', id: msg.id, ok: true });
          } else if (msg.t === 'ping') send({ t: 'pong' });
        },
        close(ws: Ws) {
          ws.data.unsubscribe?.();
          if (ws.data.name) log(`peer disconnected: ${ws.data.name}`);
        },
      },
    });
  }
}
