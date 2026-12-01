// How a machine talks to the hub: in-process on the host, WebSocket + HTTP elsewhere.
import { promises as fs } from 'node:fs';
import { hashFile } from './files.ts';
import type { Changes, Hub, Proposal, Verdict } from './hub.ts';
import type { Link } from './node.ts';

async function verify(dst: string, hash: string) {
  const st = await fs.stat(dst).catch(() => undefined);
  return !!st && (await hashFile(dst, st.size)) === hash;
}

export class LocalLink implements Link {
  constructor(private hub: Hub) {}
  propose(p: Proposal) {
    return this.hub.propose(p);
  }
  async upload() {
    return true; // the hub reads the host's own files
  }
  async download(hash: string, key: string, dst: string) {
    const src = await this.hub.source(hash, key);
    if (!src) return this.hub.want(hash, key), false; // a peer that has it uploads it
    await fs.copyFile(src, dst);
    return verify(dst, hash);
  }
}

export type RemoteEvents = {
  welcome(epoch: string): void;
  changes(c: Changes): void;
  registry(text: string): void;
  want(hash: string, key: string): void;
  up(): void;
  down(): void;
};

// Reconnects with backoff. Requests made while disconnected fail fast; the
// machine rescans after reconnecting, so nothing is lost.
export class RemoteLink implements Link {
  private ws?: WebSocket;
  private open = false;
  private next = 1;
  private waiting = new Map<number, (v: any) => void>();
  private backoff = 500;
  private ping?: ReturnType<typeof setInterval>;
  private closed = false;
  readonly http: string;

  constructor(private endpoint: string, private hello: () => object, private on: RemoteEvents, private log: (...a: unknown[]) => void) {
    this.http = endpoint.replace(/^ws/, 'http').replace(/\/+$/, '');
    this.connect();
  }

  get connected() {
    return this.open;
  }

  private connect() {
    if (this.closed) return;
    const ws = (this.ws = new WebSocket(this.endpoint.replace(/\/+$/, '') + '/sync'));
    ws.onopen = () => {
      this.open = true;
      this.backoff = 500;
      ws.send(JSON.stringify({ t: 'hello', ...this.hello() }));
      this.ping = setInterval(() => ws.readyState === WebSocket.OPEN && ws.send('{"t":"ping"}'), 30_000);
      this.on.up();
    };
    ws.onmessage = (ev) => {
      let msg: any;
      try { msg = JSON.parse(String(ev.data)); } catch { return; }
      if (msg.t === 'welcome') this.on.welcome(msg.epoch);
      else if (msg.t === 'changes') this.on.changes({ seq: msg.seq, entries: msg.entries, full: !!msg.full });
      else if (msg.t === 'want') this.on.want(String(msg.hash), String(msg.key));
      else if (msg.t === 'registry') this.on.registry(msg.text);
      else if (msg.t === 'result') {
        const done = this.waiting.get(msg.id);
        this.waiting.delete(msg.id);
        const { t: _t, id: _id, ...rest } = msg;
        done?.(rest);
      }
    };
    ws.onclose = () => {
      const was = this.open;
      this.open = false;
      clearInterval(this.ping);
      for (const done of this.waiting.values()) done(undefined);
      this.waiting.clear();
      if (was) this.on.down();
      if (this.closed) return;
      setTimeout(() => this.connect(), this.backoff);
      this.backoff = Math.min(this.backoff * 2, 15_000);
    };
    ws.onerror = () => {}; // onclose follows
  }

  close() {
    this.closed = true;
    this.ws?.close();
  }

  private request(msg: object): Promise<any> {
    if (!this.open || !this.ws) return Promise.reject(new Error('hub not connected'));
    const id = this.next++;
    return new Promise((ok, fail) => {
      const timer = setTimeout(() => (this.waiting.delete(id), fail(new Error('hub timed out'))), 30_000);
      this.waiting.set(id, (v) => (clearTimeout(timer), v ? ok(v) : fail(new Error('hub disconnected'))));
      this.ws!.send(JSON.stringify({ ...msg, id }));
    });
  }

  propose(p: Proposal): Promise<Verdict> {
    return this.request({ t: 'propose', ...p });
  }

  async regops(ops: string[]) {
    await this.request({ t: 'regops', ops });
  }

  resync() {
    if (this.open) this.ws!.send('{"t":"resync"}');
  }

  async upload(hash: string, path: string) {
    const res = await fetch(`${this.http}/blob/${hash}`, { method: 'PUT', body: Bun.file(path) });
    return res.ok;
  }

  async download(hash: string, key: string, dst: string) {
    const res = await fetch(`${this.http}/blob/${hash}?key=${encodeURIComponent(key)}`);
    if (!res.ok || !res.body) return false;
    await Bun.write(dst, res);
    return verify(dst, hash);
  }
}
