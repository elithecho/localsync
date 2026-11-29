// Existing regular VFS text files only. Names/links/binary files still use full reconciliation.
import { createRequire } from 'node:module';
import { existsSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { treeDigests, type Revisions } from './host-poll.ts';

export const revisionsName = 'localsync-revisions.json';
export const pendingName = 'localsync-pending.json';
export const hash = (bytes: Uint8Array | string) => Bun.hash(bytes).toString(36);
export function atomicJSON(path: string, value: unknown) {
  const tmp = path + '.tmp';
  writeFileSync(tmp, JSON.stringify(value), { mode: 0o600 });
  renameSync(tmp, path);
}
export type Row = { url: string; hash: string; heads: string[]; tip: string };
type Index = { root: string; layout: string; files: Record<string, Row>; host?: Record<string, string> };
export function layout(leaves: Map<string, string>) {
  return new Bun.CryptoHasher('sha256').update(JSON.stringify([...leaves].sort(([a],[b]) => a < b ? -1 : a > b ? 1 : 0))).digest('hex');
}
// @patchwork is reserved VFS directory metadata, not another synced filename.
const tipKey = (url: string) => 'localsync:' + url;
export function tip(meta: Record<string, unknown>, url: string): string {
  const value = meta?.[tipKey(url)];
  return typeof value === 'string' ? value : '';
}
export type LocalFile = { input: Uint8Array; base: string; store: string };
export type SingleIO = {
  read(key: string): LocalFile | undefined;
  install(key: string, expected: string, result: Uint8Array): void;
};
type Intent = { root: string; key: string; url: string; input: string; delta?: string; result?: { heads: string[]; hash: string; tip: string } };

export function singleFileEngine(root: string, pushworkDir: string, repo: any, folder: any, cfg: any) {
  const req = createRequire(join(pushworkDir, 'repo.js'));
  const state = join(root, '.pushwork');
  const indexPath = join(state, revisionsName), pending = join(state, pendingName);
  const snapshot = join(state, 'localsync-disk.json');
  async function settle(handle: any) {
    const r = await req('./repo.js').waitForServerSync(repo, handle, cfg.backend, { idleMs: 300, maxMs: 30000 });
    if (!r.synced) throw Error(`single-file ${handle === folder ? 'directory' : 'document'} not confirmed (connected=${r.connected}, pending=${r.pending}, local heads=${r.localHeads.length}, server heads=${r.serverHeads.length}); will retry`);
  }
  return async function single(localKey: string | undefined, io: SingleIO, inspect?: () => Revisions | undefined) {
    const recovering = existsSync(pending);
    if (!recovering && (!existsSync(indexPath) || cfg.shape !== 'vfs' || cfg.backend !== 'subduction')) return;
    let index: Index;
    try { index = JSON.parse(readFileSync(indexPath, 'utf8')); }
    catch (e) { if (recovering) throw e; return; }
    const intent: Intent | undefined = recovering ? JSON.parse(readFileSync(pending, 'utf8')) : undefined;
    if (intent && (intent.root !== cfg.rootUrl || index.root !== cfg.rootUrl)) throw Error('pending edit belongs to another repo');
    if (index.root !== cfg.rootUrl || !index.files) return;
    if (!intent && localKey && !Object.hasOwn(index.files, localKey)) return;
    try { await settle(folder); } catch (error) { if (intent) throw error; return; }
    const directory = folder.doc();
    const meta = directory['@patchwork'];
    const shapes = req('./shapes/index.js');
    if (!intent) {
      const tree = await shapes.vfsShape.decode({ root: folder });
      if (layout(shapes.flattenLeaves(tree)) !== index.layout) return;
    }
    let key = intent?.key ?? localKey;
    if (!key) {
      // No notice (including old clients), or multiple notices: use the authoritative poll.
      for (const [p, r] of Object.entries(index.files)) {
        if (tip(meta, r.url) === r.tip) continue;
        if (key) return;
        key = p;
      }
    }
    if (!key || !Object.hasOwn(index.files, key)) return;
    const row = index.files[key];
    const url = intent?.url ?? row.url;
    if (!intent && directory['files/' + key] !== url) return;
    const local = io.read(key);
    if (!intent && (!local || local.base !== row.hash || (local.store !== local.base && local.store !== hash(local.input)))) return;
    const h = await repo.find(url);
    await settle(h);
    const A = req('@automerge/automerge');
    let job = intent;
    if (!job) {
      const bytes = local!.input, input = hash(bytes), content = shapes.bytesToContent(bytes, false);
      if (typeof content !== 'string' || typeof h.doc().content !== 'string' || !h.containsHeads(row.heads)) return;
      const original = h.view(row.heads).doc();
      if (hash(shapes.contentToBytes(original.content)) !== row.hash) return;
      const advertised = tip(meta, url);
      if (advertised) {
        try { if (!h.containsHeads(JSON.parse(advertised))) return; } catch { return; }
      }
      job = { root: cfg.rootUrl, key, url, input };
      if (input !== row.hash) {
        // Build the change from the actual on-disk base, never from newer peer text.
        const edited = A.change(A.clone(original), (d: any) => A.updateText(d, ['content'], content));
        job.delta = Buffer.from(A.getLastLocalChange(edited)).toString('base64');
      }
      atomicJSON(pending, job); // BEFORE sending anything: replay these exact CRDT bytes, not another edit
    }
    if (!job.result) {
      if (job.delta) {
        const delta = Buffer.from(job.delta, 'base64');
        h.update((d: any) => A.applyChanges(d, [delta])[0]); // idempotent by change hash
        await repo.flush([h.documentId]);
        repo.resyncSubduction(h.documentId);
        await settle(h);
        if (folder.doc()['files/' + key] === url) {
          const receipt = JSON.stringify(h.heads());
          if (tip(folder.doc()['@patchwork'], url) !== receipt) {
            folder.change((d: any) => { d['@patchwork'][tipKey(url)] = receipt; });
          }
          await repo.flush([folder.documentId]);
          repo.resyncSubduction(folder.documentId);
          await settle(folder);
        }
      }
      // Never resurrect a removed/replaced path. Reconcile membership on the normal path.
      if (folder.doc()['files/' + key] !== url || !io.read(key)) {
        rmSync(pending); return;
      }
      const heads = h.heads(), bytes = shapes.contentToBytes(h.doc().content);
      let seen = tip(folder.doc()['@patchwork'], url);
      try { if (seen && !h.containsHeads(JSON.parse(seen))) seen = ''; } catch { seen = ''; }
      job.result = { heads, hash: hash(bytes), tip: seen };
      await repo.flush([h.documentId]);
      atomicJSON(pending, job); // disk installs also replay the exact same revision
    }
    if (folder.doc()['files/' + key] !== url || !io.read(key)) { rmSync(pending); return; }
    const result = job.result;
    const bytes = shapes.contentToBytes(h.view(result.heads).doc().content);
    if (hash(bytes) !== result.hash) throw Error('cannot recover confirmed file revision');
    io.install(key, job.input, bytes);
    const disk = JSON.parse(readFileSync(snapshot, 'utf8'));
    disk['files/' + key] = result.hash;
    atomicJSON(snapshot, disk);
    index.files[key] = { url, ...result };
    // Carry the host's confirmed checkpoint across this edit without loading siblings.
    // Only the directory and this file may have advanced; compare all other IDs.
    let verified: string | undefined;
    const previous = index.host;
    delete index.host;
    const rev = previous && inspect?.();
    if (rev && previous && index.layout === layout(shapes.flattenLeaves(await shapes.vfsShape.decode({ root: folder })))) {
      const { parseAutomergeUrl, encodeHeads } = req('@automerge/automerge-repo');
      const digests = treeDigests(rev);
      const covered = new Set<string>();
      for (const doc of [folder, h.view(result.heads)]) {
        const id = Buffer.from(parseAutomergeUrl(doc.url).binaryDocumentId).toString('hex').padEnd(64, '0');
        const remote = encodeHeads(rev.trees.get(id) ?? []);
        if (remote.length && doc.heads().every((x: string) => remote.includes(x)) && doc.containsHeads(remote)) covered.add(id);
      }
      if (covered.size === 2 && Object.keys(previous).length === Object.keys(digests).length &&
          Object.keys(digests).every(id => covered.has(id) || previous[id] === digests[id])) {
        verified = rev.digest;
        index.host = digests;
      }
    }
    atomicJSON(indexPath, index);
    rmSync(pending);
    return { key, recovering, verified, handles: Object.keys(repo.handles).length };
  };
}
