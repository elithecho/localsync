// One sync worker owns the repo for one cycle, then exits to release document history.
//
// This mirrors pushwork 2.2.3's commitWorkdir() using its internal modules
// (loaded by file path; the package only exports its top-level commands).
// The version is pinned in package.json; re-check this file when bumping it.

import { createRequire } from "node:module";
import { promises as fs } from "node:fs";
import { dirname, join, sep } from "node:path";

import { atomicJSON, hash as hashOf, layout, revisionsName, singleFileEngine, tip, type Row } from './incremental.ts';
import { treeDigests, type Revisions } from './host-poll.ts';

type Bytes = Uint8Array;
type Tree = unknown;
type Handle = {
  url: string;
  doc(): { content: unknown };
  heads(): string[] | undefined;
  containsHeads(heads: string[]): boolean;
  change(fn: (d: Record<string, unknown>) => void): void;
  changeAt(heads: string[], fn: (d: Record<string, unknown>) => void): unknown;
  view(heads: string[]): Handle;
  on(ev: "change", fn: () => void): void;
  off(ev: "change", fn: () => void): void;
};
type Repo = { find(url: string): Promise<Handle>; create(doc: unknown): Handle };

export type ResidentOptions = { root: string; pushworkDir: string };

export async function openResident({ root, pushworkDir }: ResidentOptions) {
  const req = createRequire(join(pushworkDir, "index.js"));
  const config = req("./config.js");
  const repoMod = req("./repo.js");
  const shapes = req("./shapes/index.js");
  const fsTree = req("./fs-tree.js");
  const ignore = req("./ignore.js");
  const attributes = req("./attributes.js");

  const cfg = await config.readConfig(root);
  const repo: Repo = await repoMod.openRepo(cfg.backend, config.storageDir(root), { offline: false });
  const shape = await shapes.resolveShape(cfg.shape);
  const folder: Handle = await repo.find(cfg.rootUrl);

  const attrs = await attributes.readAttributes(root);
  const isArtifact: (p: string) => boolean = attrs?.hasArtifactRules
    ? (p) => attrs.isArtifact(p)
    : (p) => shapes.isInArtifactDir(p, cfg.artifactDirectories ?? []);

  async function docBytes(url: string): Promise<Bytes> {
    return shapes.contentToBytes((await repo.find(url)).doc().content);
  }
  type Snapshot = Map<string, string>; // path -> content hash, as last written to disk
  const indexPath = join(root, '.pushwork', revisionsName);

  // Local changes are disk vs. what we last wrote to disk (`last`), applied
  // on top of the doc's *current* state. Comparing disk with the current doc
  // instead (what the pushwork CLI does) is only safe while nothing else can
  // change the doc: with the repo kept open, a peer's new file reaches the doc
  // before our disk and would read as a local deletion.
  async function applyLocal(disk: Map<string, Bytes>, last: Snapshot | undefined, current: Map<string, string>) {
    const leaves = new Map(current);
    let rows: Record<string, Row> | undefined;
    try {
      const saved = JSON.parse(await fs.readFile(indexPath, 'utf8'));
      if (saved.root === cfg.rootUrl) rows = saved.files;
    } catch {} // first enrollment
    for (const [p, bytes] of disk) {
      if (last?.get(p) === hashOf(bytes)) continue; // untouched locally
      const cur = current.get(p);
      if (cur && fsTree.byteEq(await docBytes(cur), bytes)) continue; // already in the doc
      const fresh = shapes.makeFileEntry(p, bytes, isArtifact(p));
      if (cur) {
        const h = await repo.find(shapes.stripHeads(cur));
        const row = p.startsWith('files/') ? rows?.[p.slice(6)] : undefined;
        if (row?.url === cur && row.hash === last?.get(p) && typeof fresh.content === 'string' &&
            h.containsHeads(row.heads) && hashOf(shapes.contentToBytes(h.view(row.heads).doc().content)) === row.hash) {
          // Even on a multi-file/structural fallback, a local edit was based on disk, not the latest peer text.
          h.changeAt(row.heads, d => req('@automerge/automerge').updateText(d, ['content'], fresh.content));
        } else shapes.applyFileEntry(h, fresh); // edit in place: URL stays stable
        leaves.set(p, shapes.stripHeads(cur));
      } else leaves.set(p, repo.create(fresh).url);
    }
    // Without a snapshot (first run) we can't tell "deleted here" from "not
    // written here yet", so no deletions are committed.
    for (const [p, was] of last ?? []) {
      if (disk.has(p)) continue;
      const cur = current.get(p);
      // Deleted locally. If a peer changed it meanwhile, their edit wins.
      if (cur && hashOf(await docBytes(cur)) === was) leaves.delete(p);
    }
    const tree = shapes.newDir();
    for (const [p, url] of leaves) {
      const finalUrl = isArtifact(p) ? shapes.pinUrl(await repo.find(shapes.stripHeads(url))) : url;
      shapes.setFileAt(tree, p.split("/").filter(Boolean), finalUrl);
    }
    return tree;
  }

  function sameTree(a: Tree, b: Tree) {
    const av = shapes.flattenLeaves(a) as Map<string, string>;
    const bv = shapes.flattenLeaves(b) as Map<string, string>;
    if (av.size !== bv.size) return false;
    for (const [k, v] of av) if (bv.get(k) !== v) return false;
    return true;
  }

  async function pruneEmptyDirs(rel: string) {
    for (let d = rel; d && d !== "." && d !== sep; d = dirname(d)) {
      try {
        if ((await fs.readdir(join(root, d))).length) return;
        await fs.rmdir(join(root, d));
      } catch {
        return;
      }
    }
  }

  // Write the folder doc's state to disk. Refuses a partial fetch, because
  // anything on disk that isn't in the tree gets deleted.
  async function materialize(tree: Tree, confirm: (h: Handle) => void) {
    const leaves = shapes.flattenLeaves(tree) as Map<string, string>;
    const desired = new Map<string, Bytes>();
    const files: Record<string, Row> = Object.create(null);
    const meta = (folder.doc() as any)['@patchwork'];
    for (const [p, url] of leaves) {
      const h = await repo.find(url);
      confirm(h); // check exactly the revision whose bytes we are about to write
      const content = h.doc().content;
      const bytes = shapes.contentToBytes(content);
      desired.set(p, bytes);
      if (cfg.shape === 'vfs' && p.startsWith('files/') && typeof content === 'string' && !isArtifact(p) && shapes.stripHeads(url) === url) {
        const heads = h.heads();
        let seen = tip(meta, url);
        try { if (seen && !h.containsHeads(JSON.parse(seen))) seen = ''; } catch { seen = ''; }
        if (heads?.length) files[p.slice(6)] = { url, heads, hash: hashOf(bytes), tip: seen };
      }
    }
    if (desired.size !== leaves.size) throw new Error(`fetched ${desired.size} of ${leaves.size} documents; refusing a partial tree`);
    const present: Map<string, Bytes> = await fsTree.walkDir(root, await ignore.loadIgnore(root));
    const changed: string[] = [];
    const snapshot: Snapshot = new Map();
    for (const [p, bytes] of desired) {
      snapshot.set(p, hashOf(bytes));
      if (fsTree.byteEq(present.get(p), bytes)) continue;
      await fsTree.writeFileAtomic(join(root, ...p.split("/")), bytes);
      changed.push(p);
    }
    for (const p of present.keys()) {
      if (desired.has(p)) continue;
      await fs.unlink(join(root, ...p.split("/"))).catch(() => {});
      await pruneEmptyDirs(dirname(p.split("/").join(sep)));
      changed.push("-" + p);
    }
    return { changed, snapshot, files };
  }

  // What the disk held after our last write, kept across restarts. Taking it
  // from the doc at open would race with changes arriving from the network.
  const snapshotFile = join(config.pushworkDir(root), "localsync-disk.json");
  let last: Snapshot | undefined;
  try {
    last = new Map(Object.entries(JSON.parse(await fs.readFile(snapshotFile, "utf8"))));
  } catch {}

  return {
    single: singleFileEngine(root, pushworkDir, repo, folder, cfg),
    // Same contract as `pushwork sync`: commit the store folder, exchange with
    // the server, then make the folder match the merged state.
    async sync(inspect?: () => Revisions | undefined) {
      const idleMs = 300, maxMs = 30000;
      const previousTree = await shape.decode({ repo, root: folder });
      const current: Map<string, string> = shapes.flattenLeaves(previousTree);
      // Open live file handles before waiting for the server: edits in place don't change the folder URL.
      for (const url of current.values()) await repo.find(shapes.stripHeads(url));
      const fsFiles: Map<string, Bytes> = await fsTree.walkDir(root, await ignore.loadIgnore(root));
      const tree = await applyLocal(fsFiles, last, current);
      const committed = !sameTree(previousTree, tree);
      if (committed) await shape.encode({ repo, tree, previousRoot: folder, isArtifactDir: isArtifact });
      // pushwork stamps every sync; doing that on every cycle here would make
      // each sync a change and keep peers busy, so stamp only real commits.
      if (committed || (!last && !(folder.doc() as any).lastSyncAt)) folder.change((d) => void (d.lastSyncAt = Date.now()));
      const server = await repoMod.waitForServerSync(repo, folder, cfg.backend, { idleMs, maxMs });
      // vfs stores all leaf URLs directly in the root. Confirm both directions
      // for that root and every leaf: folder confirmation alone misses in-place edits.
      const revisions = server?.synced && cfg.backend === 'subduction' && cfg.shape === 'vfs' ? inspect?.() : undefined;
      let verified = revisions?.digest;
      const confirm = (h: Handle) => {
        if (!verified || !revisions) return;
        try {
          const { parseAutomergeUrl, encodeHeads } = req('@automerge/automerge-repo');
          const id = Buffer.from(parseAutomergeUrl(h.url).binaryDocumentId).toString('hex').padEnd(64, '0');
          const hex = revisions.trees.get(id);
          const remote: string[] = hex ? encodeHeads(hex) : [];
          const local = h.heads();
          if (!remote.length || !local?.length || !local.every(x => remote.includes(x)) || !h.containsHeads(remote)) verified = undefined;
        } catch { verified = undefined; }
      };
      confirm(folder);
      const finalTree = await shape.decode({ repo, root: folder });
      const { changed: written, snapshot, files } = await materialize(finalTree, confirm);
      last = snapshot; // hash the bytes actually materialized, not a later peer edit
      atomicJSON(snapshotFile, Object.fromEntries(last));
      atomicJSON(indexPath, { root: cfg.rootUrl, layout: layout(shapes.flattenLeaves(finalTree)), files, host: verified && revisions ? treeDigests(revisions) : undefined });
      return { committed, written, synced: Boolean(server?.synced), verified };
    },
    async close() {
      await repoMod.safeShutdown(repo);
    },
  };
}
