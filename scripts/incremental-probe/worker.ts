// Isolated proof for existing text files only. The driver never imports this into the installed daemon.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
const state = process.env.LOCALSYNC_DIR!;
const fixture = process.env.LOCALSYNC_PROBE!;
assert(fixture && state.startsWith(fixture + '/') && existsSync(join(fixture, 'fixture-marker')));
const root = join(state, 'store');
const home = process.env.HOME!;
const req = createRequire(join(import.meta.dir, '../../node_modules/pushwork/dist/repo.js'));
const { openRepo, safeShutdown, waitForServerSync } = req('./repo.js');
const { readConfig, storageDir } = req('./config.js');
const A = req('@automerge/automerge');
const cfg = await readConfig(root);
const repo = await openRepo(cfg.backend, storageDir(root), { offline: process.argv[2] === 'seed' });
const checkpoint = join(state, 'probe-checkpoint.json');
const noticeFile = join(fixture, 'notice-url');
type Entry = { url: string; hash: string; heads: string[] };
const hash = (data: string | Uint8Array) => Bun.hash(data).toString(36);
async function settled(h: any) {
  const r = await waitForServerSync(repo, h, cfg.backend, { idleMs: 200, maxMs: 12000 });
  assert(r.synced, 'server did not confirm ' + h.url);
}
try {
  if (process.argv[2] === 'notice') {
    const notice = repo.create({ tips: {} });
    await settled(notice);
    writeFileSync(noticeFile, notice.url);
  } else if (process.argv[2] === 'seed') {
    // Initial enrollment is deliberately full; its cost is not an incremental edit.
    const folder = await repo.find(cfg.rootUrl);
    const entries: Record<string, Entry> = {};
    for (const [key, url] of Object.entries(folder.doc())) {
      if (!key.startsWith('files/notes/')) continue;
      const path = key.slice('files/'.length);
      const h = await repo.find(url);
      const content = h.doc().content;
      assert.equal(readFileSync(join(home, path), 'utf8'), content);
      entries[path] = { url: h.url, hash: hash(content), heads: h.heads() };
    }
    writeFileSync(checkpoint, JSON.stringify(entries));
  } else {
    // One small shared notification doc. Its path -> heads entries are hints, not file contents.
    const entries: Record<string, Entry> = JSON.parse(readFileSync(checkpoint, 'utf8'));
    const notice = await repo.find(readFileSync(noticeFile, 'utf8'));
    await settled(notice);
    const touched: string[] = [];
    for (const [path, base] of Object.entries(entries)) {
      const file = join(home, path);
      const disk = readFileSync(file);
      const dirty = hash(disk) !== base.hash;
      const hint: string | undefined = notice.doc().tips[path];
      if (!dirty && (!hint || hint === JSON.stringify(base.heads))) continue;
      const h = await repo.find(base.url);
      await settled(h);
      if (hint) assert(h.containsHeads(JSON.parse(hint)), 'file is behind change notice');
      const stale = dirty && hash(h.doc().content) !== base.hash;
      if (dirty) {
        assert.equal(hash(h.view(base.heads).doc().content), base.hash, 'wrong materialized base');
        h.changeAt(base.heads, (doc: any) => A.updateText(doc, ['content'], disk.toString('utf8')));
        await settled(h);
        const value = JSON.stringify(h.heads());
        notice.change((doc: any) => { doc.tips[path] = value; });
        await settled(notice);
      }
      const content = h.doc().content;
      assert(readFileSync(file).equals(disk), 'unexpected edit during probe');
      if (content !== disk.toString('utf8')) writeFileSync(file, content);
      writeFileSync(join(root, 'files', path), content);
      base.heads = h.heads(); base.hash = hash(content);
      touched.push(path);
      console.log('DOCUMENT', JSON.stringify({ path, dirty, stale, heads: base.heads }));
    }
    const handles = Object.keys(repo.handles);
    assert.deepEqual(new Set(handles), new Set([notice.documentId, ...touched.map(p => entries[p].url.slice('automerge:'.length))]));
    writeFileSync(checkpoint, JSON.stringify(entries));
    console.log('WORK', JSON.stringify({ reason: process.argv[3], files: touched, handles: handles.length }));
  }
} finally { await safeShutdown(repo); }
if (process.argv[2] === '_cycle') {
  const r = spawnSync('python3', [join(import.meta.dir, 'run.py'), 'measure', String(process.pid), String(process.ppid)], { encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  console.log('MEMORY', r.stdout.trim());
}
