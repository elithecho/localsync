// Engine-level regression tests: drive Hub and Node directly to force the
// races and failure orders the two-daemon test can't time. bun scripts/test-engine.ts
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Hub, type Changes } from '../engine/hub.ts';
import { LocalLink } from '../engine/link.ts';
import { Node } from '../engine/node.ts';

const root = mkdtempSync(join(tmpdir(), 'ls-engine-'));
let failures = 0;
function check(ok: unknown, what: string) {
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}`);
  if (!ok) failures++;
}
const files = (dir: string): string[] =>
  existsSync(dir) ? readdirSync(dir, { recursive: true, withFileTypes: true }).filter((d) => d.isFile()).map((d) => join(d.parentPath, d.name)) : [];

// A hub plus machines that talk to it in-process; broadcasts are captured, not delivered.
function world(name: string) {
  const dir = join(root, name);
  const hub = new Hub(join(dir, 'hub'));
  const ll = new LocalLink(hub);
  const machine = (m: string) => {
    const home = join(dir, m);
    mkdirSync(join(home, 'f'), { recursive: true });
    const node = new Node({ dir: join(dir, m + '-state'), home, backupDir: join(dir, m + '-backup'), folders: () => [{ name: 'f', rel: 'f' }], ignored: () => false, log: () => {} });
    node.link = { propose: (p) => hub.propose(p), upload: async (h, p) => hub.receive(h, Bun.file(p).stream()), download: (h, k, d) => ll.download(h, k, d) };
    return { node, home, backup: join(dir, m + '-backup'), path: (k: string) => join(home, k) };
  };
  const feed: Changes[] = [];
  hub.subscribe({ changes: (c) => feed.push(c), registry() {} });
  const drain = async (n: Node) => {
    const batch = feed.splice(0);
    for (const c of batch) await n.run(() => n.receive(c));
  };
  return { hub, machine, feed, drain };
}

{ // 1. Our own change echoing back must not revert a newer local edit (binary: no merge possible).
  const w = world('echo');
  const b = w.machine('B');
  writeFileSync(b.path('f/a.bin'), new Uint8Array([0, 1]));
  await b.node.run(() => b.node.pushKeys(['f/a.bin']));
  await Bun.sleep(5);
  writeFileSync(b.path('f/a.bin'), new Uint8Array([0, 2, 2])); // saved before the echo is processed
  await w.drain(b.node);
  check([...readFileSync(b.path('f/a.bin'))].join() === '0,2,2', 'echo keeps the newer local edit');
  check(w.hub.current('f/a.bin').value.endsWith(Bun.CryptoHasher.hash('sha256', new Uint8Array([0, 2, 2]), 'hex').slice(0, 32)), 'newer edit reaches the hub');
  check(files(b.backup).length === 0, 'no spurious backup');
}

{ // 2. An incoming file never deletes a local directory in its place.
  const w = world('dir');
  const a = w.machine('A'), b = w.machine('B');
  writeFileSync(a.path('f/x'), 'file');
  await a.node.run(() => a.node.pushKeys(['f/x']));
  mkdirSync(b.path('f/x/.git'), { recursive: true });
  writeFileSync(b.path('f/x/.git/config'), 'precious');
  await w.drain(b.node);
  check(readFileSync(b.path('f/x/.git/config'), 'utf8') === 'precious', 'directory in the way is left alone');
}

{ // 3 + 4. A failing entry neither aborts its batch nor lets the checkpoint skip it, even across batches.
  const w = world('fail');
  const a = w.machine('A'), b = w.machine('B');
  writeFileSync(a.path('f/bad'), 'x'); writeFileSync(a.path('f/good'), 'y');
  await a.node.run(() => a.node.pushKeys(['f/bad', 'f/good']));
  writeFileSync(b.path('f/blocker'), ''); // makes f/blocker/... impossible (ENOTDIR)
  const seqBefore = Number(b.node.meta('seq') ?? 0);
  const batch = w.feed.splice(0);
  const entries = batch.flatMap((c) => c.entries);
  const bad = { key: 'f/blocker/inner', value: entries[0].value, seq: entries[0].seq };
  await b.node.run(() => b.node.receive({ seq: entries.at(-1)!.seq, entries: [bad, ...entries.slice(1)] }));
  check(readFileSync(b.path('f/good'), 'utf8') === 'y', 'later entries in the batch still apply');
  check(Number(b.node.meta('seq') ?? 0) < bad.seq, 'checkpoint stays below the failed entry');
  writeFileSync(a.path('f/later'), 'z');
  await a.node.run(() => a.node.pushKeys(['f/later']));
  await w.drain(b.node);
  check(Number(b.node.meta('seq') ?? 0) < bad.seq && Number(b.node.meta('seq') ?? 0) >= seqBefore, 'a later batch does not skip the pending entry');
}

{ // 5. A stale retry never overwrites a newer value.
  const w = world('stale');
  const a = w.machine('A'), b = w.machine('B');
  writeFileSync(a.path('f/k'), 'v1');
  await a.node.run(() => a.node.pushKeys(['f/k']));
  const v1 = w.feed.splice(0);
  writeFileSync(a.path('f/k'), 'v2');
  await a.node.run(() => a.node.pushKeys(['f/k']));
  await w.drain(b.node); // v2 first
  for (const c of v1) await b.node.run(() => b.node.receive(c)); // then the old v1 arrives late
  check(readFileSync(b.path('f/k'), 'utf8') === 'v2', 'late older entry ignored');
}

{ // 8. A vanished folder root does not spread as deletions; a remote delete keeps a copy.
  const w = world('root');
  const a = w.machine('A'), b = w.machine('B');
  writeFileSync(a.path('f/one'), '1'); writeFileSync(a.path('f/two'), '2');
  await a.node.run(() => a.node.pushKeys(a.node.allKeys()));
  await w.drain(b.node);
  rmSync(a.path('f'), { recursive: true });
  await a.node.run(() => a.node.pushKeys(a.node.allKeys()));
  check(w.hub.current('f/one').value !== 'D', 'missing root: no deletions proposed');
  mkdirSync(a.path('f'));
  await a.node.run(() => a.node.pushKeys(a.node.allKeys()));
  check(w.hub.current('f/one').value !== 'D', 'emptied root: no deletions proposed');
  writeFileSync(b.path('f/two'), '2'); // B still has both; delete one there
  rmSync(b.path('f/one'));
  await b.node.run(() => b.node.pushKeys(b.node.allKeys()));
  check(w.hub.current('f/one').value === 'D', 'an ordinary delete is proposed');
  // A gets the delete: its copy moves to the backup folder rather than vanishing.
  writeFileSync(a.path('f/one'), '1'); writeFileSync(a.path('f/two'), '2');
  await w.drain(a.node);
  check(!existsSync(a.path('f/one')) && files(a.backup).some((p) => p.endsWith('/f/one')), 'remote delete moves the file to backup');
}

rmSync(root, { recursive: true, force: true });
if (failures) {
  console.log(`${failures} FAILED`);
  process.exit(1);
}
console.log('PASS');
process.exit(0); // retry and backup timers would otherwise keep the process alive
