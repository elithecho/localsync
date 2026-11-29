// Loaded only by the temporary test checkout; no production failpoints.
import { createRequire } from 'node:module';
import { readFileSync, existsSync, writeFileSync, unlinkSync } from 'node:fs';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
const fixture = process.env.LOCALSYNC_PROBE!;
const state = process.env.LOCALSYNC_DIR!;
if (!fixture || !state.startsWith(fixture + '/') || !existsSync(join(fixture, 'fixture-marker'))) throw Error('not a test worker');
const req = createRequire(join(import.meta.dir, '../../node_modules/pushwork/dist/repo.js'));
const mod = req('./repo.js'), original = mod.waitForServerSync;
mod.waitForServerSync = async (...args: any[]) => {
  const r = await original(...args);
  const marker = join(state, 'interrupt-after-file'), journal = join(state,'store/.pushwork/localsync-pending.json');
  if (r.synced && existsSync(marker) && existsSync(journal)) {
    const job = JSON.parse(readFileSync(journal, 'utf8'));
    const file = args[1];
    if (job.delta && job.url === file.url && !job.result) {
      const {hash} = req('@automerge/automerge').decodeChange(Buffer.from(job.delta,'base64'));
      if (file.containsHeads(req('@automerge/automerge-repo').encodeHeads([hash]))) {
        writeFileSync(join(state, 'interrupted'), JSON.stringify({hash, content:file.doc().content}));
        unlinkSync(marker);
        process.kill(process.pid, 'SIGKILL'); // acknowledged file, before root change
      }
    }
  }
  return r;
};
if (process.platform === 'darwin') process.on('exit', () => {
  const r = spawnSync('python3', [join(import.meta.dir,'run.py'), 'measure', String(process.pid), String(process.ppid)], {encoding:'utf8'});
  if (!r.status) writeFileSync(1, 'MEMORY '+r.stdout.trim()+'\n');
});
