// macOS: bun scripts/sample-memory.ts [seconds]. Include children so sync peaks are visible.
import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
const dir = process.env.LOCALSYNC_DIR ?? join(homedir(), '.localsync');
function sample() {
  const pid = readFileSync(join(dir, 'localsync.pid'), 'utf8').trim();
  const children = spawnSync('pgrep', ['-P', pid], { encoding: 'utf8' }).stdout.trim().split(/\s+/).filter(Boolean);
  for (const p of [pid, ...children]) {
    const cmd = spawnSync('ps', ['-o', 'comm=', '-p', p], { encoding: 'utf8' }).stdout.trim();
    const r = spawnSync('vmmap', ['-summary', p], { encoding: 'utf8' });
    if (r.status === 0) console.log(new Date().toISOString(), p, cmd, r.stdout.match(/^Physical footprint.*$/gm)?.join('; '));
    else if (p === pid) throw Error(`Cannot sample daemon ${pid}: ${r.stderr}`);
  }
}
const seconds = Number(process.argv[2] ?? 240);
if (!Number.isFinite(seconds) || seconds < 0) throw Error('Expected a nonnegative sample duration in seconds');
sample();
if (seconds > 0) {
  const timer = setInterval(sample, 15000);
  setTimeout(() => { clearInterval(timer); sample(); }, seconds * 1000);
}
