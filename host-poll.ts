import { spawnSync } from 'node:child_process';

export type Revisions = { digest: string; trees: Map<string, string[]> };

export function treeDigests(revisions: Revisions) {
  return Object.fromEntries([...revisions.trees].map(([id, heads]) => [id, new Bun.CryptoHasher('sha256').update(heads.join(',')).digest('hex')]));
}

// Pinned Subduction CLI: IDs only, never blobs. Reject truncated, unfamiliar or
// incomplete listings rather than treating missing history as an unchanged tree.
export function inspectRevisions(binary: string, port: number): Revisions | undefined {
  const r = spawnSync(binary, ['inspect', '--admin', `127.0.0.1:${port}`, '--ids'], {
    encoding: 'utf8', timeout: 5000, maxBuffer: 16 * 1024 * 1024,
  });
  if (r.error || r.status !== 0) return;
  const lines = r.stdout.trim().split('\n');
  const trees = new Map<string, string[]>();
  let i = 0;
  while (i < lines.length) {
    const id = /^tree ([a-f0-9]{64}) heads$/.exec(lines[i++])?.[1];
    if (!id || trees.has(id)) return;
    const heads: string[] = [];
    for (const section of ['commits', 'fragments']) {
      const header = /^(commits|fragments) \((\d+)\):$/.exec(lines[i++]);
      if (!header || header[1] !== section) return;
      for (let n = Number(header[2]); n > 0; --n) {
        const head = /^  ([a-f0-9]{64})$/.exec(lines[i++])?.[1];
        if (!head) return;
        heads.push(head);
      }
    }
    trees.set(id, heads);
    while (lines[i] === '') i++;
  }
  return { digest: new Bun.CryptoHasher('sha256').update(r.stdout).digest('hex'), trees };
}
