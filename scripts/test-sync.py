"""Two temporary homes (host A, peer B) on loopback; no launchd, no live state."""
import json, os, shutil, socket, subprocess, tempfile, time
from pathlib import Path

root = Path(__file__).resolve().parents[1]
bun = shutil.which('bun')
assert bun, 'requires bun'
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
endpoint = f'ws://127.0.0.1:{port}'

with tempfile.TemporaryDirectory() as tmp:
    procs = {}
    def setup(name, role):
        home = Path(tmp) / name
        state = home / '.localsync'
        state.mkdir(parents=True); (home / 'notes').mkdir()
        env = dict(os.environ, HOME=str(home), LOCALSYNC_DIR=str(state), LOCALSYNC_PORT=str(port), LOCALSYNC_DEBOUNCE_MS='100')
        cfg = dict(role=role, endpoint=endpoint, **({'ip': '127.0.0.1', 'dns': '127.0.0.1'} if role == 'host' else {}))
        (state / 'config.json').write_text(json.dumps(cfg))
        return home, env
    def cli(env, *args):
        return subprocess.run([bun, root / 'localsync.ts', *args], env=env, check=True, capture_output=True, text=True, timeout=30).stdout
    def start(name, env):
        log = (Path(tmp) / f'{name}.log').open('a')
        procs[name] = subprocess.Popen([bun, root / 'localsync.ts', 'run'], env=env, stdout=log, stderr=log)
        pid = Path(env['LOCALSYNC_DIR']) / 'localsync.pid'
        expect(lambda: pid.exists() and pid.read_text().strip() == str(procs[name].pid), f'{name} started')
    def stop(name):
        procs[name].terminate(); procs[name].wait(timeout=10); del procs[name]
    def logs(name):
        f = Path(tmp) / f'{name}.log'
        return f.read_text() if f.exists() else ''
    def expect(check, what, timeout=20):
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            for n, p in procs.items():
                assert p.poll() is None, f'{n} exited:\n' + logs(n)[-3000:]
            if check(): return time.monotonic() - t0
            time.sleep(.02)
        raise AssertionError(f'timed out: {what}\n--- A\n{logs("A")[-3000:]}\n--- B\n{logs("B")[-3000:]}\n--- C\n{logs("C")[-2000:]}')
    def text(p): return p.read_text() if p.exists() else None
    def rss(name): return int(subprocess.run(['ps', '-o', 'rss=', '-p', str(procs[name].pid)], capture_output=True, text=True).stdout) // 1024

    a, ea = setup('A', 'host'); b, eb = setup('B', 'peer')
    (a / '.localsync/registry').write_text('notes\tnotes\n')
    try:
        (a/'notes/example').write_text('first\n')
        (a/'notes/run.sh').write_text('#!/bin/sh\necho hi\n'); (a/'notes/run.sh').chmod(0o755)
        (a/'notes/.venv/lib').mkdir(parents=True); (a/'notes/.venv/lib/x.py').write_text('ignored')
        os.symlink('example', a/'notes/link')
        (b/'notes/example').write_text('stale local copy\n')  # fresh folder: shared copy wins, local is backed up
        (b/'notes/b-only').write_text('from B before joining\n')
        start('A', ea); start('B', eb)
        expect(lambda: text(b/'notes/example') == 'first\n', 'initial pull')
        expect(lambda: text(a/'notes/b-only') == 'from B before joining\n', 'fresh local-only file goes up')
        assert any(p.name == 'example' for p in (b/'.localsync/backup').rglob('*')), 'differing fresh file not backed up'
        assert os.access(b/'notes/run.sh', os.X_OK), 'exec bit lost'
        assert os.readlink(b/'notes/link') == 'example', 'symlink not synced'
        assert not (b/'notes/.venv').exists(), '.venv synced despite default ignores'

        lat = []
        (b/'notes/example').write_text('edit from B\n')
        lat.append(expect(lambda: text(a/'notes/example') == 'edit from B\n', 'B->A edit'))
        (a/'notes/example').write_text('edit from A\n')
        lat.append(expect(lambda: text(b/'notes/example') == 'edit from A\n', 'A->B edit'))
        (b/'notes/sub/deep').mkdir(parents=True); (b/'notes/sub/deep/new.txt').write_text('new from B\n')
        lat.append(expect(lambda: text(a/'notes/sub/deep/new.txt') == 'new from B\n', 'B->A new file'))
        (a/'notes/pic.bin').write_bytes(bytes(range(256)) * 4096)  # 1 MiB binary
        lat.append(expect(lambda: (b/'notes/pic.bin').exists() and (b/'notes/pic.bin').read_bytes() == bytes(range(256)) * 4096, 'A->B binary'))
        (b/'notes/pic.bin').write_bytes(b'\x00changed')
        lat.append(expect(lambda: (a/'notes/pic.bin').read_bytes() == b'\x00changed', 'B->A binary edit'))
        (a/'notes/sub/deep/new.txt').unlink()
        lat.append(expect(lambda: not (b/'notes/sub/deep/new.txt').exists(), 'A->B delete'))
        assert not (b/'notes/sub').exists(), 'empty directories left behind'
        shutil.rmtree(b/'notes/.venv', ignore_errors=True)
        for i in range(200): (a/f'notes/bulk/{i // 20}').mkdir(parents=True, exist_ok=True); (a/f'notes/bulk/{i // 20}/{i}.md').write_text(f'bulk {i}\n')
        lat.append(expect(lambda: all(text(b/f'notes/bulk/{i // 20}/{i}.md') == f'bulk {i}\n' for i in range(200)), '200 new files'))
        os.rename(a/'notes/bulk', a/'notes/bulk-moved')
        expect(lambda: not (b/'notes/bulk').exists() and text(b/'notes/bulk-moved/9/199.md') == 'bulk 199\n', 'directory rename')
        print('latencies (s):', ' '.join(f'{x:.2f}' for x in lat))

        # Offline edits on both sides of one text file merge when they touch different lines.
        (a/'notes/doc.md').write_text('one\ntwo\nthree\nfour\n')
        expect(lambda: text(b/'notes/doc.md') == 'one\ntwo\nthree\nfour\n', 'doc synced')
        stop('B')
        (b/'notes/doc.md').write_text('ONE\ntwo\nthree\nfour\n')
        (a/'notes/doc.md').write_text('one\ntwo\nthree\nFOUR\n')
        (b/'notes/offline-new').write_text('made offline\n')
        (b/'notes/b-only').unlink()
        (b/'notes/pic.bin').write_bytes(b'B offline')  # binary conflict: hub's version wins, B's is backed up
        time.sleep(.5); (a/'notes/pic.bin').write_bytes(b'A meanwhile')
        time.sleep(.5)
        start('B', eb)
        expect(lambda: text(a/'notes/doc.md') == 'ONE\ntwo\nthree\nFOUR\n' and text(b/'notes/doc.md') == 'ONE\ntwo\nthree\nFOUR\n', 'text merge')
        expect(lambda: text(a/'notes/offline-new') == 'made offline\n' and not (a/'notes/b-only').exists(), 'offline new + delete')
        expect(lambda: (b/'notes/pic.bin').read_bytes() == b'A meanwhile', 'binary conflict resolved to hub')
        assert any(p.read_bytes() == b'B offline' for p in (b/'.localsync/backup').rglob('pic.bin')), 'conflicting binary not backed up'

        # Folders: added on the peer, appears on the host; .syncignore syncs and applies.
        (b/'proj').mkdir(); (b/'proj/readme').write_text('project\n'); (b/'proj/.syncignore').write_text('secret*\n')
        (b/'proj/secret.txt').write_text('keep out\n')
        cli(eb, 'add', str(b/'proj'))
        expect(lambda: text(a/'proj/readme') == 'project\n', 'peer-added folder reaches host')
        assert 'proj' in cli(ea, 'ls')
        time.sleep(.5); assert not (a/'proj/secret.txt').exists(), '.syncignore not applied'

        # Restarting the host keeps the index; the peer reconnects and catches up.
        stop('A'); (b/'notes/while-host-down').write_text('queued\n'); start('A', ea)
        expect(lambda: text(a/'notes/while-host-down') == 'queued\n', 'catch up after host restart', timeout=40)

        # Un-ignoring a path fetches what changed while it was ignored.
        (b/'proj/.syncignore').write_text('secret*\nscratch*\n')
        expect(lambda: text(a/'proj/.syncignore') == 'secret*\nscratch*\n', 'ignore rule synced')
        (a/'proj/scratch.txt').write_text('A only while ignored\n'); time.sleep(.5)
        assert not (b/'proj/scratch.txt').exists()
        (b/'proj/.syncignore').write_text('secret*\n')
        expect(lambda: text(b/'proj/scratch.txt') == 'A only while ignored\n', 'un-ignored file fetched')

        # One-shot sync on a peer whose daemon is stopped.
        stop('B'); (a/'notes/for-once').write_text('once\n')
        time.sleep(.5); out = cli(eb, 'sync')
        assert text(b/'notes/for-once') == 'once\n', 'localsync sync did not pull:\n' + out
        start('B', eb)

        # A third machine needs bytes only B still has (the host skips the folder now).
        cli(ea, 'map', 'proj', '--skip'); time.sleep(.5)
        c, ec = setup('C', 'peer')
        start('C', ec)
        expect(lambda: text(c/'proj/readme') == 'project\n' and text(c/'notes/doc.md') == 'ONE\ntwo\nthree\nFOUR\n', 'third machine served by a peer', timeout=30)

        # A new hub index (hub state lost): machines resync as fresh and keep syncing.
        stop('A'); shutil.rmtree(a/'.localsync/hub'); start('A', ea)
        expect(lambda: 'new hub index' in logs('B'), 'peer noticed the new hub', timeout=40)
        time.sleep(1)
        (a/'notes/after-reset').write_text('fresh hub\n')
        expect(lambda: text(b/'notes/after-reset') == 'fresh hub\n', 'sync after hub reset')
        (b/'notes/offline-new').unlink()
        expect(lambda: not (a/'notes/offline-new').exists(), 'delete after hub reset')

        time.sleep(1)
        print(f'daemon RSS: A {rss("A")} MB, B {rss("B")} MB')
        print('PASS')
    finally:
        for n in list(procs): stop(n)
