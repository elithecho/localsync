"""Two temporary homes, one real loopback sync server; no launchd or live store."""
import json, os, shutil, socket, subprocess, tempfile, time
from pathlib import Path

root = Path(__file__).resolve().parents[1]
cli = root / 'node_modules/pushwork/dist/cli.js'
server = os.getenv('PUSHWORK_BIN', str(Path.home() / '.local/bin/subduction'))
bun = shutil.which('bun')
assert bun and Path(server).is_file(), 'requires bun and the installed Subduction server'
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
endpoint = f'ws://127.0.0.1:{port}'
with tempfile.TemporaryDirectory() as tmp:
    processes = []
    def setup(name):
        home = Path(tmp) / name
        state = home / '.localsync'; store = state / 'store'
        state.mkdir(parents=True); (home / 'notes').mkdir()
        env = dict(os.environ, HOME=str(home), LOCALSYNC_DIR=str(state), PUSHWORK_BIN=server,
                   LOCALSYNC_PORT=str(port), PUSHWORK_SUBDUCTION_SERVER=endpoint,
                   LOCALSYNC_POLL_MS='3000', LOCALSYNC_DEBOUNCE_MS='200')
        cfg = dict(role='host' if name == 'A' else 'peer', ip='127.0.0.1', dns='127.0.0.1', endpoint=endpoint)
        (state / 'config.json').write_text(json.dumps(cfg)); return home, store, env
    def start(env):
        processes.append(subprocess.Popen([bun, root / 'localsync.ts', 'run'], env=env))
    def expect(check):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            assert all(p.poll() is None for p in processes), 'daemon exited'
            if check(): return
            time.sleep(.2)
        raise AssertionError('sync timed out')
    def content(path): return path.read_text() if path.exists() else None
    a, sa, ea = setup('A'); b, sb, eb = setup('B')
    pa, pb = a/'notes/example', b/'notes/example'
    try:
        sa.mkdir(); (sa/'registry').write_text('notes\tnotes\n'); pa.write_text('first')
        subprocess.run([bun, cli, '--quiet', 'init'], cwd=sa, env=ea, check=True, timeout=45)
        start(ea); expect(lambda: (sa.parent/'baseline.json').is_file())
        url = json.loads((sa/'.pushwork/config.json').read_text())['rootUrl']
        subprocess.run([bun, cli, '--quiet', 'clone', url, sb], cwd=b, env=eb, check=True, timeout=60)
        start(eb); expect(lambda: content(pb) == 'first')
        pb.write_text('in-place edit'); expect(lambda: content(pa) == 'in-place edit')
        pa.unlink(); expect(lambda: not pb.exists())
        print('PASS: clone, polled in-place edit, deletion across two daemons')
    finally:
        for p in reversed(processes): p.terminate(); p.wait(timeout=10)
