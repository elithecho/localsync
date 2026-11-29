"""Two temporary homes, one real loopback sync server; no launchd or live store."""
import json, os, shlex, shutil, socket, subprocess, tempfile, time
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
    host_log = Path(tmp) / 'host.log'
    fault = Path(tmp) / 'inspect-fault'
    wrapper = Path(tmp) / 'subduction'
    wrapper.write_text('#!/bin/sh\n' + f'f={shlex.quote(str(fault))}\n' + '''if [ "$1" = inspect ] && [ -f "$f" ]; then
  if [ "$(cat "$f")" = interrupt ]; then rm "$f"; kill -TERM "$PPID"; fi
  exit 1
fi
''' + f'exec {shlex.quote(server)} "$@"\n')
    wrapper.chmod(0o700)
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
        log = host_log if env['HOME'].endswith('/A') else Path(tmp)/'peer.log'
        with log.open('a') as out:
            processes.append(subprocess.Popen([bun, root / 'localsync.ts', 'run'], env=env, stdout=out))
    def expect(check):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            assert all(p.poll() is None for p in processes), 'daemon exited'
            if check(): return
            time.sleep(.2)
        raise AssertionError('sync timed out')
    def content(path): return path.read_text() if path.exists() else None
    a, sa, ea = setup('A'); b, sb, eb = setup('B')
    ea['PUSHWORK_BIN'] = str(wrapper)
    pa, pb = a/'notes/example', b/'notes/example'
    try:
        sa.mkdir(); (sa/'registry').write_text('notes\tnotes\n'); pa.write_text('first')
        subprocess.run([bun, cli, '--quiet', 'init'], cwd=sa, env=ea, check=True, timeout=45)
        start(ea); expect(lambda: (sa.parent/'baseline.json').is_file())
        baseline = sa.parent/'baseline.json'
        skipped = 'skipped document engine'
        expect(lambda: skipped in host_log.read_text())
        # Unknown metadata must run a full sync. A worker interrupted mid-check cannot
        # leave a reusable token, even when the next inspection would otherwise match.
        for failure in ('missing', 'interrupt'):
            prior = baseline.stat().st_mtime_ns
            fault.write_text(failure)
            expect(lambda: baseline.stat().st_mtime_ns != prior)
            fault.unlink(missing_ok=True)
            count = host_log.read_text().count(skipped)
            expect(lambda: host_log.read_text().count(skipped) > count)
        url = json.loads((sa/'.pushwork/config.json').read_text())['rootUrl']
        subprocess.run([bun, cli, '--quiet', 'clone', url, sb], cwd=b, env=eb, check=True, timeout=60)
        start(eb); expect(lambda: content(pb) == 'first')
        peer = processes.pop(); peer.terminate(); peer.wait(timeout=10)
        pb.write_text('offline edit')
        eb['LOCALSYNC_POLL_MS'] = '8000'
        start(eb)
        expect(lambda: (sb.parent/'localsync.pid').read_text().strip() == str(processes[-1].pid)
               if (sb.parent/'localsync.pid').exists() else False)
        # Export happens before opening the document engine. A warm start must not export yet.
        time.sleep(2)
        assert content(sb/'files/notes/example') == 'first', 'warm restart triggered immediate sync'
        expect(lambda: content(pa) == 'offline edit')
        pb.write_text('in-place edit'); expect(lambda: content(pa) == 'in-place edit')
        pa.unlink(); expect(lambda: not pb.exists())
        print('PASS: clone, polled in-place edit, deletion across two daemons')
    finally:
        for p in reversed(processes): p.terminate(); p.wait(timeout=10)
