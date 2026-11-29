"""macOS: python3 scripts/incremental-probe/run.py [file-count] [padding-bytes].
Real daemon, worker, watcher, server and LMDBs. Only the temporary checkout loads the fault observer.
"""
import ctypes, json, os, secrets, shutil, socket, subprocess, sys, tempfile, time
from pathlib import Path


def footprint(pid):
    # Darwin rusage_info_v4: 16-byte UUID then 64-bit counters (sys/resource.h).
    buf = (ctypes.c_uint64 * 64)()
    if ctypes.CDLL(None).proc_pid_rusage(pid, 4, ctypes.byref(buf)):
        raise RuntimeError(f'cannot read physical footprint for {pid}')
    return dict(current=buf[2 + 7], peak=buf[2 + 28])

if sys.argv[1:2] == ['measure']:
    worker, daemon = map(int, sys.argv[2:])
    stats = dict(worker=footprint(worker), daemon=footprint(daemon))
    server = subprocess.run(['pgrep', '-P', str(daemon), '-x', 'subduction'], capture_output=True, text=True)
    if server.returncode == 0: stats['server'] = footprint(int(server.stdout.strip()))
    print(json.dumps(stats)); sys.exit()

here = Path(__file__).resolve().parent
project = here.parents[1]
fault = here/'fault.ts'
cli = project/'node_modules/pushwork/dist/cli.js'
bun = shutil.which('bun'); server = Path(os.getenv('PUSHWORK_BIN', Path.home()/'.local/bin/subduction'))
assert sys.platform == 'darwin' and bun and server.is_file()
count = int(sys.argv[1]) if len(sys.argv) > 1 else 1500
padding = int(sys.argv[2]) if len(sys.argv) > 2 else 128
assert count > 1 and padding >= 0
with socket.socket() as sock:
    sock.bind(('127.0.0.1', 0)); port = sock.getsockname()[1]
endpoint = f'ws://127.0.0.1:{port}'
base = 'north: original\nmiddle: untouched\nsouth: original\n'
left = base.replace('north: original', 'north: A'); right = base.replace('south: original', 'south: B')
merged = left.replace('south: original', 'south: B')
with tempfile.TemporaryDirectory(prefix='localsync-probe-') as tmp:
    t = Path(tmp); (t/'fixture-marker').touch()
    copy = t/'app'; copy.mkdir(); (copy/'node_modules').symlink_to(project/'node_modules')
    for f in project.glob('*.ts'): shutil.copy(f, copy)
    entry = copy/'localsync.ts'
    shebang, original = entry.read_text().split('\n', 1)
    entry.write_text(shebang + '\nif(process.argv[2] === "_cycle") await import(' + json.dumps(str(fault)) + ');\n' + original)
    active = []
    def env(side):
        home = t/side; state = home/'.localsync'
        return dict(os.environ, HOME=str(home), LOCALSYNC_DIR=str(state), LOCALSYNC_PROBE=tmp,
                    LOCALSYNC_PORT=str(port), LOCALSYNC_POLL_MS='15000' if side=='A' else '6000', LOCALSYNC_DEBOUNCE_MS='200',
                    PUSHWORK_BIN=str(server), PUSHWORK_SUBDUCTION_SERVER=endpoint, RUST_LOG='warn')
    def run(args, side):
        subprocess.run(args, cwd=t/side/'.localsync/store', env=env(side), check=True, timeout=300)
    def launch(args, side):
        with (t/(side+'.log')).open('a') as out:
            p = subprocess.Popen(args, env=env(side), stdout=out, stderr=out)
        active.append(p); return p
    def until(condition, seconds=45):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            assert all(p.poll() is None for p in active), 'fixture process exited early'
            if condition(): return
            time.sleep(.1)
        raise TimeoutError('fixture did not reach expected state')
    def log(side): return (t/(side+'.log')).read_text()
    try:
        for side in 'AB':
            st=t/side/'.localsync'; (st/'store').mkdir(parents=True)
            (st/'config.json').write_text(json.dumps(dict(role='host' if side=='A' else 'peer',ip='127.0.0.1', dns='127.0.0.1', endpoint=endpoint)))
        sa = t/'A/.localsync'; sa.joinpath('server.key').write_text(secrets.token_hex(32))
        setup = launch([server,'server','--auth','open','--socket',f'127.0.0.1:{port}','--data-dir',sa/'server','--key-file',sa/'server.key','--ready-file',t/'ready'], 'A')
        until((t/'ready').is_file)
        notes=sa/'store/files/notes'; notes.mkdir(parents=True)
        target = 'note-0001.txt'; filler = 'x'*padding
        for i in range(count): (notes/f'note-{i:04d}.txt').write_text(base if i==1 else f'note {i}\n{filler}\n')
        (sa/'store/registry').write_text('notes\tnotes\n')
        run([bun,cli,'--quiet','init'],'A'); run([bun,cli,'--quiet','sync'],'A')
        url=json.loads((sa/'store/.pushwork/config.json').read_text())['rootUrl']
        run([bun,cli,'--quiet','clone',url,t/'B/.localsync/store'],'B')
        for side in 'AB':
            st=t/side/'.localsync'; shutil.copytree(st/'store/files/notes',t/side/'notes')
        setup.terminate(); setup.wait(timeout=10); active.remove(setup)
        pa=t/'A/notes'/target; pb=t/'B/notes'/target
        def index(side): return t/side/'.localsync/store/.pushwork/localsync-revisions.json'
        def ready(side): return index(side).exists() and (t/side/'.localsync/baseline.json').exists()
        launch([bun,entry,'run'],'A'); until(lambda:ready('A'),300)
        peer=launch([bun,entry,'run'],'B'); until(lambda:ready('B'),300)
        for side in 'AB': assert len(json.loads(index(side).read_text())['files']) == count
        # First, verify a normal watch and incoming poll use exactly root + file.
        first=base.replace('middle: untouched','middle: verified')
        pa.write_text(first)
        until(lambda: pb.read_text()==first and 'incremental notes/'+target+' (2 documents)' in log('A') and 'incremental notes/'+target+' (2 documents)' in log('B'),90)
        peer.terminate(); peer.wait(timeout=10); active.remove(peer)
        # B edits the older disk revision while A publishes a different line.
        left=first.replace('north: original','north: A')
        right=first.replace('south: original','south: B')
        merged=left.replace('south: original','south: B')
        pb.write_text(right)
        before=log('A').count('incremental notes/'+target)
        pa.write_text(left)
        until(lambda:log('A').count('incremental notes/'+target)>before,90)
        sb=t/'B/.localsync'
        (sb/'interrupt-after-file').touch()
        peer=launch([bun,entry,'run'],'B')
        until(lambda:(sb/'interrupted').exists(),90)
        assert json.loads((sb/'interrupted').read_text())['content']==merged, 'stale-base merge failed before crash'
        assert (sb/'store/.pushwork/localsync-pending.json').exists()
        peer.terminate(); peer.wait(timeout=10); active.remove(peer)
        launch([bun,entry,'run'],'B')
        until(lambda:pa.read_text()==merged and pb.read_text()==merged and not (sb/'store/.pushwork/localsync-pending.json').exists() and 'recovered notes/'+target in log('B'),90)
        matched_heads = []
        for side in 'AB':
            st = t/side/'.localsync'
            for i in range(count):
                name = f'note-{i:04d}.txt'
                expected = merged if name == target else f'note {i}\n{filler}\n'
                assert (t/side/'notes'/name).read_text() == (st/'store/files/notes'/name).read_text() == expected
            matched_heads.append(sorted(json.loads(index(side).read_text())['files']['notes/'+target]['heads']))
            lines=log(side).splitlines()
            samples=[]
            narrow=False
            for line in lines:
                if f'incremental notes/{target} (2 documents)' in line or f'recovered notes/{target} (2 documents)' in line: narrow=True
                if line.startswith('MEMORY '):
                    if narrow: samples.append(json.loads(line[7:]))
                    narrow=False
            assert samples and (side!='A' or all('server' in s for s in samples))
            print(side,'measured single-file workers',len(samples),'peak MiB upper bound',
                  round(max(sum(v['peak'] for v in s.values()) for s in samples)/2**20,1))
        assert matched_heads[0] == matched_heads[1], 'text matches but file revisions differ'
        print('PASS: worker killed after file acknowledgement; daemon restart replayed edit and notification')
        print(f'PASS: {count} files per mirror, {padding} filler bytes/file; both on-disk texts exactly match independent expected merge')
    except BaseException:
        for side in 'AB':
            if (t/(side+'.log')).exists(): print(side,log(side)[-3500:],file=sys.stderr)
        raise
    finally:
        for p in reversed(active): p.terminate(); p.wait(timeout=10)
