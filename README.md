# localsync

Sync folders between your machines over [Tailscale](https://tailscale.com).
No cloud and no public server: one of your machines hosts the sync server on its
tailnet address, and the others connect to it.

> Experimental. It depends on nightly and prerelease builds of its sync stack
> (see [Dependencies](#dependencies)).

## Requirements

On every machine:

- Tailscale, logged in to the same tailnet
- [Bun](https://bun.sh)

pushwork comes pinned in `package.json` and runs under Bun, so you don't need
Node.js or a global install.

```sh
git clone https://github.com/elithecho/localsync.git ~/Workspace/localsync
cd ~/Workspace/localsync && bun install
ln -s ~/Workspace/localsync/bin/localsync ~/.local/bin/localsync
```

## Setup

**Machine A** (the host, which must be awake for syncing to happen):

```sh
localsync start
localsync add ~/.claude/skills ~/notes
localsync add ~/Workspace/app/.scratch --as app-scratch
localsync repo
```

Each folder gets a name: `--as`, or one made from the path (`claude-skills`,
`notes`).

`localsync start` reads this machine's Tailscale name and serves on
`ws://<machine>.<tailnet>.ts.net:18081`. That address listens on the tailnet
interface only, never on Wi-Fi or localhost. `localsync repo` prints the line
to run on the other machine.

**Machine B** (and any others):

```sh
localsync repo add automerge:... ws://<machine-a>.<tailnet>.ts.net:18081
```

B pulls every folder to the same path under its own home, then keeps syncing.
If B keeps a folder somewhere else, point the name at it. That's best done
before B's first sync:

```sh
localsync map app-scratch ~/code/app/.scratch   # this machine only
localsync map notes --skip                      # don't sync this one here
```

From then on either machine can `add` or `rm` folders, because the list of
folders syncs too. `localsync ls` shows each folder and where it lives on this
machine.

### Ignoring paths

Put a `.syncignore` at the top of a synced folder. It uses gitignore syntax and
syncs like any other file, so every machine follows the same rules:

```gitignore
# ~/.claude/.syncignore
projects/
todos/
*.log
```

An ignored path is left alone on every machine: it isn't pushed, pulled or
deleted. Files that already synced before you ignored them leave the shared
copy, and each machine keeps its own local copy. If you remove a rule, it takes
effect one sync later.

## Commands

| Command | Effect |
| --- | --- |
| `start` / `stop` / `restart` | Run the daemon. macOS: launchd, restarts at login. Linux/WSL: background process |
| `status` / `logs` | Show state, or follow the log |
| `version` | Show the installed Git revision, nearest tag if available, and local modifications |
| `update --check` | Fetch and compare this checkout with its tracking branch without changing installed files |
| `update` | Fast-forward a clean checkout and install locked dependencies; use `restart` afterwards if running |
| `add <path> [--as <name>]` | Sync a folder inside `~` under a name |
| `map <name> <path>` | Keep that folder at a different path on this machine |
| `map <name> --skip` / `--default` | Don't sync it here / go back to the shared path |
| `rm <name\|path>...` | Stop syncing. Files stay on every machine |
| `ls` | Folders, and where each lives on this machine |
| `repo` | Print the join command for another machine |
| `repo add <url> <endpoint>` | Join a host and start syncing |
| `sync` | Run one sync now (daemon stopped) |

Settings via environment: `LOCALSYNC_PORT` (18081), `LOCALSYNC_DEBOUNCE_MS`
(2000), `LOCALSYNC_POLL_MS` (300000, with `LOCALSYNC_RESIDENT_POLL_MS` accepted as a legacy alias), `LOCALSYNC_DIR` (`~/.localsync`), and `LOCALSYNC_PUSHWORK_TIMEOUT_MS` (120000 for manual CLI sync).

## How it works

- `~/.localsync/store/` is one [pushwork](https://www.npmjs.com/package/pushwork)
  repo. It holds a copy of each folder under its name, plus the `registry` file
  that lists each name and its default path. Each machine's own paths live in
  `~/.localsync/paths.json`, which doesn't sync.
- The daemon uses native filesystem watches and batches local edits for 2s. A
  single worker scans and syncs, then exits to release the document history.
  On restart, a machine with a saved baseline and disk snapshot starts watching
  without loading document history. First syncs and queued registry changes run
  immediately. Edits made while stopped are reconciled on the first poll or
  sooner if another local edit triggers a sync.
  The host server stays available between cycles. Incoming changes are pulled
  on the next local sync or a five-minute poll. On the host, unchanged polls
  scan local files and inspect the server's revision IDs without loading the
  document engine. A full sync must first confirm the root and every file;
  a restart, failed worker, or unavailable metadata forces re-confirmation.
- Once a full sync has recorded file revisions, an unambiguous watch on an
  existing regular text file can sync just that file and the VFS directory.
  The local edit is made against the revision that produced the bytes on disk;
  it can merge with text changes that have already arrived from a peer. A
  revision notice in the directory lets another machine pull the file without
  opening unrelated documents. Polls still scan the filesystem, and initial
  enrollment, membership changes, binary files, and uncertain or missing
  notices can require a full reconciliation. Large full syncs can still use GBs.
- Before publishing an incremental edit, the worker saves its exact change in
  `.pushwork/localsync-pending.json` inside the store. If the worker exits between
  saving the file and notifying peers, startup replays that same change and
  finishes the notification and both disk copies before retiring the journal.
- Each sync compares the folder with what was last written to disk, not with
  the repo's live state. Otherwise a file still arriving from the other machine
  would look like a local deletion. If one machine deletes a file while the
  other edits it, the edit wins.
- Default paths are relative to `~`, so `/Users/me/x` on a Mac and `/home/me/x`
  on Linux are the same folder with no `map` needed. Symlinks are stored as
  their targets, also relative to `~`.
- When a folder first syncs on a machine (joining, a new `add`, or a `map` to a
  new path), the shared copy wins. Local-only files go up, and differing local
  files are backed up and replaced. Nothing is deleted on that first sync.
- Folders can't be nested inside each other. If two overlap on a machine, the
  one added later is ignored there until it's remapped.
- If an incoming change would overwrite a local edit that hasn't synced yet,
  the local copy goes to `~/.localsync/backup/` first.
- `.git`, `node_modules`, `.DS_Store` and `*.tmp` are always skipped, plus
  whatever each folder's `.syncignore` lists.

## Security

The server runs with `--auth open`: **any device that can reach your tailnet
can read and write the synced folders.** That's fine for a personal tailnet.
On a shared tailnet, restrict port 18081 with
[Tailscale ACLs](https://tailscale.com/kb/1018/acls) or don't use localsync.
Don't sync folders that hold secrets you wouldn't want on every device.

The host enables Subduction's read-only admin inspector on an ephemeral
`127.0.0.1` port, never the tailnet address. Other processes on the same
machine can read revision metadata there without authentication.

## Limits

- Prebuilt sync servers exist for macOS arm64 and Linux x64/arm64. Windows works
  through WSL. There is no systemd unit.
- Only the host runs the server. If it's asleep, nothing syncs until it wakes.
- Each file keeps its edit history, so large or fast-changing files (build
  output, binaries) make the store grow. Sync text-like folders.
- Every machine syncs every folder unless it runs `map <name> --skip`.

## Dependencies

None is vendored into this repo. `bun install` fetches the npm packages, and the host downloads Subduction on first start.

| Dependency | How it's used | License |
| --- | --- | --- |
| [pushwork](https://www.npmjs.com/package/pushwork) | npm dependency pinned to `2.2.3` (`bun install`). localsync runs its CLI under Bun | MIT OR Apache-2.0 |
| [ignore](https://www.npmjs.com/package/ignore) | npm dependency pinned to `5.3.2`. Matches `.syncignore` patterns | MIT |
| [Subduction](https://github.com/inkandswitch/subduction) | The host downloads a pinned nightly (`v0.22.0-nightly.2026-11-26`) to `~/.local/bin/subduction` | MIT OR Apache-2.0 |

## License

[MIT](LICENSE)
