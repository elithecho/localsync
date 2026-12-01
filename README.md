# localsync

Sync folders between your machines over [Tailscale](https://tailscale.com).
No cloud and no public server: one of your machines hosts the sync server on its
tailnet address, and the others connect to it.

## Requirements

On every machine:

- Tailscale, logged in to the same tailnet
- [Bun](https://bun.sh)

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
localsync repo add ws://<machine-a>.<tailnet>.ts.net:18081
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
deleted. These are always ignored: `.git`, `node_modules/`, `.DS_Store`,
`*.tmp`, `.venv/`, `venv/`, `__pycache__/`, `*.pyc`, `.pytest_cache/`,
`.mypy_cache/`, `.ruff_cache/`, `.tox/`, `.next/`, `.turbo/`, `.parcel-cache/`
and `.gradle/`. A `.syncignore` can bring one back with a negated rule, e.g. `!.venv/`.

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
| `repo add <endpoint>` | Join a host and start syncing |
| `sync` | Sync once and exit (other machines, daemon stopped) |

Settings via environment: `LOCALSYNC_PORT` (18081), `LOCALSYNC_DEBOUNCE_MS`
(150), `LOCALSYNC_RESCAN_MS` (600000), `LOCALSYNC_DIR` (`~/.localsync`).

## How it works

- The host runs the **hub**: one index of every synced file's content hash
  (`~/.localsync/hub/hub.db`, SQLite), served over WebSocket and HTTP on the
  tailnet address only. Each change gets a sequence number, so a machine that
  reconnects asks only for what it missed.
- Every machine, the host included, watches its folders. About 150 ms after an
  edit it proposes the change to the hub as "this path went from hash A to hash
  B". The hub accepts only if its current value is still A, then pushes the
  change to every connected machine, which downloads the file from the host
  and verifies its hash. Sub-second end to end on a tailnet.
- A file is only re-read when its size, mtime, ctime or inode changed
  (`~/.localsync/state/state.db` keeps the cache), so a full rescan at startup
  and every 10 minutes (in case a watch event was missed) is cheap. Large files
  are streamed, never held in memory. A daemon typically uses 40–60 MB.
- Concurrent edits: if both sides changed a text file (up to 1 MiB) and the
  edits don't overlap, the result is a line-level 3-way merge from the last
  synced version. Otherwise the change that reached the hub first wins, and
  the other machine's copy goes to `~/.localsync/backup/` first.
- If one machine deletes a file while the other edits it, the edit wins.
- Default paths are relative to `~`, so `/Users/me/x` on a Mac and `/home/me/x`
  on Linux are the same folder with no `map` needed. Symlinks are synced as
  links, with targets relative to `~` when inside it. The executable bit syncs.
- When a folder first syncs on a machine (joining, a new `add`, or a `map` to a
  new path), the shared copy wins. Local-only files go up, and differing local
  files are backed up and replaced. Nothing is deleted on that first sync.
- Folders can't be nested inside each other. If two overlap on a machine, the
  one added later is ignored there until it's remapped.

### Upgrading from the pushwork version

Update and restart **both** machines (the old and new versions don't talk to
each other). Restart the host first. Each machine then does a first sync:
the host's files become the shared copy, and on the other machine any file that
differs is backed up to `~/.localsync/backup/` and replaced. Nothing is
deleted. Once both are running you can delete the old state:
`rm -rf ~/.localsync/store ~/.localsync/server ~/.localsync/server.key ~/.localsync/baseline.json`
and `~/.local/bin/subduction`.

## Security

The hub has no authentication: **any device that can reach your tailnet can
read and write the synced folders.** That's fine for a personal tailnet. On a
shared tailnet, restrict port 18081 with
[Tailscale ACLs](https://tailscale.com/kb/1018/acls) or don't use localsync.
Don't sync folders that hold secrets you wouldn't want on every device.

## Limits

- Only the host runs the hub. If it's asleep, nothing syncs until it wakes;
  machines catch up when it's back.
- Text merges are line-based. Overlapping edits fall back to "first wins, the
  other copy is backed up".
- Every machine syncs every folder unless it runs `map <name> --skip`.

## Dependencies

| Dependency | How it's used | License |
| --- | --- | --- |
| [ignore](https://www.npmjs.com/package/ignore) | npm, pinned to `5.3.2`. Matches `.syncignore` patterns | MIT |
| [node-diff3](https://www.npmjs.com/package/node-diff3) | npm, pinned to `4.0.0`, no dependencies. 3-way text merge | MIT |

Everything else (SQLite, WebSocket, HTTP, hashing) is built into Bun.

## License

[MIT](LICENSE)
