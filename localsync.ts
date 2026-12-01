#!/usr/bin/env bun
// localsync: keep registered folders under ~ in sync between machines over
// Tailscale.
//
//   machine A: localsync start; localsync add ~/x; localsync repo
//   machine B: localsync repo add <ws-endpoint>
//              localsync map <name> ~/elsewhere   (only if B keeps it at another path)
//
// Each synced folder has a name. The shared registry maps name -> the path it
// had on the machine that added it; any machine can map a name to its own path.
//
// The host runs the hub (engine/hub.ts): the canonical index of every file's
// content hash, bound to its tailnet address. Every machine, the host
// included, watches its folders, proposes each change to the hub as soon as
// it happens, and applies changes the hub pushes back (engine/node.ts).

import { spawn, spawnSync } from "node:child_process";
import {
  copyFileSync, existsSync, lstatSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, statSync, truncateSync,
  watch, writeFileSync, writeSync, type FSWatcher,
} from "node:fs";
import { homedir, hostname } from "node:os";
import { basename, dirname, join, relative, resolve } from "node:path";
import ignore, { type Ignore } from "ignore";
import { DEFAULT_IGNORES, TMP } from "./engine/files.ts";
import { Hub } from "./engine/hub.ts";
import { LocalLink, RemoteLink } from "./engine/link.ts";
import { Node } from "./engine/node.ts";

const HOME = homedir();
const DIR = process.env.LOCALSYNC_DIR ?? join(HOME, ".localsync");
const REGISTRY = join(DIR, "registry"); // "name<TAB>default path" per line; the hub's copy, mirrored here
const OLD_REGISTRY = join(DIR, "store", "registry"); // before the hub existed
const PATHS = join(DIR, "paths.json"); // this machine's overrides: name -> path relative to ~, or null to skip
const OPS = join(DIR, "registry.ops"); // add/rm/map queued for the daemon
const UNSENT = join(DIR, "registry.unsent"); // add/rm not yet confirmed by the hub (other machines)
const CONFIG = join(DIR, "config.json");
const BACKUP = join(DIR, "backup");
const LOG = join(DIR, "localsync.log");
const PID = join(DIR, "localsync.pid");
const STATE = join(DIR, "state");
const HUB = join(DIR, "hub");
const PORT = Number(process.env.LOCALSYNC_PORT ?? 18081);
const DEBOUNCE_MS = Number(process.env.LOCALSYNC_DEBOUNCE_MS ?? 150);
// Watch events can be dropped (sleep, overflow); a full rescan only hashes files whose stat changed.
const RESCAN_MS = Number(process.env.LOCALSYNC_RESCAN_MS ?? 600000);
const LABEL = "dev.localsync";
const PLIST = join(HOME, "Library/LaunchAgents", `${LABEL}.plist`);
const SELF = import.meta.path;

type Config = { role: "host"; ip: string; dns: string; endpoint: string } | { role: "peer"; endpoint: string };

// Write straight to fd 1: under launchd stdout is a file, and buffered
// console output can sit unflushed for minutes.
const log = (...a: unknown[]) => writeSync(1, [new Date().toISOString(), ...a].join(" ") + "\n");
const die = (msg: string): never => {
  console.error(msg);
  process.exit(1);
};
const tilde = (p: string) => (p === HOME ? "~" : p.startsWith(HOME + "/") ? "~/" + p.slice(HOME.length + 1) : p);
const untilde = (p: string) => (p === "~" ? HOME : p.startsWith("~/") ? join(HOME, p.slice(2)) : p);

function readConfig(): Config | undefined {
  try {
    return JSON.parse(readFileSync(CONFIG, "utf8"));
  } catch {}
}

function writeConfig(c: Config) {
  mkdirSync(DIR, { recursive: true });
  writeFileSync(CONFIG, JSON.stringify(c, null, 2) + "\n");
}

// ---------- registry ----------

type Registry = Map<string, string>; // name -> default path relative to ~
type PathMap = Record<string, string | null>; // name -> local path, null = skip here
type Entry = { name: string; rel: string }; // a folder active on this machine

function parseRegistry(text: string): Registry {
  const reg: Registry = new Map();
  for (const line of text.split("\n")) {
    const [name, rel] = line.trim().split("\t");
    if (name && rel && !name.startsWith("#")) reg.set(name, rel);
  }
  return reg;
}

function readRegistry(): Registry {
  if (!existsSync(REGISTRY) && existsSync(OLD_REGISTRY)) copyFileSync(OLD_REGISTRY, REGISTRY);
  return existsSync(REGISTRY) ? parseRegistry(readFileSync(REGISTRY, "utf8")) : new Map();
}

function readPaths(): PathMap {
  try {
    return JSON.parse(readFileSync(PATHS, "utf8"));
  } catch {
    return {};
  }
}

function writePaths(m: PathMap) {
  mkdirSync(DIR, { recursive: true });
  writeFileSync(PATHS, JSON.stringify(m, null, 2) + "\n");
}

const readLines = (file: string) => (existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean) : []);

// CLI edits are queued as tab-separated op lines for the daemon:
//   + name rel   add      - name   remove           (shared: sent to the hub)
//   m name rel   map here s name   skip here   d name   back to default   (this machine only)
function foldOps(reg: Registry, paths: PathMap, lines: string[]) {
  const remapped = new Set<string>();
  for (const line of lines) {
    const [op, name, rel] = line.split("\t");
    if (!name) continue;
    if (op === "+" && rel) reg.set(name, rel);
    else if (op === "-") reg.delete(name), delete paths[name];
    else if (op === "m" && rel) (paths[name] = rel), remapped.add(name);
    else if (op === "s") (paths[name] = null), remapped.add(name);
    else if (op === "d") delete paths[name], remapped.add(name);
  }
  return { reg, paths, remapped };
}

// Registry and local paths as the CLI should see them, queued edits included.
const effective = () => foldOps(readRegistry(), readPaths(), [...readLines(UNSENT), ...readLines(OPS)]);

const overlaps = (a: string, b: string) => a === b || a.startsWith(b + "/") || b.startsWith(a + "/");
const warned = new Set<string>();

// Folders that sync on this machine. Nested folders would sync the same files
// under two names, so a folder overlapping an earlier one is ignored (and
// reported) until it's remapped. Registry order is the same on every machine.
function activeEntries(reg = readRegistry(), paths = readPaths()): Entry[] {
  const out: Entry[] = [];
  for (const [name, def] of reg) {
    const rel = name in paths ? paths[name] : def;
    if (!rel) continue;
    const clash = out.find((e) => overlaps(e.rel, rel));
    if (clash) {
      const msg = `ignoring "${name}": ~/${rel} overlaps "${clash.name}" (~/${clash.rel}); fix with: localsync map ${name} <path>`;
      if (!warned.has(msg)) warned.add(msg), log(msg);
      continue;
    }
    out.push({ name, rel });
  }
  return out;
}

// "~/a/b/", "/Users/me/a/b" -> "a/b". Only paths strictly inside ~.
function toRel(input: string): string {
  const abs = resolve(untilde(input));
  const rel = relative(HOME, abs);
  if (!rel || rel.startsWith("..") || rel.startsWith("/")) die(`Only paths inside ${HOME} can be synced: ${input}`);
  return rel;
}

// "Workspace/a440/paperbase/.scratch" -> "paperbase-scratch"
function defaultName(rel: string) {
  return rel.split("/").slice(-2).map((s) => s.replace(/^\.+/, "")).filter(Boolean).join("-").replace(/[^A-Za-z0-9._-]/g, "-") || "folder";
}

const validName = (n: string) => /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(n);

// ---------- tailnet ----------

function tailnetSelf(): { ip: string; dns: string } | undefined {
  const app = "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
  const which = spawnSync("sh", ["-c", "command -v tailscale"], { encoding: "utf8" }).stdout.trim();
  const ts = which || (existsSync(app) ? app : undefined);
  if (!ts) return;
  const r = spawnSync(ts, ["status", "--json"], { encoding: "utf8" });
  try {
    const self = JSON.parse(r.stdout).Self;
    const ip = (self.TailscaleIPs as string[]).find((a) => a.includes("."));
    return ip ? { ip, dns: String(self.DNSName).replace(/\.$/, "") } : undefined;
  } catch {}
}

// ---------- ignore rules ----------

// <folder>/.syncignore (gitignore syntax) keeps paths out of the sync. It is
// an ordinary synced file, so every machine applies the same rules. The
// defaults come first, so a folder can re-include one with "!name/".
const IGNORE_FILE = ".syncignore";
let rules = new Map<string, Ignore>(); // folder name -> rules
let current: Entry[] = [];
let rulesSig: string | undefined;

// Returns true when the rules changed since the last load (not on the first).
function loadRules() {
  rules = new Map();
  const sig: string[] = [];
  for (const e of current) {
    let own: string[] = [];
    try {
      own = readFileSync(join(HOME, e.rel, IGNORE_FILE), "utf8").split(/\r?\n/).map((l) => l.trim()).filter((l) => l && !l.startsWith("#"));
    } catch {}
    rules.set(e.name, ignore().add(DEFAULT_IGNORES).add(own));
    sig.push(e.name, ...own);
  }
  const prev = rulesSig;
  rulesSig = sig.join("\n");
  return prev !== undefined && prev !== rulesSig;
}

// key = "<name>/<path inside the folder>"; dir adds the trailing slash that "logs/" patterns need.
function ignored(key: string, dir = false) {
  const i = key.indexOf("/");
  if (i < 0) return false;
  const ig = rules.get(key.slice(0, i));
  return !!ig && ig.ignores(key.slice(i + 1) + (dir ? "/" : ""));
}

// ---------- daemon ----------

let node: Node;
let hub: Hub | undefined;
let remote: RemoteLink | undefined;
let rescanNext = false; // scan everything once the next batch of changes is in

const capLog = () => {
  try {
    if (statSync(LOG).size > 5 * 1024 * 1024) truncateSync(LOG, 0), log("log truncated at 5MB");
  } catch {}
};

function report(p: Promise<unknown>) {
  p.catch((e) => log("sync error:", (e as Error).message)).finally(capLog);
}

const scanAll = () => node.run(() => node.pushKeys(node.allKeys()));

// Re-read the hub's whole index, then compare every local file: after a folder
// became active here or ignore rules changed, entries skipped earlier matter now.
function fullResync() {
  if (hub) {
    report(node.run(async () => {
      await node.receive(hub!.since(0));
      await node.pushKeys(node.allKeys());
    }));
  } else {
    node.needFull = true; // kept until a full index has been applied, across restarts
    remote?.resync();
  }
}

// Shared registry ops go to the hub; local path ops apply here. A folder whose
// local path changed starts over as fresh, so the move can't read as a mass deletion.
function applyOps() {
  if (!existsSync(OPS)) return;
  const taking = OPS + ".taking";
  renameSync(OPS, taking); // a concurrent CLI append lands in a fresh OPS file
  const lines = readLines(taking);
  const { paths, remapped } = foldOps(new Map(), readPaths(), lines.filter((l) => !"+-".includes(l[0])));
  writePaths(paths);
  const shared = lines.filter((l) => "+-".includes(l[0]));
  if (shared.length) writeFileSync(UNSENT, shared.map((l) => l + "\n").join(""), { flag: "a" });
  rmSync(taking);
  sendRegistryOps();
  if (remapped.size) refresh();
}

let sending = false; // one registry request in flight, so acknowledged lines are exactly the first ones
function sendRegistryOps() {
  const ops = readLines(UNSENT);
  if (!ops.length || sending) return;
  if (hub) {
    hub.applyRegistryOps(ops);
    rmSync(UNSENT);
  } else if (remote?.connected) {
    sending = true;
    remote.regops(ops).then(() => {
      const rest = readLines(UNSENT).slice(ops.length);
      if (rest.length) writeFileSync(UNSENT, rest.map((l) => l + "\n").join(""));
      else rmSync(UNSENT, { force: true });
    }, (e) => log("registry update not sent yet:", (e as Error).message)).finally(() => {
      sending = false;
      if (readLines(UNSENT).length) sendRegistryOps();
    });
  }
}

// The folder list changed: watch the new set; a newly active folder needs the
// hub's full index before its local files can be compared.
function refresh() {
  const before = new Set(current.map((e) => `${e.name}\t${e.rel}`));
  current = activeEntries();
  const rulesChanged = loadRules();
  rewatch(current);
  // A folder dropped or moved here starts fresh if it comes back. Queued, so
  // a pass in flight can't write a record back after it's forgotten.
  const now = new Set(current.map((e) => `${e.name}\t${e.rel}`));
  const gone = [...before].filter((k) => !now.has(k)).map((k) => k.split("\t")[0]);
  if (gone.length) report(node.run(() => gone.forEach((n) => node.forget(n))));
  const added = current.some((e) => !before.has(`${e.name}\t${e.rel}`));
  if (added || rulesChanged) fullResync();
}

function onRegistry(text: string) {
  const prev = existsSync(REGISTRY) ? readFileSync(REGISTRY, "utf8") : undefined;
  if (prev !== text) writeFileSync(REGISTRY, text);
  refresh();
}

const watchers = new Map<string, FSWatcher>();
let dirty = new Set<string>();
let timer: ReturnType<typeof setTimeout> | undefined;

function flushDirty() {
  const keys = dirty;
  dirty = new Set();
  if (!keys.size) return;
  if ([...keys].some((k) => basename(k) === IGNORE_FILE) && loadRules()) fullResync();
  report(node.run(async () => {
    const all = new Set<string>();
    for (const k of keys) for (const x of node.keysUnder(k)) all.add(x);
    await node.pushKeys(all);
  }));
}

// One recursive watcher per registered path; a single file is watched through its parent.
function rewatch(entries: Entry[]) {
  const want = new Map(entries.map((e) => [join(HOME, e.rel), e.name]));
  for (const [p, w] of watchers) if (!want.has(p) || !existsSync(p)) (w.close(), watchers.delete(p));
  for (const [p, folder] of want) {
    // A folder new to this machine appears with its first file; rewatch runs after every batch.
    if (watchers.has(p) || !existsSync(p)) continue;
    const isDir = statSync(p).isDirectory();
    const only = isDir ? undefined : basename(p);
    try {
      const w = watch(isDir ? p : dirname(p), { recursive: isDir }, (_ev, name) => {
        if (only && name !== only) return;
        const n = name ? String(name) : "";
        if (n.includes(TMP)) return; // our own temp files
        const key = isDir && n ? `${folder}/${n}` : folder;
        if (key !== folder && ignored(key)) return;
        dirty.add(key);
        clearTimeout(timer);
        timer = setTimeout(flushDirty, DEBOUNCE_MS);
      });
      w.on("error", () => watchers.delete(p));
      watchers.set(p, w);
    } catch (e) {
      log("watch failed", tilde(p), (e as Error).message);
    }
  }
}

function openNode() {
  return new Node({ dir: STATE, home: HOME, backupDir: BACKUP, folders: () => current, ignored, log });
}

async function daemon(once = false) {
  const config = readConfig() ?? die("Not set up. Run `localsync start` (first machine) or `localsync repo add <endpoint>`.");
  mkdirSync(DIR, { recursive: true });
  node = openNode();
  current = activeEntries();
  loadRules();

  if (config.role === "host") {
    hub = new Hub(HUB, existsSync(REGISTRY) || existsSync(OLD_REGISTRY) ? [...readRegistry()].map(([n, r]) => `${n}\t${r}\n`).join("") : "");
    // The hub serves the host's own files when they still hold the requested bytes.
    hub.local = async (key, hash) => {
      const path = node.pathOf(key);
      if (path && (await node.disk(key, path)).slice(2) === hash) return path;
    };
    try {
      hub.serve(config.ip, PORT, log);
    } catch (e) {
      die(`cannot listen on ${config.ip}:${PORT}: ${(e as Error).message}. Is an older localsync (or anything else) still running there?`);
    }
    node.link = new LocalLink(hub);
    hub.subscribe({ changes: (c) => report(node.run(() => node.receive(c)).then(() => rewatch(current))), registry: onRegistry });
    setInterval(() => report(hub!.gc()), RESCAN_MS);
    log(`localsync host: hub on ${config.endpoint}, ${current.length} folders`);
  } else {
    const hello = () => ({ name: hostname(), epoch: node.meta("epoch"), since: node.needFull ? 0 : Number(node.meta("seq") ?? 0) });
    remote = new RemoteLink(config.endpoint, hello, {
      welcome(epoch) {
        // Queued behind any pass in flight; a different hub makes every key fresh.
        report(node.run(() => { if (node.adoptEpoch(epoch)) log("new hub index; resyncing every folder as fresh"); }));
        rescanNext = true; // the hub sends the backlog next; then compare every local file
      },
      changes(c) {
        const scan = rescanNext || !!c.full;
        rescanNext = false;
        report(node.run(async () => {
          if (loadRules()) fullResync();
          await node.receive(c);
          if (scan) await node.pushKeys(node.allKeys());
        }).then(() => {
          rewatch(current);
          if (scan && once && !node.needFull) finishOnce();
        }));
      },
      want: (hash, key) => report(node.run(() => node.offer(hash, key))),
      registry: onRegistry,
      up() {
        log(`connected to ${config.endpoint}`);
        sendRegistryOps();
      },
      down() {
        log("hub connection lost; reconnecting");
      },
    }, log);
    node.link = remote;
    log(`localsync peer: ${config.endpoint}, ${current.length} folders`);
  }

  if (once) return;
  writeFileSync(PID, process.pid + "\n");
  const shutdown = () => process.exit(0);
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
  process.on("SIGUSR1", applyOps);
  process.on("exit", () => {
    try {
      if (readFileSync(PID, "utf8").trim() === String(process.pid)) rmSync(PID);
    } catch {}
  });
  rewatch(current);
  applyOps();
  sendRegistryOps();
  if (hub) {
    report(node.run(async () => {
      if (node.adoptEpoch(hub!.epoch)) log("new hub index; every folder syncs as fresh");
      await node.receive(hub!.since(Number(node.meta("seq") ?? 0)));
      await node.pushKeys(node.allKeys());
    }).then(() => log("initial scan done")));
  }
  setInterval(() => report(scanAll()), RESCAN_MS);
}

function finishOnce() {
  node.run(async () => {}).then(() => {
    log("sync done");
    remote?.close();
    process.exit(0);
  });
}

// ---------- CLI ----------

function daemonPid(): number | undefined {
  if (!existsSync(PID)) return;
  const pid = Number(readFileSync(PID, "utf8"));
  try {
    process.kill(pid, 0);
    return pid;
  } catch {}
}

const uid = () => process.getuid?.() ?? 0;

// First `start` on a machine with no config makes it the host.
function setupHost() {
  const self = tailnetSelf() ?? die("Tailscale is not running here. To join another machine instead, use `localsync repo add <endpoint>`.");
  const endpoint = `ws://${self.dns}:${PORT}`;
  writeConfig({ role: "host", ip: self.ip, dns: self.dns, endpoint });
  console.log(`Hosting on ${endpoint} (tailnet only).`);
}

function start() {
  if (!readConfig()) setupHost();
  if (daemonPid()) return console.log(`Already running (pid ${daemonPid()})`);
  const bun = process.execPath;
  if (process.platform === "darwin") {
    // launchd keeps it alive and restarts it at login until `localsync stop`.
    const path = [join(HOME, ".bun/bin"), join(HOME, ".local/bin"), "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin"].join(":");
    mkdirSync(dirname(PLIST), { recursive: true });
    writeFileSync(
      PLIST,
      `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>${LABEL}</string>
  <key>ProgramArguments</key><array><string>${bun}</string><string>${SELF}</string><string>run</string></array>
  <key>WorkingDirectory</key><string>${DIR}</string>
  <key>EnvironmentVariables</key><dict><key>PATH</key><string>${path}</string></dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>10</integer>
  <key>StandardOutPath</key><string>${LOG}</string>
  <key>StandardErrorPath</key><string>${LOG}</string>
</dict></plist>
`,
    );
    spawnSync("launchctl", ["bootout", `gui/${uid()}/${LABEL}`]);
    const r = spawnSync("launchctl", ["bootstrap", `gui/${uid()}`, PLIST], { encoding: "utf8" });
    if (r.status !== 0) die(`launchctl bootstrap failed: ${r.stderr}`);
  } else {
    mkdirSync(DIR, { recursive: true });
    const fd = openSync(LOG, "a");
    spawn(bun, [SELF, "run"], { cwd: DIR, detached: true, stdio: ["ignore", fd, fd] }).unref();
  }
  console.log(`Started. Logs: ${LOG}`);
}

async function stop() {
  if (process.platform === "darwin" && existsSync(PLIST)) {
    spawnSync("launchctl", ["bootout", `gui/${uid()}/${LABEL}`]);
    rmSync(PLIST);
  }
  const pid = daemonPid();
  if (pid) {
    try {
      process.kill(pid);
    } catch {}
    for (let i = 0; i < 20 && daemonPid(); i++) await Bun.sleep(250);
  }
  console.log(pid ? `Stopped (pid ${pid})` : "Not running");
}

// Queue the edit; a running daemon picks it up at once, otherwise at its next start.
function edit(...fields: string[]) {
  mkdirSync(DIR, { recursive: true });
  writeFileSync(OPS, fields.join("\t") + "\n", { flag: "a" });
  const pid = daemonPid();
  if (pid) process.kill(pid, "SIGUSR1");
}

function requireSetup() {
  if (!readConfig()) die("Not set up. Run `localsync start` or `localsync repo add <endpoint>` first.");
}

// Local folders other than `except`, to refuse nested or overlapping paths.
function overlap(rel: string, except?: string) {
  const { reg, paths } = effective();
  return activeEntries(reg, paths).find((e) => e.name !== except && overlaps(e.rel, rel));
}

function add(input: string, as?: string) {
  requireSetup();
  const rel = toRel(input);
  if (!lstatSync(join(HOME, rel), { throwIfNoEntry: false })) die(`Not found: ${input}`);
  const name = as ?? defaultName(rel);
  if (!validName(name)) die(`Bad name "${name}": use letters, digits, ".", "_" or "-".`);
  const { reg } = effective();
  if (reg.has(name)) die(`"${name}" is already synced. Pick another name with --as, or point it here with: localsync map ${name} ${tilde(join(HOME, rel))}`);
  const clash = overlap(rel);
  if (clash) die(`~/${rel} overlaps "${clash.name}" (~/${clash.rel}).`);
  edit("+", name, rel);
  console.log(`Syncing ~/${rel} as "${name}"`);
}

// A name, or a local path that some folder is mapped to.
function resolveName(input: string) {
  const { reg, paths } = effective();
  if (reg.has(input)) return input;
  const rel = toRel(input);
  return activeEntries(reg, paths).find((e) => e.rel === rel)?.name ?? die(`Not synced: ${input}`);
}

function rm(input: string) {
  requireSetup();
  const name = resolveName(input);
  edit("-", name);
  console.log(`Stopped syncing "${name}" (files stay on every machine)`);
}

function map(name?: string, target?: string) {
  requireSetup();
  if (!name || !target) return die("usage: localsync map <name> <path> | --skip | --default");
  const { reg } = effective();
  if (!reg.has(name)) die(`No synced folder named "${name}". See \`localsync ls\`.`);
  if (target === "--skip") return edit("s", name), console.log(`"${name}" won't sync on this machine`);
  const rel = target === "--default" ? reg.get(name)! : toRel(target);
  const clash = overlap(rel, name);
  if (clash) die(`~/${rel} overlaps "${clash.name}" (~/${clash.rel}).`);
  if (target === "--default") edit("d", name);
  else edit("m", name, rel);
  console.log(`"${name}" syncs to ~/${rel} on this machine`);
}

// `repo add <endpoint>`; an older join line also carried an automerge: URL, which is ignored.
function repoAdd(...words: string[]) {
  const endpoint = words.find((w) => w?.startsWith("ws"));
  if (!endpoint) return die("usage: localsync repo add <ws://host:port>");
  const c = readConfig();
  if (c?.role === "host") die(`This machine is the host (${CONFIG}). Remove ${DIR} to start over.`);
  writeConfig({ role: "peer", endpoint });
  console.log(`Joined ${endpoint}. Folders arrive from the host once the daemon connects.`);
  console.log("If one lives elsewhere on this machine: localsync map <name> <path>");
  start();
}

const [cmd = "help", ...args] = process.argv.slice(2);
switch (cmd) {
  case "start":
    start();
    break;
  case "stop":
    await stop();
    break;
  case "restart": {
    const pid = daemonPid();
    // Keep the launch agent registered. Bootout is asynchronous and an immediate
    // bootstrap can fail with EIO while launchd is still unloading the old job.
    if (pid && process.platform === "darwin" && spawnSync("launchctl", ["kill", "SIGTERM", `gui/${uid()}/${LABEL}`]).status === 0) {
      for (let i = 0; i < 200; i++) {
        const next = daemonPid();
        if (next && next !== pid) { console.log(`Restarted (pid ${next})`); break; }
        if (i === 199) die("launchd did not restart the daemon within 20s; see localsync logs.");
        await Bun.sleep(100);
      }
    } else {
      await stop();
      start();
    }
    break;
  }
  case "status": {
    const c = readConfig();
    const pid = daemonPid();
    console.log(pid ? `Running (pid ${pid})` : "Not running");
    console.log(`Role     ${c?.role ?? "(not set up)"}`);
    console.log(`Endpoint ${c?.endpoint ?? "-"}`);
    console.log(`Folders  ${activeEntries().length} syncing here, ${readRegistry().size} total`);
    console.log(`Log      ${LOG}`);
    break;
  }
  case "logs":
    spawn("tail", ["-n", "50", "-f", LOG], { stdio: "inherit" });
    break;
  case "run":
    await daemon();
    break;
  case "add": {
    const i = args.indexOf("--as");
    const as = i >= 0 ? args.splice(i, 2)[1] : undefined;
    if (!args.length || (i >= 0 && !as)) die("usage: localsync add <path>... | localsync add <path> --as <name>");
    if (as && args.length > 1) die("--as names one folder; add the others separately.");
    for (const a of args) add(a, as);
    break;
  }
  case "rm":
    if (!args.length) die("usage: localsync rm <name|path>...");
    for (const a of args) rm(a);
    break;
  case "map":
    map(args[0], args[1]);
    break;
  case "ls": {
    const { reg, paths } = effective();
    const active = new Set(activeEntries(reg, paths).map((e) => e.name));
    for (const [name, def] of reg) {
      const rel = name in paths ? paths[name] : def;
      const how = rel === null ? "skipped here" : !active.has(name) ? "IGNORED: overlaps another folder" : name in paths ? "mapped here" : "";
      const missing = rel && !existsSync(join(HOME, rel)) ? "not here yet" : "";
      console.log([name.padEnd(24), rel ? `~/${rel}` : "-", [how, missing].filter(Boolean).join(", ")].join("  ").trimEnd());
    }
    break;
  }
  case "repo":
    if (args[0] === "add") repoAdd(...args.slice(1));
    else {
      requireSetup();
      const c = readConfig()!;
      if (c.role !== "host") die(`This machine joins ${c.endpoint}; run \`localsync repo\` on the host.`);
      console.log(`On the other machine run:\n  localsync repo add ${c.endpoint}`);
    }
    break;
  case "sync": {
    if (daemonPid()) die("The daemon is running and already syncing. See `localsync logs`.");
    const c = readConfig() ?? die("Not set up.");
    if (c.role === "host") die("The host syncs while its daemon runs: localsync start");
    await daemon(true);
    break;
  }
  default:
    console.log(`localsync — sync folders under ~ between machines over Tailscale

  localsync version            Git revision of this installation
  localsync update [--check]   Compare or fast-forward to the tracked Git branch
  localsync start              Start the daemon (first machine: becomes the host)
  localsync stop | restart     Stop / restart it (macOS: launchd, survives login)
  localsync status | logs      State, or follow the log
  localsync add <path> [--as <name>]   Sync a folder (inside ~) under a name
  localsync map <name> <path>  Keep that folder at a different path on this machine
  localsync map <name> --skip | --default   Don't sync it here / use the shared path
  localsync rm <name|path>...  Stop syncing (files stay where they are)
  localsync ls                 Folders, and where each lives on this machine
  localsync repo               Print the command to run on the other machine
  localsync repo add <endpoint>   Join a host and start syncing
  localsync sync               Sync once and exit (other machines, daemon stopped)
  localsync run                Run in the foreground

State lives in ${tilde(DIR)}. Overwritten local edits are backed up to ${tilde(BACKUP)}.
Env: LOCALSYNC_PORT (${PORT}), LOCALSYNC_DEBOUNCE_MS (${DEBOUNCE_MS}), LOCALSYNC_RESCAN_MS (${RESCAN_MS}), LOCALSYNC_DIR`);
}
