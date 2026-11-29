#!/usr/bin/env bun
// localsync: keep registered folders under ~ in sync between machines over
// Tailscale, using one pushwork repo (~/.localsync/store) as the shared copy.
//
//   machine A: localsync start; localsync add ~/x; localsync repo
//   machine B: localsync repo add <automerge-url> <ws-endpoint>
//              localsync map <name> ~/elsewhere   (only if B keeps it at another path)
//
// Each synced folder has a name. The shared registry maps name -> the path it
// had on the machine that added it; any machine can map a name to its own path.
//
// One cycle = export (files changed under ~ since the last cycle -> store)
// -> pushwork sync (store <-> peers) -> import (files pushwork changed -> ~).
// Cycles run on a debounced file watch and on a poll timer. The host machine
// also runs the Subduction server, bound to its tailnet address only.

import { spawn, spawnSync } from "node:child_process";
import {
  chmodSync, cpSync, truncateSync, existsSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync, readlinkSync,
  renameSync, rmdirSync, rmSync, statSync, symlinkSync, watch, writeFileSync, writeSync, type FSWatcher,
} from "node:fs";
import { connect } from "node:net";
import { homedir } from "node:os";
import { basename, dirname, join, relative, resolve } from "node:path";
import ignore, { type Ignore } from "ignore";
import { atomicJSON, hash, pendingName, revisionsName, type SingleIO } from './incremental.ts';
import { openResident } from "./resident.ts";
import { inspectRevisions } from './host-poll.ts';

const HOME = homedir();
const DIR = process.env.LOCALSYNC_DIR ?? join(HOME, ".localsync");
const STORE = join(DIR, "store"); // the pushwork repo
const FILES = join(STORE, "files"); // mirrored files, keyed by folder name
const REGISTRY = join(STORE, "registry"); // "name<TAB>default path" per line; synced
const PATHS = join(DIR, "paths.json"); // this machine's overrides: name -> path relative to ~, or null to skip
const OPS = join(DIR, "registry.ops"); // add/rm/map queued for the daemon (never write the store mid-sync)
const CONFIG = join(DIR, "config.json");
const BASELINE = join(DIR, "baseline.json");
const BACKUP = join(DIR, "backup");
const LOG = join(DIR, "localsync.log");
const PID = join(DIR, "localsync.pid");
const SERVER_DATA = join(DIR, "server");
const SERVER_KEY = join(DIR, "server.key");
const SUBDUCTION = process.env.PUSHWORK_BIN ?? join(HOME, ".local/bin/subduction");
const SUBDUCTION_RELEASE = "v0.22.0-nightly.2026-11-26";
const PORT = Number(process.env.LOCALSYNC_PORT ?? 18081);
const DEBOUNCE_MS = Number(process.env.LOCALSYNC_DEBOUNCE_MS ?? 2000);
// A cold sync loads the document history. Poll remote changes only after an idle interval.
const POLL_MS = Number(process.env.LOCALSYNC_POLL_MS ?? process.env.LOCALSYNC_RESIDENT_POLL_MS ?? 300000);
const PUSHWORK_TIMEOUT_MS = Number(process.env.LOCALSYNC_PUSHWORK_TIMEOUT_MS ?? 120000);
const LABEL = "dev.localsync";
const PLIST = join(HOME, "Library/LaunchAgents", `${LABEL}.plist`);
const SELF = import.meta.path;
const ROOT = dirname(SELF); // the checkout this file lives in
const LINK = ".localsync-link"; // pushwork follows symlinks, so a link is stored as a file holding its target
const TMP = ".localsync-tmp";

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

function readRegistry(): Registry {
  const reg: Registry = new Map();
  if (!existsSync(REGISTRY)) return reg;
  for (const line of readFileSync(REGISTRY, "utf8").split("\n")) {
    const [name, rel] = line.trim().split("\t");
    if (name && rel && !name.startsWith("#")) reg.set(name, rel);
  }
  return reg;
}

function writeRegistry(reg: Registry) {
  writeFileSync(REGISTRY, [...reg].map(([n, r]) => `${n}\t${r}\n`).join(""));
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

// CLI edits are queued as tab-separated op lines while the daemon runs,
// because pushwork would overwrite a registry file changed mid-sync:
//   + name rel   add      - name   remove
//   m name rel   map here s name   skip here   d name   back to default
function foldOps(reg: Registry, paths: PathMap, file = OPS) {
  const remapped = new Set<string>();
  if (existsSync(file)) {
    for (const line of readFileSync(file, "utf8").split("\n")) {
      const [op, name, rel] = line.split("\t");
      if (!name) continue;
      if (op === "+" && rel) reg.set(name, rel);
      else if (op === "-") reg.delete(name), delete paths[name];
      else if (op === "m" && rel) (paths[name] = rel), remapped.add(name);
      else if (op === "s") (paths[name] = null), remapped.add(name);
      else if (op === "d") delete paths[name], remapped.add(name);
    }
  }
  return { reg, paths, remapped };
}

// Registry and local paths as the CLI should see them, queued edits included.
const effective = () => foldOps(readRegistry(), readPaths());

const overlaps = (a: string, b: string) => a === b || a.startsWith(b + "/") || b.startsWith(a + "/");
const warned = new Set<string>();

// Folders that sync on this machine. Nested folders would copy the same files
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

// Daemon side: fold queued edits in between syncs. A folder whose local path
// changed starts over as "fresh" so the new location can't look like a mass
// deletion of the old one.
function applyOps() {
  if (!existsSync(OPS)) return;
  const taking = OPS + ".taking";
  renameSync(OPS, taking); // a concurrent CLI append lands in a fresh OPS file
  const { reg, paths, remapped } = foldOps(readRegistry(), readPaths(), taking);
  writeRegistry(reg);
  writePaths(paths);
  const base = loadBaseline();
  if (base && remapped.size) {
    for (const k of base.keys()) if (remapped.has(nameOf(k))) base.delete(k);
    writeFileSync(BASELINE, JSON.stringify(Object.fromEntries(base)));
  }
  rmSync(taking);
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
const nameOf = (key: string) => key.split("/")[0];
const under = (key: string, names: Set<string>) => names.has(nameOf(key));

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

// ---------- subduction server (host only) ----------

async function ensureSubduction() {
  if (!existsSync(SUBDUCTION)) {
    const asset = ({ "darwin:arm64": "macos-aarch64", "linux:x64": "linux-x86_64", "linux:arm64": "linux-aarch64" } as Record<string, string>)[
      `${process.platform}:${process.arch}`
    ];
    if (!asset) die(`No prebuilt subduction for ${process.platform}/${process.arch}.`);
    const url = `https://github.com/inkandswitch/subduction/releases/download/${SUBDUCTION_RELEASE}/subduction-${asset}-0.22.0`;
    log("downloading", url);
    const res = await fetch(url);
    if (!res.ok) die(`Download failed: ${res.status} ${url}`);
    mkdirSync(dirname(SUBDUCTION), { recursive: true });
    await Bun.write(SUBDUCTION, res);
    chmodSync(SUBDUCTION, 0o755);
    spawnSync("xattr", ["-d", "com.apple.quarantine", SUBDUCTION]);
  }
  if (!existsSync(SERVER_KEY)) {
    writeFileSync(SERVER_KEY, Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString("hex") + "\n", { mode: 0o600 });
  }
  mkdirSync(SERVER_DATA, { recursive: true });
}

function portOpen(host: string, port: number) {
  return new Promise<boolean>((res) => {
    const s = connect({ host, port, timeout: 500 }, () => (s.destroy(), res(true)));
    s.on("error", () => res(false)).on("timeout", () => (s.destroy(), res(false)));
  });
}

// Never use a peer-provided admin address. Inspection is local to our own server.
let inspectionPort = 0;
let checkpoint = ''; // in memory only; a daemon/server restart must re-confirm it
function localAdminPort() {
  try {
    const probe = Bun.listen({ hostname: '127.0.0.1', port: 0, socket: { data() {} } });
    const port = probe.port;
    probe.stop(true);
    return port;
  } catch { return 0; }
}

async function superviseServer(ip: string, dns: string) {
  await ensureSubduction();
  let backoff = 1000;
  let allowInspection = true;
  const startOne = async () => {
    // Our readiness check is "the port answers", so a stale server (or anything
    // else) on the port would pass it. Say so instead of looking healthy.
    const occupied = await portOpen(ip, PORT);
    const admin = allowInspection && !occupied ? localAdminPort() : 0;
    let ready = false;
    if (occupied) log(`port ${ip}:${PORT} is already in use by another process; not starting a second server`);
    const child = spawn(
      SUBDUCTION,
      ["server", "--key-file", SERVER_KEY, "--auth", "open", "--socket", `${ip}:${PORT}`, "--data-dir", SERVER_DATA, "--service-name", `${dns}:${PORT}`, ...(admin ? ['--admin-addr', `127.0.0.1:${admin}`] : [])],
      // Subduction logs every connection at info level: megabytes per hour.
      { stdio: "inherit", env: { ...process.env, NO_COLOR: "1", RUST_LOG: process.env.RUST_LOG ?? "warn" } },
    );
    const stop = () => child.kill();
    process.once("exit", stop);
    child.on("exit", (code) => {
      process.off("exit", stop);
      inspectionPort = 0;
      checkpoint = '';
      if (admin && !ready) allowInspection = false; // old binary or admin bind failure: still serve sync
      log(`subduction exited (${code}); restarting in ${backoff}ms`);
      setTimeout(startOne, backoff);
      backoff = Math.min(backoff * 2, 60000);
    });
    for (let i = 0; i < 40 && !(await portOpen(ip, PORT)); i++) await Bun.sleep(250);
    if (child.exitCode === null && await portOpen(ip, PORT)) {
      ready = true;
      inspectionPort = admin;
      backoff = 1000;
      log(`subduction listening on ws://${dns}:${PORT} (bound ${ip})`);
    }
  };
  await startOne();
}

// ---------- file engine ----------

// rel -> "F:<content hash>" or "L:<link target, ~-relative when inside ~>".
type Listing = Map<string, string>;

const skipName = (n: string) => n === ".git" || n === "node_modules" || n === ".DS_Store" || n === ".pushwork" || n.endsWith(".tmp") || n.includes(TMP);

// <folder>/.syncignore (gitignore syntax) keeps paths out of the sync. It is
// an ordinary synced file, so every machine applies the same rules. Rules are
// the union of the local and store copies: ignoring is the safe direction
// (an ignored path is never written, deleted or pushed), and a removed rule
// takes effect once both copies agree, one cycle later.
const IGNORE_FILE = ".syncignore";
let rules = new Map<string, Ignore>(); // folder name -> rules

function loadRules(entries: Entry[]) {
  rules = new Map();
  for (const e of entries) {
    const lines: string[] = [];
    for (const f of [join(HOME, e.rel, IGNORE_FILE), join(FILES, e.name, IGNORE_FILE)]) {
      try {
        lines.push(...readFileSync(f, "utf8").split(/\r?\n/));
      } catch {}
    }
    const pats = lines.map((l) => l.trim()).filter((l) => l && !l.startsWith("#"));
    if (pats.length) rules.set(e.name, ignore().add(pats));
  }
}

// key = "<name>/<path inside the folder>"; dir adds the trailing slash that "logs/" patterns need.
function ignored(key: string, dir = false) {
  const i = key.indexOf("/");
  const ig = i > 0 ? rules.get(key.slice(0, i)) : undefined;
  return !!ig && ig.ignores(key.slice(i + 1) + (dir ? "/" : ""));
}

// toKey maps a walked path to its key; returning undefined means "not inside a folder".
function walk(root: string, rel: string, out: Listing, kind: "home" | "store", toKey: (rel: string) => string, raw = false) {
  const p = rel ? join(root, rel) : root;
  if (rel && skipName(basename(rel))) return;
  const st = lstatSync(p, { throwIfNoEntry: false });
  if (!st) return;
  if (rel && !raw) {
    const k = toKey(kind === "store" && rel.endsWith(LINK) ? rel.slice(0, -LINK.length) : rel);
    if (ignored(k, st.isDirectory() && !st.isSymbolicLink())) return;
  }
  if (st.isSymbolicLink()) {
    if (kind === "home") out.set(rel, "L:" + tilde(readlinkSync(p)));
    return; // the store never holds real symlinks
  }
  if (st.isDirectory()) {
    for (const name of readdirSync(p)) walk(root, rel ? join(rel, name) : name, out, kind, toKey, raw);
  } else if (st.isFile()) {
    if (kind === "store" && rel.endsWith(LINK)) out.set(rel.slice(0, -LINK.length), "L:" + readFileSync(p, "utf8").trim());
    else out.set(rel, "F:" + Bun.hash(readFileSync(p)).toString(36));
  }
}

// Keys are "<name>/<path inside the folder>" (or just "<name>" for a single file).
function listHome(entries: Entry[]): Listing {
  const out: Listing = new Map();
  for (const e of entries) {
    const tmp: Listing = new Map();
    walk(HOME, e.rel, tmp, "home", (rel) => e.name + rel.slice(e.rel.length));
    for (const [rel, v] of tmp) out.set(e.name + rel.slice(e.rel.length), v);
  }
  return out;
}

// Key -> path relative to ~ on this machine (entries must contain the key's folder).
let current: Entry[] = [];
function homeRel(key: string) {
  const name = nameOf(key);
  const e = current.find((x) => x.name === name);
  if (!e) throw new Error(`no local path for ${name}`);
  return e.rel + key.slice(name.length);
}

// Everything in the store, or only the given folders. raw includes ignored paths.
function listStore(names?: Set<string>, raw = false): Listing {
  const out: Listing = new Map();
  walk(FILES, "", out, "store", (rel) => rel, raw);
  if (names) for (const k of out.keys()) if (!under(k, names)) out.delete(k);
  return out;
}

// True when a parent directory of rel under root is a symlink: never write or delete through it.
function throughLink(root: string, rel: string) {
  let p = root;
  const parts = rel.split("/").slice(0, -1);
  for (const part of parts) {
    p = join(p, part);
    const st = lstatSync(p, { throwIfNoEntry: false });
    if (!st) return false;
    if (st.isSymbolicLink()) return true;
  }
  return false;
}

function prune(root: string, from: string) {
  for (let d = dirname(from); d.startsWith(root + "/"); d = dirname(d)) {
    try {
      rmdirSync(d); // stops at the first non-empty directory
    } catch {
      break;
    }
  }
}

function atomicCopy(src: string, dst: string) {
  const data = readFileSync(src);
  // pushwork drops exec bits: keep the existing mode, else take the source's, plus +x for a shebang.
  let mode = (lstatSync(dst, { throwIfNoEntry: false })?.isFile() ? statSync(dst).mode : statSync(src).mode) & 0o777;
  if (data[0] === 0x23 && data[1] === 0x21) mode |= 0o111;
  mkdirSync(dirname(dst), { recursive: true });
  const tmp = `${dst}${TMP}-${process.pid}`;
  writeFileSync(tmp, data, { mode });
  chmodSync(tmp, mode);
  renameSync(tmp, dst); // readers never see a half-written file
}

function removePath(p: string) {
  const st = lstatSync(p, { throwIfNoEntry: false });
  if (st) rmSync(p, { recursive: st.isDirectory() && !st.isSymbolicLink(), force: true });
}

function toStore(rel: string, v: string) {
  const dst = join(FILES, rel);
  if (v.startsWith("L:")) {
    removePath(dst);
    mkdirSync(dirname(dst), { recursive: true });
    writeFileSync(dst + LINK, v.slice(2) + "\n");
  } else {
    removePath(dst + LINK);
    if (lstatSync(dst, { throwIfNoEntry: false })?.isDirectory()) removePath(dst);
    atomicCopy(join(HOME, homeRel(rel)), dst);
  }
}

function dropFromStore(rel: string) {
  for (const p of [join(FILES, rel), join(FILES, rel + LINK)]) {
    removePath(p);
    prune(FILES, p);
  }
}

function toHome(key: string, v: string) {
  const rel = homeRel(key);
  if (throughLink(HOME, rel)) return;
  const dst = join(HOME, rel);
  const cur = lstatSync(dst, { throwIfNoEntry: false });
  if (cur?.isDirectory() && !cur.isSymbolicLink()) removePath(dst);
  if (v.startsWith("L:")) {
    removePath(dst);
    mkdirSync(dirname(dst), { recursive: true });
    symlinkSync(untilde(v.slice(2)), dst);
  } else {
    if (cur?.isSymbolicLink()) removePath(dst);
    atomicCopy(join(FILES, key), dst);
  }
}

function dropFromHome(key: string) {
  const rel = homeRel(key);
  if (throughLink(HOME, rel)) return;
  const p = join(HOME, rel);
  removePath(p);
  prune(HOME, p);
}

let backupStamp = "";
function backup(key: string) {
  const rel = homeRel(key);
  const src = join(HOME, rel);
  if (!lstatSync(src, { throwIfNoEntry: false })) return;
  const dst = join(BACKUP, backupStamp, rel);
  mkdirSync(dirname(dst), { recursive: true });
  cpSync(src, dst, { verbatimSymlinks: true, recursive: true });
  log("backed up", tilde(src), "->", tilde(dst));
}

function loadBaseline(): Listing | undefined {
  try {
    return new Map(Object.entries(JSON.parse(readFileSync(BASELINE, "utf8"))));
  } catch {}
}

const summary = (xs: string[]) => `${xs.length}: ${xs.slice(0, 5).join(", ")}${xs.length > 5 ? ", …" : ""}`;

// A folder is "fresh" on this machine when the baseline knows none of its
// files: first run, just added, just remapped. For a fresh folder the store
// wins: only files the store lacks go out, differing local files are backed
// up and replaced, and nothing is deleted.
const baseNames = (base: Listing) => new Set([...base.keys()].map(nameOf));

// ~ -> store: what changed locally since the baseline.
function exportLocal(entries: Entry[], base: Listing): string[] {
  current = entries;
  loadRules(entries);
  const names = new Set(entries.map((e) => e.name));
  const known = baseNames(base);
  const local = listHome(entries);
  const store = entries.some((e) => !known.has(e.name)) ? listStore(names) : undefined;
  const changed: string[] = [];
  for (const [k, v] of local) {
    const push = known.has(nameOf(k)) ? base.get(k) !== v : !store?.has(k);
    if (push) (toStore(k, v), changed.push(k));
  }
  for (const k of base.keys()) if (under(k, names) && !local.has(k) && !ignored(k)) (dropFromStore(k), changed.push("-" + k));
  // Newly ignored files leave the store. Peers apply the same rules, so they
  // read this as "ignored", not "deleted", and keep their own copies.
  for (const k of listStore(names, true).keys()) if (ignored(k)) (dropFromStore(k), changed.push("~" + k));
  return changed;
}

// store -> ~: what pushwork changed, plus anything that differs in a fresh folder.
// A local file holding an unsynced edit is backed up before it's replaced.
function importRemote(entries: Entry[], before: Listing, after: Listing, base: Listing): string[] {
  current = entries;
  const known = baseNames(base);
  const local = listHome(entries);
  const changed: string[] = [];
  backupStamp = new Date().toISOString().replace(/[:.]/g, "-");
  for (const [k, v] of after) {
    if (local.get(k) === v) continue;
    if (known.has(nameOf(k)) && before.get(k) === v) continue;
    if (local.has(k) && local.get(k) !== before.get(k)) backup(k);
    toHome(k, v);
    changed.push(k);
  }
  for (const [k, v] of before) {
    if (after.has(k) || !local.has(k)) continue;
    if (local.get(k) !== v) backup(k);
    dropFromHome(k);
    changed.push("-" + k);
  }
  return changed;
}

// pushwork is a pinned dependency of this checkout (package.json), so a clone
// needs `bun install` and nothing global. It runs under this same Bun, so no
// Node.js is needed (its bin script says `#!/usr/bin/env node`). A pushwork
// on PATH is the fallback.
let pushworkCmd: string[] | undefined;
function pushworkBin(): string[] {
  if (pushworkCmd) return pushworkCmd;
  const local = join(ROOT, "node_modules/pushwork/dist/cli.js");
  if (existsSync(local)) return (pushworkCmd = [process.execPath, local]);
  const found = spawnSync("sh", ["-c", "command -v pushwork"], { encoding: "utf8" }).stdout.trim();
  if (found) return (pushworkCmd = [found]);
  return die(`pushwork is not installed. Run \`bun install\` in ${ROOT}.`);
}

function runPushwork(args: string[], cwd = STORE) {
  const [cmd, ...pre] = pushworkBin();
  // Bounded, so an unreachable server can't wedge the CLI.
  return spawnSync(cmd, [...pre, ...args], { cwd, encoding: "utf8", env: process.env, timeout: PUSHWORK_TIMEOUT_MS });
}

// The daemon's sync runs asynchronously: a sync takes seconds on a big store
// (pushwork loads every file's doc each run), and the event loop must keep
// collecting watch events and signals meanwhile.
function pushworkSync(): Promise<void> {
  const [cmd, ...pre] = pushworkBin();
  return new Promise((ok, fail) => {
    const child = spawn(cmd, [...pre, "--quiet", "sync"], { cwd: STORE, env: process.env });
    let out = "";
    child.stdout.on("data", (d) => (out += d));
    child.stderr.on("data", (d) => (out += d));
    const timer = setTimeout(() => child.kill("SIGKILL"), PUSHWORK_TIMEOUT_MS);
    child.on("error", (e) => (clearTimeout(timer), fail(e)));
    child.on("close", (code, signal) => {
      clearTimeout(timer);
      if (code === 0) ok();
      else fail(new Error(`pushwork sync failed (${signal === "SIGKILL" ? `timed out after ${PUSHWORK_TIMEOUT_MS}ms` : code}): ${out.trim().slice(-500)}`));
    });
  });
}

const journal = join(STORE, '.pushwork', pendingName);
const enrolled = join(STORE, '.pushwork', revisionsName);
let watchKey: string | undefined; // '*' means ambiguous: scan instead

function singleIO(base: Listing): SingleIO {
  function paths(key: string) {
    if (!current.some(e => e.name === nameOf(key)) || key.endsWith(LINK) || ignored(key) ||
        key.split('/').some(p => !p || p === '.' || p === '..' || p.includes('\0') || p === IGNORE_FILE || skipName(p))) return;
    const rel = homeRel(key);
    if (throughLink(HOME, rel) || throughLink(FILES, key)) return;
    const home = join(HOME, rel), store = join(FILES, key);
    if (lstatSync(home, { throwIfNoEntry: false })?.isFile() && lstatSync(store, { throwIfNoEntry: false })?.isFile()) return { home, store };
  }
  return {
    read(key) {
      const p = paths(key), baseline = base.get(key);
      if (p && baseline?.startsWith('F:')) return { input: readFileSync(p.home), base: baseline.slice(2), store: hash(readFileSync(p.store)) };
    },
    install(key, expected, result) {
      const p = paths(key);
      if (!p) throw Error('single-file destination changed; refusing write');
      const before = hash(readFileSync(p.home)), after = hash(result);
      if (before !== expected && before !== after) {
        backupStamp = new Date().toISOString().replace(/[:.]/g, '-');
        backup(key); // retain a new local edit made while this worker was exchanging revisions
      }
      const tmp = `${p.store}${TMP}-${process.pid}`;
      writeFileSync(tmp, result, { mode: statSync(p.store).mode & 0o777 });
      renameSync(tmp, p.store);
      if (before !== after) toHome(key, 'F:' + after);
      base.set(key, 'F:' + after);
      atomicJSON(BASELINE, Object.fromEntries(base));
    },
  };
}

let busy = false;
let pending: string | undefined;
let worker: ReturnType<typeof spawn> | undefined;
let syncMs = 0;
let pollTimer: ReturnType<typeof setTimeout> | undefined;
let daemonMode = false;

// launchd appends stdout/stderr to LOG forever; keep it bounded.
const LOG_MAX = 5 * 1024 * 1024;
function capLog() {
  try {
    if (daemonMode && statSync(LOG).size > LOG_MAX) {
      truncateSync(LOG, 0);
      log(`log truncated at ${LOG_MAX / 1024 / 1024}MB`);
    }
  } catch {}
}

function schedulePoll() {
  clearTimeout(pollTimer);
  pollTimer = setTimeout(() => cycle("poll"), POLL_MS);
}

// Include the store and control files: registry-only changes don't appear in the home listing.
function pollToken(digest: string, files: Listing) {
  const hash = new Bun.CryptoHasher('sha256').update(digest);
  hash.update(JSON.stringify([...files].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)));
  for (const path of [REGISTRY, PATHS, BASELINE, join(STORE, '.pushwork/config.json'), join(STORE, '.pushwork/localsync-disk.json')]) {
    hash.update(existsSync(path) ? JSON.stringify(readFileSync(path, 'utf8')) : 'null');
  }
  return hash.digest('hex');
}

async function cycle(reason: string) {
  if (busy) {
    if (!pending || reason !== "watch") pending = reason;
    return;
  }
  busy = true;
  try {
    if (daemonMode) {
      await runWorker(reason);
      const entries = activeEntries();
      loadRules(entries);
      rewatch(entries);
      return;
    }
    mkdirSync(FILES, { recursive: true });
    const inspect = inspectionPort ? () => inspectRevisions(SUBDUCTION, inspectionPort) : undefined;
    const hadOps = existsSync(OPS);
    if (existsSync(journal) || (reason === 'watch' && watchKey && watchKey !== '*' && !hadOps && existsSync(enrolled))) {
      current = activeEntries();
      loadRules(current);
      const baseline = loadBaseline() ?? new Map();
      const io = singleIO(baseline);
      const recovery = existsSync(journal);
      const file = watchKey && watchKey !== '*' ? io.read(watchKey) : undefined;
      if (!recovery && file && file.store === file.base && hash(file.input) === file.base) {
        if (checkpoint) process.send?.(checkpoint);
        return;
      }
      if (recovery || file) {
        const repo = await openResident({ root: STORE, pushworkDir: join(ROOT, 'node_modules/pushwork/dist') });
        try {
          const s = await repo.single(watchKey, io, inspect);
          if (s) {
            if (s.verified) process.send?.(pollToken(s.verified, baseline));
            log(`[${reason}] ${s.recovering ? 'recovered' : 'incremental'} ${s.key} (${s.handles} documents)`);
            if (!hadOps && (!recovery || reason === 'start' || reason === 'poll' || watchKey === s.key)) return;
          }
        } finally { await repo.close(); }
      }
    }
    applyOps();
    const base = loadBaseline() ?? new Map();
    const out = exportLocal(activeEntries(), base);
    // A watch event with nothing new (e.g. our own import) needs no network trip.
    if (reason === "watch" && !hadOps && out.length === 0) {
      if (checkpoint) process.send?.(checkpoint);
      return;
    }
    // Snapshot the whole store, then scope it with the registry as it is after
    // the sync, so a folder removed elsewhere is dropped from both sides of
    // the comparison instead of looking like a mass deletion.
    const rawBefore = listStore();
    if (reason === 'poll' && checkpoint && !hadOps && !out.length) {
      const revisions = inspect?.();
      if (revisions && pollToken(revisions.digest, rawBefore) === checkpoint) {
        process.send?.(checkpoint);
        log('[poll] unchanged; skipped document engine');
        return;
      }
    }
    let verified: string | undefined;
    const t0 = Date.now();
    if (reason === 'manual' && (!existsSync(enrolled) || hadOps || out.length !== 1)) await pushworkSync();
    else {
      const repo = await openResident({ root: STORE, pushworkDir: join(ROOT, "node_modules/pushwork/dist") });
      try {
        if (!hadOps && out.length <= 1 && (reason === 'poll' || out.length === 1) && existsSync(enrolled)) {
          const s = await repo.single(out[0], singleIO(base), inspect);
          if (s) {
            if (s.verified) process.send?.(pollToken(s.verified, base));
            log(`[${reason}] incremental ${s.key} (${s.handles} documents)`);
            return;
          }
        }
        const result = await repo.sync(inspect);
        verified = result.verified;
        if (!result.synced) log("server did not confirm the sync yet; will retry");
      } finally { await repo.close(); }
    }
    syncMs = Date.now() - t0;
    const entries = activeEntries();
    loadRules(entries); // the sync may have brought a new .syncignore
    const names = new Set(entries.map((e) => e.name));
    const before = new Map([...rawBefore].filter(([k]) => under(k, names) && !ignored(k)));
    const after = listStore(names);
    const inn = importRemote(entries, before, after, base);
    writeFileSync(BASELINE, JSON.stringify(Object.fromEntries(after)));
    if (verified) process.send?.(pollToken(verified, listStore()));
    if (out.length) log(`[${reason}] pushed ${summary(out)} (pushwork ${(syncMs / 1000).toFixed(1)}s)`);
    if (inn.length) log(`[${reason}] pulled ${summary(inn)}`);
  } catch (e) {
    if (!daemonMode) throw e;
    log(`[${reason}]`, (e as Error).message);
  } finally {
    busy = false;
    capLog();
    if (daemonMode && (!pollTimer || reason !== "watch")) schedulePoll();
    if (pending) {
      const next = pending;
      pending = undefined;
      queueMicrotask(() => cycle(next));
    }
  }
}

// ---------- watching ----------

const watchers = new Map<string, FSWatcher>();
let timer: ReturnType<typeof setTimeout> | undefined;

// The daemon never opens the document engine. Exiting the worker releases its WASM heap.
function runWorker(reason: string) {
  return new Promise<void>((ok, fail) => {
    const port = inspectionPort;
    const previous = checkpoint;
    checkpoint = ''; // crash/interrupt: never reuse the previous success
    let next = '';
    const key = reason === 'watch' ? watchKey : undefined;
    if (reason === 'watch') watchKey = undefined;
    const child = worker = spawn(process.execPath, [SELF, "_cycle", reason, String(port), previous, key || ''], {
      stdio: ["ignore", "inherit", "inherit", "ipc"],
    });
    child.on('message', (m) => { if (typeof m === 'string' && /^[a-f0-9]{64}$/.test(m)) next = m; });
    child.once("error", fail);
    child.once("close", (code, signal) => {
      worker = undefined;
      if (code === 0 && port && port === inspectionPort) checkpoint = next;
      if (code === 0) ok(); else fail(new Error(`sync worker exited (${signal ?? code})`));
    });
  });
}

function onChange() {
  clearTimeout(timer);
  timer = setTimeout(() => cycle("watch"), DEBOUNCE_MS);
}

// One watcher per registered path; a file is watched through its parent so
// atomic rename-writes still fire. exportLocal() decides what really changed.
function rewatch(entries: Entry[]) {
  const want = new Map(entries.map((e) => [join(HOME, e.rel), e.name]));
  for (const [p, w] of watchers) if (!want.has(p)) (w.close(), watchers.delete(p));
  for (const [p, folder] of want) {
    if (watchers.has(p) || !existsSync(p)) continue;
    const isDir = statSync(p).isDirectory();
    const only = isDir ? undefined : basename(p);
    try {
      const w = watch(isDir ? p : dirname(p), { recursive: isDir }, (_ev, name) => {
        if (only && name !== only) return;
        if (name && String(name).includes(TMP)) return; // our own temp files
        if (isDir && name && ignored(`${folder}/${name}`)) return; // e.g. a log that churns
        const key = isDir ? (name ? `${folder}/${name}` : '*') : folder;
        watchKey = watchKey && watchKey !== key ? '*' : key;
        onChange();
      });
      w.on("error", () => watchers.delete(p));
      watchers.set(p, w);
    } catch (e) {
      log("watch failed", tilde(p), (e as Error).message);
    }
  }
}

// ---------- daemon ----------

async function daemon() {
  const config = readConfig() ?? die("Not set up. Run `localsync start` (first machine) or `localsync repo add <url> <endpoint>`.");
  mkdirSync(DIR, { recursive: true });
  writeFileSync(PID, process.pid + "\n");
  const shutdown = () => { worker?.kill(); process.exit(0); };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
  process.on("SIGUSR1", () => { if (daemonMode) void cycle("registry"); }); // startup checks queued ops too
  process.on("exit", () => {
    try {
      if (readFileSync(PID, "utf8").trim() === String(process.pid)) rmSync(PID);
    } catch {}
  });

  process.env.PUSHWORK_SUBDUCTION_SERVER = config.endpoint;
  if (config.role === "host") await superviseServer(config.ip, config.dns);
  if (!existsSync(join(STORE, ".pushwork/config.json"))) die(`No pushwork store at ${STORE}.`);
  log(`localsync ${config.role}: ${config.endpoint}, ${activeEntries().length} folders, debounce ${DEBOUNCE_MS}ms, poll ${POLL_MS}ms`);

  const entries = activeEntries();
  loadRules(entries);
  rewatch(entries);
  daemonMode = true;
  if (!existsSync(journal) && !existsSync(OPS) && loadBaseline() && existsSync(join(STORE, ".pushwork/localsync-disk.json"))) {
    schedulePoll();
    log("watching; startup sync deferred until a change or the first poll");
  } else {
    await cycle("start");
  }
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

function pushwork(args: string[], cwd = STORE) {
  const r = runPushwork(args, cwd);
  if (r.status !== 0) die(`pushwork ${args.join(" ")} failed: ${`${r.stdout ?? ""}${r.stderr ?? ""}`.trim()}`);
  return r.stdout.trim();
}

// First `start` on a machine with no config makes it the host.
function setupHost() {
  const self = tailnetSelf() ?? die("Tailscale is not running here. To join another machine instead, use `localsync repo add <url> <endpoint>`.");
  const endpoint = `ws://${self.dns}:${PORT}`;
  mkdirSync(FILES, { recursive: true });
  if (!existsSync(REGISTRY)) writeRegistry(new Map());
  process.env.PUSHWORK_SUBDUCTION_SERVER = endpoint;
  if (!existsSync(join(STORE, ".pushwork/config.json"))) pushwork(["--quiet", "init"]); // works offline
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

// Daemon running: queue the edit and wake it. Otherwise apply it right away.
function edit(...fields: string[]) {
  mkdirSync(DIR, { recursive: true });
  writeFileSync(OPS, fields.join("\t") + "\n", { flag: "a" });
  const pid = daemonPid();
  if (pid) process.kill(pid, "SIGUSR1");
  else if (existsSync(join(STORE, ".pushwork/config.json"))) applyOps();
}

function requireStore() {
  if (!existsSync(join(STORE, ".pushwork/config.json"))) die("Not set up. Run `localsync start` or `localsync repo add <url> <endpoint>` first.");
}

// Local folders other than `except`, to refuse nested or overlapping paths.
function overlap(rel: string, except?: string) {
  const { reg, paths } = effective();
  return activeEntries(reg, paths).find((e) => e.name !== except && overlaps(e.rel, rel));
}

function add(input: string, as?: string) {
  requireStore();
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
  requireStore();
  const name = resolveName(input);
  edit("-", name);
  console.log(`Stopped syncing "${name}" (files stay on every machine)`);
}

function map(name?: string, target?: string) {
  requireStore();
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

function repoAdd(url?: string, endpoint?: string) {
  if (!url?.startsWith("automerge:") || !endpoint?.startsWith("ws")) return die("usage: localsync repo add <automerge:...> <ws://host:port>");
  if (readConfig()) die(`Already set up (${CONFIG}). Remove ${DIR} to start over.`);
  if (existsSync(STORE) && readdirSync(STORE).length) die(`${STORE} is not empty.`);
  process.env.PUSHWORK_SUBDUCTION_SERVER = endpoint;
  mkdirSync(DIR, { recursive: true });
  console.log("Cloning…");
  pushwork(["--quiet", "clone", url, STORE], DIR);
  writeConfig({ role: "peer", endpoint });
  console.log(`Joined. Folders: ${[...readRegistry()].map(([n, r]) => `${n} (~/${r})`).join(", ") || "(none yet)"}`);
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
  case "_cycle":
    if (!process.connected) die("Internal sync worker requires daemon IPC.");
    process.once("disconnect", () => process.exit(1));
    inspectionPort = Number(args[1]) || 0;
    checkpoint = args[2] || '';
    watchKey = args[3] || undefined;
    await cycle(args[0]);
    process.exit(0);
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
    if (args[0] === "add") repoAdd(args[1], args[2]);
    else {
      requireStore();
      const c = readConfig()!;
      console.log(`On the other machine run:\n  localsync repo add ${pushwork(["url"])} ${c.endpoint}`);
    }
    break;
  case "sync": {
    if (daemonPid()) die("The daemon is running and already syncing. See `localsync logs`.");
    requireStore();
    process.env.PUSHWORK_SUBDUCTION_SERVER = (readConfig() ?? die("Not set up.")).endpoint;
    await cycle("manual");
    process.exit(0);
  }
  default:
    console.log(`localsync — sync folders under ~ between machines over Tailscale (pushwork)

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
  localsync repo add <url> <endpoint>   Join a host and start syncing
  localsync sync               One cycle now (daemon stopped)
  localsync run                Run in the foreground

State lives in ${tilde(DIR)}. Overwritten local edits are backed up to ${tilde(BACKUP)}.
Env: LOCALSYNC_PORT (${PORT}), LOCALSYNC_DEBOUNCE_MS (${DEBOUNCE_MS}), LOCALSYNC_POLL_MS (${POLL_MS}), LOCALSYNC_DIR`);
}
