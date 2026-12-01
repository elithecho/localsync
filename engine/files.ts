// File-level primitives shared by the hub and every machine: content values,
// hashing without loading big files into memory, and atomic writes.
//
// A value describes one path: "F:<hash>" regular file, "X:<hash>" executable
// file, "L:<target>" symlink (target ~-relative when inside ~), "D" absent.
import { createReadStream, promises as fs, lstatSync, readlinkSync, type Stats } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';

export type Value = string;
export const ABSENT = 'D';
export const TMP = '.localsync-tmp';
export const TEXT_MAX = 1 << 20; // text files up to this size keep a merge base

const HOME = homedir();
export const tilde = (p: string) => (p === HOME ? '~' : p.startsWith(HOME + '/') ? '~/' + p.slice(HOME.length + 1) : p);
export const untilde = (p: string) => (p === '~' ? HOME : p.startsWith('~/') ? join(HOME, p.slice(2)) : p);

export const isContent = (v: Value | undefined): v is string => !!v && (v[0] === 'F' || v[0] === 'X');
export const hashOf = (v: Value) => v.slice(2);
export const contentValue = (hash: string, exec: boolean) => (exec ? 'X:' : 'F:') + hash;

const SMALL = 1 << 20;
export function hashBytes(bytes: Uint8Array) {
  return new Bun.CryptoHasher('sha256').update(bytes).digest('hex').slice(0, 32);
}

// Streams anything over 1 MiB, so hashing a large binary doesn't hold it in memory.
export async function hashFile(path: string, size: number): Promise<string> {
  if (size <= SMALL) return hashBytes(await fs.readFile(path));
  const h = new Bun.CryptoHasher('sha256');
  for await (const chunk of createReadStream(path, { highWaterMark: 1 << 20 })) h.update(chunk as Buffer);
  return h.digest('hex').slice(0, 32);
}

export const statKey = (st: Stats) => `${st.size}:${st.mtimeMs}:${st.ctimeMs}:${st.ino}`;

export function linkValue(path: string) {
  return 'L:' + tilde(readlinkSync(path));
}

// Undefined for anything unreadable (missing, a file where a directory should be, no permission).
export function lstat(path: string) {
  try { return lstatSync(path, { throwIfNoEntry: false }); } catch { return undefined; }
}

// True when a parent directory of rel under root is a symlink: never write or delete through it.
export function throughLink(root: string, rel: string) {
  let p = root;
  for (const part of rel.split('/').slice(0, -1)) {
    p = join(p, part);
    const st = lstat(p);
    if (!st) return false;
    if (st.isSymbolicLink()) return true;
  }
  return false;
}

export function tempPath(dst: string) {
  return `${dst}${TMP}-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
}

// The executable bit follows the value; other mode bits stay as they are locally.
export function modeFor(dst: string, exec: boolean) {
  const st = lstat(dst);
  let mode = st?.isFile() ? st.mode & 0o777 : 0o644;
  if (exec) mode |= (mode & 0o444) >> 2; // +x wherever readable
  else mode &= ~0o111;
  return mode;
}

export async function prune(root: string, from: string) {
  for (let d = dirname(from); d.startsWith(root + '/'); d = dirname(d)) {
    try { await fs.rmdir(d); } catch { return; } // stops at the first non-empty directory
  }
}

export function isText(bytes: Uint8Array) {
  if (bytes.length > TEXT_MAX || bytes.includes(0)) return false;
  try { new TextDecoder('utf-8', { fatal: true }).decode(bytes); return true; } catch { return false; }
}

// Always skipped. A folder's .syncignore can re-include one with "!name/".
export const DEFAULT_IGNORES = [
  '.git', 'node_modules/', '.DS_Store', '*.tmp', `*${TMP}*`,
  '.venv/', 'venv/', '__pycache__/', '*.pyc', '.pytest_cache/', '.mypy_cache/', '.ruff_cache/', '.tox/',
  '.next/', '.turbo/', '.parcel-cache/', '.gradle/',
];
