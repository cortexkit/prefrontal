import { chmodSync, closeSync, mkdirSync, openSync, writeFileSync } from "node:fs"
import { dirname } from "node:path"

/** Create a private state directory, tightening an existing directory as well. */
export function ensurePrivateDirectorySync(path: string): void {
  mkdirSync(path, { recursive: true, mode: 0o700 })
  chmodSync(path, 0o700)
}

/** Ensure a state file exists with owner-only access without changing its contents. */
export function ensurePrivateFileSync(path: string): void {
  const fd = openSync(path, "a", 0o600)
  closeSync(fd)
  chmodSync(path, 0o600)
}

/** Write a state file below a private directory and enforce mode 0600. */
export function writePrivateFileSync(path: string, contents: string): void {
  ensurePrivateDirectorySync(dirname(path))
  const fd = openSync(path, "w", 0o600)
  try {
    writeFileSync(fd, contents)
  } finally {
    closeSync(fd)
  }
  chmodSync(path, 0o600)
}
