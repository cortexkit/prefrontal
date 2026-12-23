import { afterAll, afterEach, beforeEach, mock } from "bun:test"
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs"
import { homedir, tmpdir } from "node:os"
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path"

// ── HARD USER-PATH ISOLATION (must run before any project module loads) ──
// Config, data, cache and state lookup fall back through the XDG homes to HOME.
// Keep every default in one per-process root so tests cannot read or modify the
// operator's config or data.
const TEST_SCRATCH_PARENT = resolve(tmpdir())
const TEST_SCRATCH_PREFIX = "alfonso-test-"
const TEST_SCRATCH_ROOT = mkdtempSync(join(TEST_SCRATCH_PARENT, TEST_SCRATCH_PREFIX))

// Remove the whole per-process root once the run is over, so repeated runs do
// not pile up directories in the system temp dir. The path is the constant
// captured above, not the environment variable a test could rewrite, and it is
// checked again before deleting: only a directory this process made with
// mkdtempSync directly under the temp dir may ever be removed.
function removeTestScratchRoot(): void {
  const isOwnScratchRoot = dirname(TEST_SCRATCH_ROOT) === TEST_SCRATCH_PARENT
    && basename(TEST_SCRATCH_ROOT).startsWith(TEST_SCRATCH_PREFIX)
    && basename(TEST_SCRATCH_ROOT).length > TEST_SCRATCH_PREFIX.length
  if (!isOwnScratchRoot) {
    console.error(`[test-setup] refusing to remove unexpected scratch root ${TEST_SCRATCH_ROOT}`)
    return
  }
  try {
    rmSync(TEST_SCRATCH_ROOT, { recursive: true, force: true })
  } catch (error) {
    console.error(`[test-setup] could not remove scratch root ${TEST_SCRATCH_ROOT}: ${String(error)}`)
  }
}
// `bun test` can finish without emitting the process "exit" event (seen with
// Bun 1.4), so the
// run-wide afterAll below (a hook in a preload file runs once, after every test
// file) is the main cleanup. The "exit" listener covers a test that ends the
// process early with process.exit().
process.once("exit", removeTestScratchRoot)

const TEST_HOME = join(TEST_SCRATCH_ROOT, "home")
const TEST_CONFIG_HOME = join(TEST_SCRATCH_ROOT, "config")
const TEST_DATA_HOME = join(TEST_SCRATCH_ROOT, "data")
const TEST_CACHE_HOME = join(TEST_SCRATCH_ROOT, "cache")
const TEST_STATE_HOME = join(TEST_SCRATCH_ROOT, "state")
const REAL_HOME = homedir()
process.env.ALFONSO_TEST_SCRATCH_ROOT = TEST_SCRATCH_ROOT
// Rust's installed toolchains are read-only build tools, not user config. Keep
// them reachable after HOME is fenced so tests that invoke cargo still work.
process.env.RUSTUP_HOME = process.env.RUSTUP_HOME ?? join(REAL_HOME, ".rustup")
process.env.CARGO_HOME = process.env.CARGO_HOME ?? join(REAL_HOME, ".cargo")
process.env.HOME = TEST_HOME
process.env.USERPROFILE = TEST_HOME
process.env.XDG_CONFIG_HOME = TEST_CONFIG_HOME
process.env.XDG_DATA_HOME = TEST_DATA_HOME
process.env.XDG_CACHE_HOME = TEST_CACHE_HOME
process.env.XDG_STATE_HOME = TEST_STATE_HOME

// Linux runners can mount the checkout under a different uid. Trust only this
// checkout for Git reads, in a throwaway config rather than the operator's file.
const TEST_GIT_CONFIG = join(TEST_SCRATCH_ROOT, "gitconfig")
writeFileSync(TEST_GIT_CONFIG, `[safe]\n\tdirectory = ${JSON.stringify(realpathSync(import.meta.dir))}\n`)
process.env.GIT_CONFIG_GLOBAL = TEST_GIT_CONFIG

// Check containment before any project module can load and look up user data.
for (const key of ["HOME", "USERPROFILE", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "GIT_CONFIG_GLOBAL"]) {
  const value = process.env[key]
  const pathFromScratch = value === undefined ? ".." : relative(TEST_SCRATCH_ROOT, resolve(value))
  if (pathFromScratch === ".." || pathFromScratch.startsWith(`..${sep}`) || isAbsolute(pathFromScratch)) {
    throw new Error(`[test-setup] DATA ISOLATION FAILED: ${key} resolved outside the test scratch root. Tests must never touch the real data home.`)
  }
}

afterAll(removeTestScratchRoot)

// Capture the suite's setup, not the environment that launched Bun.
let resetProcess: () => void
beforeEach(() => {
  const directory = process.cwd()
  const saved = new Map(Object.entries(process.env))
  resetProcess = () => {
    for (const name of new Set([...saved.keys(), ...Object.keys(process.env)])) {
      const original = saved.get(name)
      if (original === undefined) delete process.env[name]
      else if (process.env[name] !== original) process.env[name] = original
    }
    if (directory !== process.cwd()) process.chdir(directory)
  }
})

afterEach(() => {
  mock.restore()
  resetProcess()
})
