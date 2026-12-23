import { describe, expect, spyOn, test } from "bun:test"
import { mkdirSync, realpathSync } from "node:fs"
import { tmpdir } from "node:os"
import { basename, dirname, join, resolve, sep } from "node:path"

const scratchRoot = process.env.ALFONSO_TEST_SCRATCH_ROOT!
const initialWorkingDirectory = process.cwd()
const initialHome = process.env.HOME
const initialUserProfile = process.env.USERPROFILE
const addedVariable = `ALFONSO_TEST_SETUP_ADDED_${process.pid}`
const restoreProbe = { value: () => "original" }
let changedPreviousTest = false

test("the preload creates a per-process root under the temporary directory", () => {
  expect(scratchRoot).toBeDefined()
  expect(dirname(scratchRoot)).toBe(resolve(tmpdir()))
  expect(basename(scratchRoot)).toStartWith("alfonso-test-")
})

test.each([
  "HOME",
  "USERPROFILE",
  "XDG_CONFIG_HOME",
  "XDG_DATA_HOME",
  "XDG_CACHE_HOME",
  "XDG_STATE_HOME",
  "GIT_CONFIG_GLOBAL",
])("%s resolves inside the test scratch root", (key) => {
  const value = process.env[key]
  expect(value).toBeDefined()
  expect(resolve(value!)).toStartWith(`${scratchRoot}${sep}`)
})

// These tests run in declaration order so the second observes the preload's
// cleanup, not a reset performed by this file's own hooks.
describe("per-test restoration", () => {
  test("a test can change environment, working directory and mocks", () => {
    expect(process.env[addedVariable]).toBeUndefined()
    const changedDirectory = join(scratchRoot, "changed-working-directory")
    mkdirSync(changedDirectory)
    process.env[addedVariable] = "changed"
    process.env.HOME = join(scratchRoot, "changed-home")
    delete process.env.USERPROFILE
    process.chdir(changedDirectory)
    spyOn(restoreProbe, "value").mockReturnValue("changed")
    changedPreviousTest = true

    // macOS reports the temporary directory through its /private symlink target.
    expect(process.cwd()).toBe(realpathSync(changedDirectory))
    expect(restoreProbe.value()).toBe("changed")
  })

  test("the next test sees the original environment, working directory and mocks", () => {
    expect(changedPreviousTest).toBe(true)
    expect(process.env[addedVariable]).toBeUndefined()
    expect(process.env.HOME).toBe(initialHome)
    expect(process.env.USERPROFILE).toBe(initialUserProfile)
    expect(process.cwd()).toBe(initialWorkingDirectory)
    expect(restoreProbe.value()).toBe("original")
  })
})
