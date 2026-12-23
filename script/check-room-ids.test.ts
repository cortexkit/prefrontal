import { Database } from "bun:sqlite"
import { afterEach, expect, test } from "bun:test"
import { mkdtempSync, rmSync } from "node:fs"
import { join } from "node:path"

const dirs: string[] = []
afterEach(() => {
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true })
})

function scratch(): string {
  const root = process.env.ALFONSO_TEST_SCRATCH_ROOT
  if (!root) throw new Error("test setup must provide the shared scratch root")
  const dir = mkdtempSync(join(root, "room-ids-"))
  dirs.push(dir)
  return dir
}

function run(...args: string[]) {
  const { exitCode, stdout, stderr } = Bun.spawnSync([
    process.execPath, "run", join(import.meta.dir, "check-room-ids.ts"), ...args,
  ])
  return { exitCode, stdout: stdout.toString(), stderr: stderr.toString() }
}

test("lists channel and meeting IDs in order, including rows in the WAL", () => {
  const path = join(scratch(), "store #1?.db")
  using db = new Database(path)
  db.exec(`PRAGMA journal_mode=WAL;
    CREATE TABLE rooms (room_id TEXT PRIMARY KEY, mode TEXT NOT NULL);
    INSERT INTO rooms VALUES ('z', 'channel'), ('x', 'board'), ('a', 'meeting');`)

  const result = run(path)
  expect(result.exitCode).toBe(0)
  expect(JSON.parse(result.stdout)).toEqual([
    { id: "a", kind: "meeting" }, { id: "z", kind: "channel" },
  ])
})

test("reports every shared ID, even when its kind differs between lists", async () => {
  const dir = scratch()
  const left = join(dir, "left.json")
  const right = join(dir, "right.json")
  await Bun.write(left, JSON.stringify([
    { id: "z", kind: "meeting" }, { id: "left", kind: "channel" }, { id: "a", kind: "meeting" },
  ]))
  await Bun.write(right, JSON.stringify([
    { id: "a", kind: "channel" }, { id: "z", kind: "meeting" }, { id: "right", kind: "meeting" },
  ]))

  const result = run(left, right)
  expect(result.exitCode).toBe(1)
  expect(result.stderr).toContain('["a","z"]')

  await Bun.write(right, '[{"id":"right","kind":"meeting"}]')
  expect(run(left, right).exitCode).toBe(0)
  await Bun.write(right, '[{"id":"right"}]')
  expect(run(left, right).exitCode).toBe(2)
})

test("refuses a missing store without creating it", async () => {
  const absent = join(scratch(), "absent.db")
  expect(run(absent).exitCode).toBe(2)
  expect(await Bun.file(absent).exists()).toBe(false)
})
