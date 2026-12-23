import { Database } from "bun:sqlite"
import { afterEach, expect, test } from "bun:test"
import { mkdirSync, mkdtempSync, rmSync } from "node:fs"
import { join } from "node:path"
import { unapprovedLiveFolders } from "./check-folder-approval"

const directories: string[] = []
afterEach(() => {
  for (const directory of directories.splice(0)) rmSync(directory, { recursive: true, force: true })
})

function fixture() {
  const scratch = process.env.ALFONSO_TEST_SCRATCH_ROOT
  if (!scratch) throw new Error("test setup must provide the shared scratch root")
  const dir = mkdtempSync(join(scratch, "folder-approval-"))
  directories.push(dir)
  const approved = join(dir, "approved")
  const unapproved = join(dir, "unapproved")
  mkdirSync(approved)
  mkdirSync(unapproved)
  const path = join(dir, "store #1.db")
  const db = new Database(path)
  db.exec(`PRAGMA journal_mode=WAL;
    CREATE TABLE agent(agent_id, role, project_id, residence_state, terminal_reason,
      residence_address_json, residence_harness);
    CREATE TABLE runner_head_binding(agent_id, native_session, harness, project_root);
    CREATE TABLE entorhinal_residence(agent_id, status);
    CREATE TABLE agent_placement(project_id, roots_json);
    CREATE TABLE manager_task(background_task_id, parent_directory, parent_project_id,
      task_state, worktree_json);
    CREATE TABLE work_item_executions(id, work_item_id, background_task_id, created_at);`)
  const record = (root: string, state: string, journalSeq: number | null) => ({
    root, identity: "bound", incarnation: { kind: "token", value: "a".repeat(64) },
    registrationEpoch: "epoch", approval: { state, journalSeq },
  })
  const enumerate = async () => ({ generation: 1, workspaces: [], projects: [{
    projectId: "project", roots: [approved, unapproved], implicit: false,
    rootRecords: [record(approved, "approved", 1), record(unapproved, "unapproved", null)],
  }] })
  return { dir, path, approved, unapproved, db, enumerate }
}

test("passes an empty live fleet", async () => {
  const { db, path, enumerate } = fixture()
  try {
    expect(await unapprovedLiveFolders(path, enumerate)).toEqual([])
  } finally { db.close() }
})

test("lists the live head and worker in unapproved folders, including uncheckpointed WAL rows", async () => {
  const { db, path, approved, unapproved, enumerate } = fixture()
  try {
    db.query("INSERT INTO agent VALUES ('head-live','head','project','live',NULL,?,'broca')")
      .run(JSON.stringify({ session: "head-session", project_root: approved }))
    db.query("INSERT INTO runner_head_binding VALUES ('head-live','head-session','broca',?)")
      .run(unapproved)
    db.query("INSERT INTO agent VALUES ('head-gone','head','project','live','deleted',?,'pi')")
      .run(JSON.stringify({ project_root: unapproved }))
    db.query("INSERT INTO manager_task VALUES ('bg_active',?,'project','running',?)")
      .run(approved, JSON.stringify({ repoRoot: unapproved }))
    db.query("INSERT INTO work_item_executions VALUES ('execution','wi_active','bg_active',1)").run()
    db.query("INSERT INTO manager_task VALUES ('bg_approved',?,'project','running',NULL)").run(approved)
    db.query("INSERT INTO manager_task VALUES ('bg_done',?,'project','done',NULL)").run(unapproved)
    expect(await unapprovedLiveFolders(path, enumerate)).toEqual([
      { kind: "head", id: "head-live", folder: unapproved, projectId: "project" },
      { kind: "worker", id: "wi_active", folder: unapproved, projectId: "project" },
    ])
  } finally { db.close() }
})

test("unreadable store or registry cannot pass", async () => {
  const { db, path, dir, enumerate } = fixture()
  try {
    await expect(unapprovedLiveFolders(join(dir, "absent.db"), enumerate)).rejects.toThrow()
    await expect(unapprovedLiveFolders(path, async () => { throw new Error("registry offline") }))
      .rejects.toThrow("registry offline")
    await expect(unapprovedLiveFolders(path, async () => ({ error: "not permitted" }))).rejects.toThrow()
  } finally { db.close() }
})
