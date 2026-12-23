import { SubcClient } from "@cortexkit/subc-client"
import { Database } from "bun:sqlite"
import { realpathSync } from "node:fs"
import { basename, dirname, isAbsolute, relative, resolve, sep } from "node:path"
import { pathToFileURL } from "node:url"

export type LiveFolder = { kind: "head" | "worker"; id: string; folder: string; projectId: string | null }

type Row = { id: string; folder: string | null; projectId: string | null }

function readLiveFolders(storePath: string): LiveFolder[] {
  const url = pathToFileURL(resolve(storePath))
  url.searchParams.set("mode", "ro")
  // Bun's Linux SQLite build needs SQLITE_OPEN_URI explicitly. Keep the open
  // read-only in both the URI and the flags, and read SQLite's write-ahead log.
  const SQLITE_OPEN_READONLY = 0x01
  const SQLITE_OPEN_URI = 0x40
  const db = new Database(url.href, SQLITE_OPEN_READONLY | SQLITE_OPEN_URI)
  try {
    db.exec("PRAGMA busy_timeout=5000")
    return db.transaction(() => {
      const heads = db.query<Row, []>(`
        SELECT a.agent_id AS id, a.project_id AS projectId,
          coalesce(b.project_root, json_extract(a.residence_address_json, '$.project_root'),
            json_extract(p.roots_json, '$[0]')) AS folder
        FROM agent a LEFT JOIN agent_placement p USING (project_id)
        LEFT JOIN runner_head_binding b ON b.agent_id = a.agent_id
          AND b.harness = a.residence_harness
          AND b.native_session = json_extract(a.residence_address_json, '$.session')
        WHERE a.residence_state = 'live' AND a.terminal_reason IS NULL
          AND (a.role = 'head' OR (b.agent_id IS NOT NULL AND a.role IN ('assistant','workspace_head')))
          AND NOT EXISTS (SELECT 1 FROM entorhinal_residence r
            WHERE r.agent_id = a.agent_id AND r.status = 'held_elsewhere')
        ORDER BY a.agent_id`).all()
      const workers = db.query<Row, []>(`
        SELECT coalesce((SELECT e.work_item_id FROM work_item_executions e
            WHERE e.background_task_id = t.background_task_id ORDER BY e.created_at DESC, e.id DESC LIMIT 1),
          t.background_task_id) AS id,
          coalesce(json_extract(t.worktree_json, '$.executionBinding.projectId'), t.parent_project_id) AS projectId,
          coalesce(json_extract(t.worktree_json, '$.executionBinding.root'),
            json_extract(t.worktree_json, '$.repoRoot'), t.parent_directory) AS folder
        FROM manager_task t WHERE t.task_state IN ('running','starting') ORDER BY id`).all()
      const decode = (kind: LiveFolder["kind"], row: Row): LiveFolder => {
        if (typeof row.folder !== "string" || !isAbsolute(row.folder)) {
          throw new Error(`The live ${kind} ${row.id} has no folder recorded in prefrontal's store, so its folder approval can't be checked.`)
        }
        return { kind, id: row.id, folder: row.folder, projectId: row.projectId }
      }
      return [...heads.map(row => decode("head", row)), ...workers.map(row => decode("worker", row))]
    })()
  } finally {
    db.close()
  }
}

type RegistryRoot = { path: string; projectId: string; approved: boolean }

function object(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function canonical(path: string): string {
  try { return realpathSync(path) } catch { return resolve(path) }
}

function readRegistryRoots(reply: unknown): RegistryRoot[] {
  const invalid = () => new Error("Entorhinal's project listing could not be read, so folder approval can't be checked.")
  if (!object(reply) || !Array.isArray(reply.projects) || !Array.isArray(reply.workspaces)
    || !Number.isSafeInteger(reply.generation) || "error" in reply) throw invalid()
  const roots: RegistryRoot[] = []
  for (const project of reply.projects) {
    if (!object(project) || typeof project.implicit !== "boolean") throw invalid()
    if (project.implicit) continue
    if (typeof project.projectId !== "string" || !Array.isArray(project.roots)) throw invalid()
    if (project.roots.length === 0) continue
    if (!Array.isArray(project.rootRecords)) throw invalid()
    for (const root of project.roots) {
      if (typeof root !== "string" || !isAbsolute(root)) throw invalid()
      const record = project.rootRecords.find(record => object(record) && record.root === root)
      if (!object(record) || !object(record.approval) || typeof record.approval.state !== "string") throw invalid()
      const { approval, identity, incarnation, registrationEpoch } = record
      roots.push({
        path: canonical(root), projectId: project.projectId,
        approved: identity === "bound" && object(incarnation) && incarnation.kind === "token"
          && typeof incarnation.value === "string" && incarnation.value.length > 0
          && typeof registrationEpoch === "string" && registrationEpoch.length > 0
          && approval.state === "approved" && typeof approval.journalSeq === "number"
          && Number.isSafeInteger(approval.journalSeq) && approval.journalSeq >= 0,
      })
    }
  }
  return roots
}

function contains(parent: string, child: string): boolean {
  const tail = relative(parent, child)
  return tail !== ".." && !tail.startsWith(`..${sep}`) && !isAbsolute(tail)
}

function owner(folder: string, roots: RegistryRoot[]): RegistryRoot | undefined {
  const path = canonical(folder)
  const direct = roots.find(root => root.path === path)
  if (direct) return direct
  // Older worker rows may only have the path of a linked worktree or a
  // subdirectory. Resolve Git's common directory without changing the checkout.
  const git = Bun.spawnSync(["git", "-C", path, "rev-parse", "--path-format=absolute", "--git-common-dir"], {
    stdin: "ignore", stderr: "ignore",
  })
  if (!git.success) return undefined
  const common = git.stdout.toString().trim()
  if (!isAbsolute(common) || basename(common) !== ".git") return undefined
  const source = canonical(dirname(common))
  return roots.find(root => root.path === source && (contains(root.path, path) || !roots.some(nested => contains(nested.path, path))))
}

export async function unapprovedLiveFolders(storePath: string, enumerate: () => Promise<unknown>): Promise<LiveFolder[]> {
  const live = readLiveFolders(storePath)
  const roots = readRegistryRoots(await enumerate())
  return live.filter(row => {
    const root = owner(row.folder, roots)
    return !root?.approved || (row.projectId !== null && root.projectId !== row.projectId)
  })
}

async function main(): Promise<number> {
  const [store, connectionFile] = process.argv.slice(2)
  if (!store || !connectionFile) throw new Error("usage: bun script/check-folder-approval.ts <prefrontal store.db> <subc connection file>")
  const client = await SubcClient.connect({ connectionFile })
  try {
    const refused = await unapprovedLiveFolders(store, async () => {
      const reply = await client.call("entorhinal", "enumerate", {}, {
        timeoutMs: 10_000,
        // This bind identifies the existing caller of the Entorhinal registry only.
        identity: { project_root: process.cwd(), harness: "alfonso", session: "prefrontal" },
      })
      return object(reply) && "result" in reply ? reply.result : reply
    })
    if (!refused.length) return 0
    console.error("Placement held: these live agents and workers run in project folders that aren't approved, and the new build refuses their next start. Approve the folders with `ck projects approve <folder> ...` (one prompt for all of them), or set DEPLOY_ACCEPT_UNAPPROVED_FOLDERS=1 to place anyway.")
    for (const row of refused) console.error(`${row.kind} ${row.id}: ${JSON.stringify(row.folder)}`)
    return 10
  } finally {
    client.close()
  }
}

if (import.meta.main) {
  main().then(code => { process.exitCode = code }).catch(error => {
    console.error(`Placement held: folder approval could not be checked, and this can't be overridden. Fix the cause and run the deploy again. ${String(error)}`)
    process.exitCode = 1
  })
}
