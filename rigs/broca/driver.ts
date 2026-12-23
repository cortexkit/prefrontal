import { existsSync, lstatSync, realpathSync } from "node:fs"
import { basename, dirname, isAbsolute, relative, resolve, sep } from "node:path"

export const DELIVERY_PREDICATES = [
  "worker session differs from the head",
  "worker has a worktree path",
  "worker path differs from the parent checkout",
  "worker's first fixture stream contains Mason role material",
  "Mason role assembly is ledgered for the worker session",
  "worker has exactly one durable result",
  "worker result contains the delivery JSON",
  "worker commit is reachable on its branch",
  "worker has a work item id",
  "one parent completion wake",
  "worker commit SHA is valid",
] as const

export type BrocaDeliveryObservation = {
  headSession: string
  workerSession: string
  parentCheckout: string
  worktreePath: string
  hasMasonMaterial: boolean
  assemblyLedgered: boolean
  durableResultCount: number
  hasDeliveryJson: boolean
  commitSha: string
  commitReachable: boolean
  workItemId: string
  parentCompletionWakeCount: number
}

export function assertBrocaDelivery(observation: BrocaDeliveryObservation): { substrate: "broca" } {
  if (observation.workerSession === observation.headSession) throw new Error(DELIVERY_PREDICATES[0])
  if (!observation.worktreePath) throw new Error(DELIVERY_PREDICATES[1])
  if (observation.worktreePath === observation.parentCheckout) throw new Error(DELIVERY_PREDICATES[2])
  if (!observation.hasMasonMaterial) throw new Error(DELIVERY_PREDICATES[3])
  if (!observation.assemblyLedgered) throw new Error(DELIVERY_PREDICATES[4])
  if (observation.durableResultCount !== 1) throw new Error(DELIVERY_PREDICATES[5])
  if (!observation.hasDeliveryJson) throw new Error(DELIVERY_PREDICATES[6])
  if (!/^[a-f0-9]{40}$/.test(observation.commitSha)) throw new Error(DELIVERY_PREDICATES[10])
  if (!observation.commitReachable) throw new Error(DELIVERY_PREDICATES[7])
  if (!observation.workItemId) throw new Error(DELIVERY_PREDICATES[8])
  if (observation.parentCompletionWakeCount !== 1) throw new Error(DELIVERY_PREDICATES[9])
  return { substrate: "broca" }
}

export type PersonaSeatPermissionCatalog = {
  edit: { roots: string[] }
  bash: { roots: string[] }
}

export function worktreePermissionCatalog(worktreeRoot: string): PersonaSeatPermissionCatalog {
  const root = resolve(worktreeRoot)
  return { edit: { roots: [root] }, bash: { roots: [root] } }
}

export function authorizeModuleToolPath(
  catalog: PersonaSeatPermissionCatalog,
  tool: keyof PersonaSeatPermissionCatalog,
  candidate: string,
): string {
  const path = canonicalPath(candidate)
  if (!catalog[tool].roots.some((root) => isWithin(canonicalPath(root), path))) {
    throw new Error(`${tool} path escapes the worktree root: ${candidate}`)
  }
  return path
}

// Resolve symlinks; a path that doesn't exist yet resolves through its nearest
// existing ancestor, so a missing file under a symlinked directory is judged by
// where that directory really points. A dangling symlink can't be judged, so it
// is refused.
function canonicalPath(path: string): string {
  let existing = resolve(path)
  const missing: string[] = []
  while (!existsSync(existing)) {
    let isLink = false
    try {
      isLink = lstatSync(existing).isSymbolicLink()
    } catch {}
    if (isLink) throw new Error(`dangling symlink can't be checked against the worktree root: ${existing}`)
    const parent = dirname(existing)
    if (parent === existing) break
    missing.unshift(basename(existing))
    existing = parent
  }
  return resolve(realpathSync(existing), ...missing)
}

function isWithin(root: string, path: string): boolean {
  const rel = relative(root, path)
  return rel === "" || (!isAbsolute(rel) && rel.split(sep)[0] !== "..")
}

export function masonManifest(moduleTools: string[]): string[] {
  return moduleTools.filter((tool) => tool !== "aft_edit" && tool !== "aft_bash")
}

export function gatherManifest(moduleTools: string[]): string[] {
  return moduleTools.filter((tool) => !["edit", "bash", "aft_edit", "aft_bash"].includes(tool))
}

export async function gatherRootsConcurrently(
  request: string,
  roots: string[],
  gather: (request: string, root: string) => Promise<string>,
): Promise<string> {
  const sections = await Promise.all(roots.map(async (root) => `## Root: ${root}\n${await gather(request, root)}`))
  return sections.join("\n\n")
}
