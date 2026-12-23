import { describe, expect, test } from "bun:test"
import { mkdirSync, mkdtempSync, rmSync, symlinkSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import {
  DELIVERY_PREDICATES,
  assertBrocaDelivery,
  authorizeModuleToolPath,
  gatherManifest,
  gatherRootsConcurrently,
  masonManifest,
  worktreePermissionCatalog,
  type BrocaDeliveryObservation,
} from "./driver"
import specimen from "./multi-root-specimen.json"

const WORKER_DELIVERY_PREDICATES = [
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
] as const

describe("Broca worker rig", () => {
  test("checks the worker-delivery predicates and stamps Broca", () => {
    expect(DELIVERY_PREDICATES).toEqual([...WORKER_DELIVERY_PREDICATES, "worker commit SHA is valid"])
    expect(assertBrocaDelivery({
      headSession: "head",
      workerSession: "worker",
      parentCheckout: "/repo",
      worktreePath: "/repo-worktrees/task",
      hasMasonMaterial: true,
      assemblyLedgered: true,
      durableResultCount: 1,
      hasDeliveryJson: true,
      commitSha: "a".repeat(40),
      commitReachable: true,
      workItemId: "wi_0123456789abcdef",
      parentCompletionWakeCount: 1,
    })).toEqual({ substrate: "broca" })
  })

  test("module edit and bash use the persona-seat permission catalog root", () => {
    const catalog = worktreePermissionCatalog("/worktrees/task")
    expect(authorizeModuleToolPath(catalog, "edit", "/worktrees/task/src/lib.rs")).toBe("/worktrees/task/src/lib.rs")
    expect(authorizeModuleToolPath(catalog, "bash", "/worktrees/task")).toBe("/worktrees/task")
    expect(() => authorizeModuleToolPath(catalog, "edit", "/repo/src/lib.rs")).toThrow("escapes the worktree root")
    expect(() => authorizeModuleToolPath(catalog, "bash", "/repo")).toThrow("escapes the worktree root")
  })

  test("refuses missing delivery JSON independently of a valid commit", () => {
    const observation: BrocaDeliveryObservation = {
      headSession: "head", workerSession: "worker", parentCheckout: "/repo", worktreePath: "/task",
      hasMasonMaterial: true, assemblyLedgered: true, durableResultCount: 1, hasDeliveryJson: false,
      commitSha: "a".repeat(40), commitReachable: true, workItemId: "work", parentCompletionWakeCount: 1,
    }
    expect(() => assertBrocaDelivery(observation)).toThrow("worker result contains the delivery JSON")
  })

  test("labels malformed commit SHAs rather than blaming delivery JSON", () => {
    expect(() => assertBrocaDelivery({
      headSession: "head", workerSession: "worker", parentCheckout: "/repo", worktreePath: "/task",
      hasMasonMaterial: true, assemblyLedgered: true, durableResultCount: 1, hasDeliveryJson: true,
      commitSha: "invalid", commitReachable: true, workItemId: "work", parentCompletionWakeCount: 1,
    })).toThrow("worker commit SHA is valid")
  })

  test("module authorization admits dot-dot names and refuses symlink escapes including missing leaves", () => {
    const base = mkdtempSync(join(tmpdir(), "broca-fence-"))
    try {
      const root = join(base, "root")
      const outside = join(base, "outside")
      mkdirSync(root)
      mkdirSync(outside)
      symlinkSync(outside, join(root, "escape"))
      const catalog = worktreePermissionCatalog(root)
      expect(authorizeModuleToolPath(catalog, "edit", join(root, "..notes"))).toEndWith("/root/..notes")
      expect(() => authorizeModuleToolPath(catalog, "edit", join(root, "escape"))).toThrow("escapes the worktree root")
      expect(() => authorizeModuleToolPath(catalog, "bash", join(root, "escape", "missing"))).toThrow("escapes the worktree root")
    } finally { rmSync(base, { recursive: true, force: true }) }
  })

  test("mason and gather manifests exclude AFT mutation tools", () => {
    const tools = ["read", "edit", "bash", "aft_search", "aft_edit", "aft_bash"]
    expect(masonManifest(tools)).not.toContain("aft_edit")
    expect(masonManifest(tools)).not.toContain("aft_bash")
    expect(gatherManifest(tools)).not.toContain("edit")
    expect(gatherManifest(tools)).not.toContain("bash")
    expect(gatherManifest(tools)).not.toContain("aft_edit")
    expect(gatherManifest(tools)).not.toContain("aft_bash")
  })

  test("a three-root request fans out concurrently into one package", async () => {
    const started = performance.now()
    const packageText = await gatherRootsConcurrently(specimen.request, specimen.roots, async (_request, root) => {
      await Bun.sleep(2_000)
      return `evidence from ${root}`
    })
    const elapsed = performance.now() - started
    expect(specimen.request).toBe("Compare how the parser, the renderer and the exporter report errors.")
    expect(packageText.match(/^## Root:/gm)).toHaveLength(3)
    expect(packageText).not.toContain("invalid_scope")
    expect(elapsed).toBeLessThan(4_000)
  }, 8_000)
})
