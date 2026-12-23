import { Database } from "bun:sqlite"
import { readFileSync } from "fs"
import { describe, expect, test } from "bun:test"
import {
  type CampaignAttemptView,
  renderCampaignHtml,
} from "../../export-campaign-html"
import {
  type AttemptedResolutionRecord,
  type LegPersonaIdentity,
  attemptedResolutionsFromError,
  loadCampaignPersonaIdentities,
} from "../../viewer/persona_identity"
import type { AttemptRow, CampaignData } from "../../model-run-data"

const pin = (overrides: Partial<LegPersonaIdentity> = {}): LegPersonaIdentity => ({
  source_revision_hash: "source-gather",
  top_tier: "project",
  context_hash: "context-gather",
  contract_hash: "contract-gather",
  rendered_digest: "rendered-gather",
  persona_kind: "role",
  role_id: "spec.gather",
  ...overrides,
})

const attempt = (attemptId: string, phase: string, round: number, errorJson: string | null = null): AttemptRow => {
  const role = phase === "gather" ? "spec.gather" : phase === "fanout" ? "spec.member" : "spec.aggregator"
  return {
    attempt_id: attemptId,
    consult_id: "ct_persona_export",
    consult_kind: "spec",
    phase,
    round,
    subject_key: phase === "merge" ? "spec-aggregator" : `member-${round}`,
    attempt_n: 1,
    replacement_n: 0,
    state: errorJson === null ? "replied" : "failed",
    session_id: null,
    model_key: "test/model",
    send_payload_json: JSON.stringify({ system: `system:${role}`, prompt: "prompt", tools: [] }),
    usage_json: null,
    error_json: errorJson,
    rejected_text: null,
    created_at: 1_700_000_000_000 + round,
    sent_at: null,
    settled_at: null,
  }
}

function campaign(attempts: AttemptRow[]): CampaignData {
  return {
    campaign: {
      consultId: "ct_persona_export",
      title: "Persona provenance",
      consultPhase: "merge",
      campaignPhase: "merge",
      createdAt: 1_700_000_000_000,
      updatedAt: 1_700_000_001_000,
      refiredFrom: null,
    },
    attempts,
    rounds: [],
    decisions: [],
    asks: [],
    predecessors: [],
    successors: [],
  }
}

function view(row: AttemptRow, persona: ReturnType<typeof loadCampaignPersonaIdentities> extends Map<string, infer T> ? T : never): CampaignAttemptView {
  return {
    row,
    usage: { input: 0, cachedInput: 0, cacheWrite: 0, output: 0, reasoning: 0 },
    reply: { reasoning: "none", output: "reply", absence: null },
    persona,
  }
}

const storeBaseline = readFileSync(
  new URL("../../../crates/prefrontal-core-store/migrations/000_baseline.sql", import.meta.url),
  "utf8",
)

function pinStore(pins: LegPersonaIdentity[]): Database {
  const db = new Database(":memory:")
  // The store library creates its migration ledger before loading the module baseline.
  db.exec(`CREATE TABLE cortexkit_schema_version (
    namespace TEXT NOT NULL, version INTEGER NOT NULL, applied_at_unix INTEGER NOT NULL,
    PRIMARY KEY (namespace, version)
  )`)
  db.exec(storeBaseline)
  const insert = db.query(`INSERT INTO campaign_role_pin (
    campaign_id, role_id, persona_kind, source_revision_hash, top_tier,
    context_hash, contract_hash, rendered_digest, bytes_utf8, pinned_at
  ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)`)
  for (const identity of pins) {
    insert.run(
      "ct_persona_export",
      identity.role_id,
      identity.persona_kind,
      identity.source_revision_hash,
      identity.top_tier,
      identity.context_hash,
      identity.contract_hash,
      identity.rendered_digest,
      `system:${identity.role_id}`,
      1_700_000_000_000,
    )
  }
  return db
}

describe("campaign persona provenance export", () => {
  test("joins every round to one stable identity per campaign role pin", () => {
    const identities = [
      pin(),
      pin({
        role_id: "spec.member",
        source_revision_hash: "source-member",
        context_hash: "context-member",
        contract_hash: "contract-member",
        rendered_digest: "rendered-member",
      }),
      pin({
        role_id: "spec.aggregator",
        source_revision_hash: "source-aggregator",
        context_hash: "context-aggregator",
        contract_hash: "contract-aggregator",
        rendered_digest: "rendered-aggregator",
      }),
    ]
    const rows = [
      attempt("gather", "gather", -1),
      attempt("member-r0", "fanout", 0),
      attempt("aggregator-r0", "merge", 0),
      attempt("member-r1", "fanout", 1),
      attempt("aggregator-r1", "merge", 1),
    ]
    const db = pinStore(identities)
    const joined = loadCampaignPersonaIdentities(db, "ct_persona_export", rows)
    db.close()

    expect(joined.get("gather")?.leg?.role_id).toBe("spec.gather")
    expect(joined.get("member-r0")?.leg).toEqual(joined.get("member-r1")?.leg)
    expect(joined.get("aggregator-r0")?.leg).toEqual(joined.get("aggregator-r1")?.leg)
    expect(joined.get("member-r0")?.leg).not.toEqual(joined.get("aggregator-r0")?.leg)

    const html = renderCampaignHtml(campaign(rows), rows.map((row) => view(row, joined.get(row.attempt_id)!)))
    expect(html.match(/source-member/g)).toHaveLength(2)
    expect(html.match(/source-aggregator/g)).toHaveLength(2)
  })

  test("context and contract changes independently distinguish exported leg identities", () => {
    const baseline = pin()
    const contextChanged = pin({ context_hash: "context-other" })
    const contractChanged = pin({ contract_hash: "contract-other" })
    expect(contextChanged).not.toEqual(baseline)
    expect(contractChanged).not.toEqual(baseline)

    const rows = [attempt("baseline", "gather", 0), attempt("context", "gather", 1), attempt("contract", "gather", 2)]
    const identities = [baseline, contextChanged, contractChanged]
    const html = renderCampaignHtml(campaign(rows), rows.map((row, index) => view(row, { leg: identities[index], attempted: [] })))
    expect(html.match(/data-persona-record="served_leg"/g)).toHaveLength(3)
    expect(html).toContain("context-other")
    expect(html).toContain("contract-other")
  })

  test("renders the persisted lowercase tier and full identity on each leg", () => {
    const row = attempt("aggregator-r0", "merge", 0)
    const db = pinStore([pin({
      role_id: "spec.aggregator",
      source_revision_hash: "new-source-after-edit",
      top_tier: "project",
      context_hash: "context-aggregator",
      contract_hash: "contract-aggregator",
      rendered_digest: "rendered-aggregator",
    })])
    const joined = loadCampaignPersonaIdentities(db, "ct_persona_export", [row])
    db.close()
    const html = renderCampaignHtml(campaign([row]), [view(row, joined.get(row.attempt_id)!)])

    expect(html).toContain("Served role material identity")
    expect(html).toContain("new-source-after-edit")
    expect(html).toContain("spec.aggregator")
    expect(html).toContain("project")
    expect(html).not.toContain(">Project<")
  })

  test("keeps attempted resolutions separate and renders null identity fields as absent", () => {
    const failure: AttemptedResolutionRecord = {
      role_id: "spec.gather",
      persona_kind: "role",
      resolution_scope: "base|project",
      failure_stage: "context_parse",
      source_revision_hash: "captured-source",
      top_tier: "project",
      context_hash: null,
      contract_hash: "contract-gather",
      rendered_digest: null,
    }
    const row = attempt("failed-gather", "gather", -1, JSON.stringify({ details: { attempted_resolution: failure } }))
    const db = pinStore([])
    const joined = loadCampaignPersonaIdentities(db, "ct_persona_export", [row])
    db.close()
    const html = renderCampaignHtml(campaign([row]), [view(row, joined.get(row.attempt_id)!)])

    expect(attemptedResolutionsFromError(row.error_json)).toEqual([failure])
    expect(html).toContain('data-persona-record="attempted_resolution"')
    expect(html).toContain("Attempted role resolution (not served)")
    expect(html).toContain("absent")
    expect(html).not.toContain('data-persona-record="served_leg"')
  })

  test("a retired seat spelling never resolves a role", () => {
    const row = attempt("legacy-seat", "merge", 0)
    row.send_payload_json = JSON.stringify({ system: "unrelated bytes", prompt: "prompt", tools: [] })
    const db = pinStore([pin({ role_id: "spec.aggregator" })])
    const joined = loadCampaignPersonaIdentities(db, "ct_persona_export", [row])
    db.close()

    expect(joined.get("legacy-seat")?.leg).toBeNull()
  })
})
