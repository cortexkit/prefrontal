export type PersonaKind = "agent" | "role"

export type LegPersonaIdentity = {
  source_revision_hash: string
  top_tier: string
  context_hash: string
  contract_hash: string
  rendered_digest: string
  persona_kind: PersonaKind
  role_id: string
}

export type AttemptedResolutionRecord = {
  role_id: string
  persona_kind: PersonaKind
  resolution_scope: string
  failure_stage: "transport_unavailable" | "context_parse" | "base_render"
  source_revision_hash: string | null
  top_tier: string | null
  context_hash: string | null
  contract_hash: string | null
  rendered_digest: string | null
}

export type AttemptPersonaIdentity = {
  leg: LegPersonaIdentity | null
  attempted: AttemptedResolutionRecord[]
}

type CampaignAttempt = {
  attempt_id: string
  send_payload_json: string
  error_json: string | null
}

type CampaignPinMaterial = {
  identity: LegPersonaIdentity
  bytes_utf8: string
}

type QueryableDatabase = {
  query(sql: string): {
    all(...parameters: unknown[]): unknown[]
  }
}

const ROLE_TOP_TIERS = new Set(["base", "global", "workspace", "project"])
const FAILURE_STAGES = new Set(["transport_unavailable", "context_parse", "base_render"])
const OPTIONAL_IDENTITY_FIELDS = [
  "source_revision_hash",
  "top_tier",
  "context_hash",
  "contract_hash",
  "rendered_digest",
] as const

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null
}

function requiredString(row: Record<string, unknown>, field: string): string {
  const value = row[field]
  if (typeof value !== "string" || value.length === 0) {
    throw new Error(`campaign persona identity field ${field} must be a non-empty string`)
  }
  return value
}

function personaKind(row: Record<string, unknown>): PersonaKind {
  const value = requiredString(row, "persona_kind")
  if (value !== "agent" && value !== "role") {
    throw new Error(`campaign persona identity has unknown persona_kind ${value}`)
  }
  return value
}

function legIdentity(value: unknown): LegPersonaIdentity {
  const row = record(value)
  if (row === null) throw new Error("campaign role pin must be an object")
  const topTier = requiredString(row, "top_tier")
  if (!ROLE_TOP_TIERS.has(topTier)) {
    throw new Error(`campaign role pin has unknown role top_tier ${topTier}`)
  }
  const contractHash = row.contract_hash
  if (typeof contractHash !== "string") {
    throw new Error("campaign persona identity field contract_hash must be a string")
  }
  return {
    source_revision_hash: requiredString(row, "source_revision_hash"),
    top_tier: topTier,
    context_hash: requiredString(row, "context_hash"),
    contract_hash: contractHash,
    rendered_digest: requiredString(row, "rendered_digest"),
    persona_kind: personaKind(row),
    role_id: requiredString(row, "role_id"),
  }
}

function attemptedResolution(value: unknown): AttemptedResolutionRecord | null {
  const row = record(value)
  if (row === null) return null
  const failureStage = row.failure_stage
  if (typeof failureStage !== "string" || !FAILURE_STAGES.has(failureStage)) return null

  const optional = Object.fromEntries(OPTIONAL_IDENTITY_FIELDS.map((field) => {
    const item = row[field]
    if (item !== null && (typeof item !== "string" || item.length === 0)) {
      throw new Error(`attempted resolution field ${field} must be a produced value or null`)
    }
    return [field, item]
  })) as Record<(typeof OPTIONAL_IDENTITY_FIELDS)[number], string | null>

  return {
    role_id: requiredString(row, "role_id"),
    persona_kind: personaKind(row),
    resolution_scope: requiredString(row, "resolution_scope"),
    failure_stage: failureStage as AttemptedResolutionRecord["failure_stage"],
    source_revision_hash: optional.source_revision_hash,
    top_tier: optional.top_tier,
    context_hash: optional.context_hash,
    contract_hash: optional.contract_hash,
    rendered_digest: optional.rendered_digest,
  }
}

function collectAttemptedResolutions(value: unknown, found: AttemptedResolutionRecord[]): void {
  const row = record(value)
  if (row === null) {
    if (Array.isArray(value)) for (const item of value) collectAttemptedResolutions(item, found)
    return
  }
  if ("attempted_resolution" in row) {
    const attempted = attemptedResolution(row.attempted_resolution)
    if (attempted !== null) found.push(attempted)
  }
  for (const item of Object.values(row)) collectAttemptedResolutions(item, found)
}

export function attemptedResolutionsFromError(errorJson: string | null): AttemptedResolutionRecord[] {
  if (errorJson === null) return []
  try {
    const found: AttemptedResolutionRecord[] = []
    collectAttemptedResolutions(JSON.parse(errorJson), found)
    return found
  } catch (error) {
    if (error instanceof SyntaxError) return []
    throw error
  }
}

function campaignPinMaterial(value: unknown): CampaignPinMaterial {
  const row = record(value)
  if (row === null) throw new Error("campaign role pin must be an object")
  return {
    identity: legIdentity(row),
    bytes_utf8: requiredString(row, "bytes_utf8"),
  }
}

function systemPrompt(sendPayloadJson: string): string | null {
  try {
    const payload = record(JSON.parse(sendPayloadJson))
    return payload !== null && typeof payload.system === "string" ? payload.system : null
  } catch {
    return null
  }
}

function identityForAttempt(attempt: CampaignAttempt, pins: readonly CampaignPinMaterial[]): LegPersonaIdentity | null {
  const system = systemPrompt(attempt.send_payload_json)
  if (system === null) return null
  const matches = pins.filter((pin) => pin.bytes_utf8 === system)
  if (matches.length > 1) {
    throw new Error(`campaign attempt ${attempt.attempt_id} matches more than one pinned role`)
  }
  return matches[0]?.identity ?? null
}

/** Join campaign attempts to the durable campaign pin map written by role resolution. */
export function loadCampaignPersonaIdentities(
  db: QueryableDatabase,
  campaignId: string,
  attempts: readonly CampaignAttempt[],
): Map<string, AttemptPersonaIdentity> {
  const pins = db.query(
    `SELECT role_id, persona_kind, source_revision_hash, top_tier, context_hash,
            contract_hash, rendered_digest, bytes_utf8
     FROM campaign_role_pin
     WHERE campaign_id = ?1
     ORDER BY role_id`,
  ).all(campaignId).map(campaignPinMaterial)

  return new Map(attempts.map((attempt) => {
    return [attempt.attempt_id, {
      leg: identityForAttempt(attempt, pins),
      attempted: attemptedResolutionsFromError(attempt.error_json),
    }]
  }))
}
