// Shared evidence readers for model-run audit scripts. The database preserves the
// frozen send payload and provider usage; the session's runner supplies reply text.
import { prefrontalDataDirectory } from "./lib/prefrontal-identity"
import { createRunnerTranscriptSource, type TranscriptPart, type TranscriptTurn } from "./lib/runner-transcript"
import { homedir } from "os"
import { join } from "path"
import { Database } from "bun:sqlite"

export type UsageBreakdown = {
  input: number
  cachedInput: number
  cacheWrite: number
  output: number
  reasoning: number
}

export type AttemptRow = {
  attempt_id: string
  consult_id: string
  consult_kind: string
  phase: string
  round: number
  subject_key: string
  attempt_n: number
  replacement_n: number
  state: string
  session_id: string | null
  model_key: string | null
  send_payload_json: string
  usage_json: string | null
  error_json: string | null
  rejected_text: string | null
  created_at: number
  sent_at: number | null
  settled_at: number | null
}

export type SendPayload = {
  system: string | null
  prompt: string
  model: Record<string, unknown> | null
  generation: Record<string, unknown>
  tools: unknown[]
  raw: string
}

export type { TranscriptPart, TranscriptTurn } from "./lib/runner-transcript"
export type TranscriptReader = (sessionId: string) => Promise<TranscriptTurn[] | null>

export type ReplyText = {
  reasoning: string
  output: string
  absence: string | null
}

export type CampaignRecord = {
  consultId: string
  title: string
  consultPhase: string
  campaignPhase: string | null
  createdAt: number
  updatedAt: number
  refiredFrom: string | null
}

export type SpecRoundRecord = {
  round: number
  findingCounts: Record<string, unknown>
  validation: Record<string, unknown>
  aggregator: Record<string, unknown>
  createdAt: number
}

export type SpecDecisionRecord = {
  round: number
  seq: number
  kind: string
  verdict: string | null
  trigger: string | null
  payloadText: string
  actor: string
  createdAt: number
}

export type ClarifyAskRecord = {
  requestId: string
  question: string
  answer: string | null
  askedAt: number
  answeredAt: number | null
}

export type CampaignData = {
  campaign: CampaignRecord
  attempts: AttemptRow[]
  rounds: SpecRoundRecord[]
  decisions: SpecDecisionRecord[]
  asks: ClarifyAskRecord[]
  predecessors: string[]
  successors: string[]
}

const EMPTY_USAGE: UsageBreakdown = {
  input: 0,
  cachedInput: 0,
  cacheWrite: 0,
  output: 0,
  reasoning: 0,
}

function asRecord(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {}
}

function asNumber(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0
}

export function parseJson(value: string | null | undefined): unknown {
  try {
    return JSON.parse(value ?? "{}")
  } catch {
    return {}
  }
}

/** Parse all reported token classes while treating an absent provider field as zero. */
export function usageFromJson(value: string | null): UsageBreakdown {
  const usage = asRecord(parseJson(value))
  return {
    input: asNumber(usage.input_tokens ?? usage.input),
    cachedInput: asNumber(usage.cached_input_tokens ?? usage.cachedInput ?? usage.cached_input),
    cacheWrite: asNumber(usage.cache_write_tokens ?? usage.cacheWrite ?? usage.cache_write),
    output: asNumber(usage.output_tokens ?? usage.output),
    reasoning: asNumber(usage.reasoning_tokens ?? usage.reasoning),
  }
}

export function totalUsage(usage: UsageBreakdown): number {
  return usage.input + usage.cachedInput + usage.cacheWrite + usage.output + usage.reasoning
}

/** Read the frozen send payload without dropping an unparseable payload. */
export function payloadFromAttempt(row: AttemptRow): SendPayload {
  const value = asRecord(parseJson(row.send_payload_json))
  const model = asRecord(value.model)
  const generation = asRecord(value.generation)
  return {
    system: typeof value.system === "string" ? value.system : null,
    prompt: typeof value.prompt === "string" ? value.prompt : row.send_payload_json,
    model: Object.keys(model).length > 0 ? model : null,
    generation,
    tools: Array.isArray(value.tools) ? value.tools : [],
    raw: row.send_payload_json,
  }
}

export function modelLabel(row: AttemptRow): { key: string; variant: string | null; short: string } {
  const model = payloadFromAttempt(row).model ?? {}
  const provider = typeof model.provider === "string" ? model.provider : ""
  const name = typeof model.model === "string" ? model.model : row.model_key ?? "unknown model"
  const key = provider ? `${provider}/${name}` : row.model_key ?? name
  const variant = typeof model.variant === "string" && model.variant.length > 0 ? model.variant : null
  return { key, variant, short: name.split("/").at(-1) ?? name }
}

export function formatUtc(time: number | null): string {
  return time === null || !Number.isFinite(time) ? "—" : new Date(time).toISOString()
}

/**
 * Read the transcript once per session. A null result means the transport could
 * not read that session, not that the model returned an empty answer.
 */
export function createRunnerTranscriptReader(source = createRunnerTranscriptSource()): TranscriptReader {
  const cache = new Map<string, Promise<TranscriptTurn[] | null>>()
  return (sessionId) => {
    let read = cache.get(sessionId)
    if (!read) {
      read = source.readAll(sessionId).catch(() => null)
      cache.set(sessionId, read)
    }
    return read
  }
}

function textPart(part: TranscriptPart): string | null {
  const kind = String(part.type ?? part.kind ?? "text").toLowerCase()
  if (kind.includes("tool") || kind.includes("reason") || kind.includes("think")) return null
  if (typeof part.text === "string") return part.text
  if (typeof part.content === "string") return part.content
  return null
}

function reasoningPart(part: TranscriptPart): string | null {
  const kind = String(part.type ?? part.kind ?? "").toLowerCase()
  if (!kind.includes("reason") && !kind.includes("think")) return null
  return typeof part.text === "string" ? part.text : typeof part.content === "string" ? part.content : null
}

function transcriptAbsence(row: AttemptRow, detail: string): ReplyText {
  return {
    reasoning: detail,
    output: detail,
    absence: detail,
  }
}

/**
 * Match an attempt to its assistant turn in shared continuation sessions, using
 * the durable attempt order just as the per-run extractor does.
 */
export async function replyForAttempt(
  row: AttemptRow,
  _campaignAttempts: readonly AttemptRow[],
  transcriptFor: TranscriptReader,
): Promise<ReplyText> {
  if (!row.session_id) return transcriptAbsence(row, "Transcript unavailable: attempt session absent (non-Broca path or never launched).")

  const turns = await transcriptFor(row.session_id)
  if (turns === null) return transcriptAbsence(row, `Transcript unreadable for session ${row.session_id}.`)

  const assistantTurns = turns.filter((turn) => turn.role === "assistant")
  if (assistantTurns.length === 0) return transcriptAbsence(row, "Transcript read successfully, but no assistant turn is recorded for this attempt.")

  // A session can contain many agentic turns. The durable final answer is the
  // final assistant text, never an earlier tool-call argument or tool result.
  const assistantParts = assistantTurns.flatMap((turn) => turn.parts ?? [])
  const reasoning = assistantParts.map(reasoningPart).filter((text): text is string => text !== null)
  const output = assistantParts.map(textPart).filter((text): text is string => text !== null).at(-1)

  return {
    reasoning: reasoning.length > 0 ? reasoning.join("\n\n") : "No separate reasoning part was recorded for this session.",
    output: output ?? "No assistant text part was recorded for this session.",
    absence: null,
  }
}

export function openAuditStore(path = join(prefrontalDataDirectory(homedir()), "store.db")): Database {
  return new Database(path, { readonly: true })
}

const ATTEMPT_PAYLOAD_SQL = "COALESCE((SELECT b.send_payload_json FROM llm_attempt_body b WHERE b.attempt_id = llm_attempt.attempt_id), '')"

/** Read the durable attempt shape used by both per-model and per-campaign audits. */
export function loadAttemptsForModel(db: Database, modelFilter: string, sinceMs: number): AttemptRow[] {
  return db
    .query(
      `SELECT attempt_id, consult_id, consult_kind, phase, round, subject_key, attempt_n,
              replacement_n, state, session_id, model_key, ${ATTEMPT_PAYLOAD_SQL} AS send_payload_json, usage_json,
              error_json, rejected_text, created_at, sent_at, settled_at
       FROM llm_attempt
       WHERE model_key LIKE '%' || ?1 || '%' AND created_at > ?2
       ORDER BY created_at, attempt_id`,
    )
    .all(modelFilter, sinceMs) as AttemptRow[]
}

function resolveCampaignId(db: Database, input: string): string {
  const matches = db
    .query(
      `SELECT consult_id
       FROM consult
       WHERE consult_kind = 'spec'
         AND (consult_id = ?1 OR consult_id LIKE '%' || ?1)
         AND EXISTS (SELECT 1 FROM campaign WHERE campaign_id = consult_id)
       ORDER BY consult_id`,
    )
    .all(input) as Array<{ consult_id: string }>
  if (matches.length === 0) throw new Error(`No spec campaign matches --consult ${input}.`)
  if (matches.length > 1) throw new Error(`--consult ${input} is ambiguous: ${matches.map((match) => match.consult_id).join(", ")}`)
  return matches[0].consult_id
}

function titleFromPrompt(promptJson: string, draftPath: string | null): string {
  const prompt = asRecord(parseJson(promptJson))
  for (const field of ["title", "draftTitle", "prompt"]) {
    if (typeof prompt[field] === "string" && prompt[field].trim()) return prompt[field].trim().split("\n")[0]
  }
  return draftPath ? `draft: ${draftPath}` : "Untitled spec campaign"
}

function promptLineageIds(promptJson: string): string[] {
  const value = asRecord(parseJson(promptJson))
  const ids = new Set<string>()
  const add = (candidate: unknown) => {
    if (typeof candidate === "string" && candidate.startsWith("ct_")) ids.add(candidate)
  }
  add(value.refiredFrom)
  add(value.refired_from)
  const lineage = value.spec_refire_lineage ?? value.specRefireLineage
  if (Array.isArray(lineage)) for (const item of lineage) add(item)
  else if (lineage && typeof lineage === "object") {
    const lineageRecord = lineage as Record<string, unknown>
    for (const field of ["refired_from", "refiredFrom", "predecessors", "sources"]) {
      const candidate = lineageRecord[field]
      if (Array.isArray(candidate)) for (const item of candidate) add(item)
      else add(candidate)
    }
  }
  return [...ids]
}

function readPredecessors(db: Database, campaignId: string, promptJson: string, directRefiredFrom: string | null): string[] {
  const result: string[] = []
  const visited = new Set<string>([campaignId])
  let current: string | null = directRefiredFrom ?? promptLineageIds(promptJson)[0] ?? null
  while (current && !visited.has(current)) {
    result.unshift(current)
    visited.add(current)
    const row = db.query("SELECT refired_from FROM campaign WHERE campaign_id = ?1").get(current) as { refired_from?: string | null } | null
    current = row?.refired_from ?? null
  }
  return result
}

function readSuccessors(db: Database, campaignId: string): string[] {
  const result: string[] = []
  const queue = [campaignId]
  const visited = new Set(queue)
  while (queue.length > 0) {
    const parent = queue.shift()!
    const children = db
      .query("SELECT campaign_id FROM campaign WHERE refired_from = ?1 ORDER BY created_at, campaign_id")
      .all(parent) as Array<{ campaign_id: string }>
    for (const child of children) {
      if (visited.has(child.campaign_id)) continue
      visited.add(child.campaign_id)
      result.push(child.campaign_id)
      queue.push(child.campaign_id)
    }
  }
  return result
}

/** Load one campaign's durable audit records. Transcript I/O stays separate and asynchronous. */
export function loadCampaignData(db: Database, consultInput: string): CampaignData {
  const consultId = resolveCampaignId(db, consultInput)
  const row = db
    .query(
      `SELECT c.consult_id, c.prompt_json, c.phase AS consult_phase, c.created_at, c.updated_at,
              campaign.phase AS campaign_phase, campaign.spec_draft_path, campaign.refired_from
       FROM consult AS c
       JOIN campaign ON campaign.campaign_id = c.consult_id
       WHERE c.consult_id = ?1`,
    )
    .get(consultId) as {
    consult_id: string
    prompt_json: string
    consult_phase: string
    created_at: number
    updated_at: number
    campaign_phase: string | null
    spec_draft_path: string | null
    refired_from: string | null
  }
  if (!row) throw new Error(`Spec campaign ${consultId} disappeared while loading.`)

  const attempts = db
    .query(
      `SELECT attempt_id, consult_id, consult_kind, phase, round, subject_key, attempt_n,
              replacement_n, state, session_id, model_key, ${ATTEMPT_PAYLOAD_SQL} AS send_payload_json, usage_json,
              error_json, rejected_text, created_at, sent_at, settled_at
       FROM llm_attempt
       WHERE consult_id = ?1
       ORDER BY created_at, attempt_id`,
    )
    .all(consultId) as AttemptRow[]

  const rounds = db
    .query(
      `SELECT round, finding_counts_json, validation_json, aggregator_json, created_at
       FROM spec_round WHERE campaign_id = ?1 ORDER BY round`,
    )
    .all(consultId)
    .map((round) => {
      const value = round as Record<string, unknown>
      return {
        round: Number(value.round),
        findingCounts: asRecord(typeof value.finding_counts_json === "string" ? parseJson(value.finding_counts_json) : {}),
        validation: asRecord(typeof value.validation_json === "string" ? parseJson(value.validation_json) : {}),
        aggregator: asRecord(typeof value.aggregator_json === "string" ? parseJson(value.aggregator_json) : {}),
        createdAt: asNumber(value.created_at),
      }
    })

  const decisions = db
    .query(
      `SELECT round_index, seq, kind, verdict, trigger, payload_text, actor, created_at_ms
       FROM spec_decision WHERE campaign_id = ?1 ORDER BY round_index, seq`,
    )
    .all(consultId)
    .map((decision) => {
      const value = decision as Record<string, unknown>
      return {
        round: Number(value.round_index),
        seq: Number(value.seq),
        kind: String(value.kind),
        verdict: typeof value.verdict === "string" ? value.verdict : null,
        trigger: typeof value.trigger === "string" ? value.trigger : null,
        payloadText: String(value.payload_text ?? ""),
        actor: String(value.actor ?? ""),
        createdAt: asNumber(value.created_at_ms),
      }
    })

  const asks = db
    .query(
      `SELECT request_id, question, answer, asked_at, answered_at
       FROM ask_requests WHERE asker_session_id = ?1 ORDER BY asked_at, request_id`,
    )
    .all(consultId)
    .map((ask) => {
      const value = ask as Record<string, unknown>
      return {
        requestId: String(value.request_id),
        question: String(value.question),
        answer: typeof value.answer === "string" ? value.answer : null,
        askedAt: asNumber(value.asked_at),
        answeredAt: typeof value.answered_at === "number" ? value.answered_at : null,
      }
    })

  return {
    campaign: {
      consultId: row.consult_id,
      title: titleFromPrompt(row.prompt_json, row.spec_draft_path),
      consultPhase: row.consult_phase,
      campaignPhase: row.campaign_phase,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      refiredFrom: row.refired_from,
    },
    attempts,
    rounds,
    decisions,
    asks,
    predecessors: readPredecessors(db, row.consult_id, row.prompt_json, row.refired_from),
    successors: readSuccessors(db, row.consult_id),
  }
}

export const zeroUsage = (): UsageBreakdown => ({ ...EMPTY_USAGE })
