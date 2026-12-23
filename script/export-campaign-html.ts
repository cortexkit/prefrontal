// Export one spec campaign's frozen prompts and recorded replies as a portable audit page.
// Read full tool results from the session's runner; the apps use a compact transcript projection.
// All model-controlled text is escaped before it reaches HTML; audit prompts intentionally
// contain markup-like strings and must never become browser markup.
import { mkdirSync, writeFileSync } from "fs"
import { dirname, join } from "path"
import {
  type AttemptRow,
  type CampaignData,
  type ReplyText,
  type TranscriptPart,
  type TranscriptTurn,
  type UsageBreakdown,
  createRunnerTranscriptReader,
  formatUtc,
  loadCampaignData,
  modelLabel,
  openAuditStore,
  payloadFromAttempt,
  replyForAttempt,
  totalUsage,
  usageFromJson,
  zeroUsage,
} from "./model-run-data"
import {
  type AttemptPersonaIdentity,
  type AttemptedResolutionRecord,
  type LegPersonaIdentity,
  loadCampaignPersonaIdentities,
} from "./viewer/persona_identity"

export type CampaignAttemptView = {
  row: AttemptRow
  usage: UsageBreakdown
  reply: ReplyText
  // Undefined is a one-shot leg; null means a recorded session could not be read.
  sessionTranscript?: TranscriptTurn[] | null
  persona?: AttemptPersonaIdentity
}

export type ModelUsageSummary = {
  model: string
  variant: string | null
  attempts: number
  usage: UsageBreakdown
  total: number
}

const TOKEN_COLUMNS: Array<[keyof UsageBreakdown, string]> = [
  ["input", "Input"],
  ["cachedInput", "Cached input"],
  ["cacheWrite", "Cache write"],
  ["output", "Output"],
  ["reasoning", "Reasoning"],
]

function arg(name: string): string | undefined {
  const at = process.argv.indexOf(`--${name}`)
  return at > 0 ? process.argv[at + 1] : undefined
}

/** Escape text for both ordinary elements and inert template content. */
export function escapeHtml(text: string): string {
  return text
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;")
}

function bytes(text: string): number {
  return Buffer.byteLength(text, "utf8")
}

function estimatedTokens(text: string): number {
  // Prompts are stored as text, not independently tokenized by section. Label the
  // intentionally conservative byte-derived figure as an estimate instead of implying provider precision.
  return Math.ceil(bytes(text) / 4)
}

function countLabel(text: string, reportedTokens?: number): string {
  const tokenLabel = reportedTokens === undefined ? `~${estimatedTokens(text).toLocaleString()} tokens estimated` : `${reportedTokens.toLocaleString()} reported tokens`
  return `${bytes(text).toLocaleString()} bytes · ${tokenLabel}`
}

function durationSeconds(row: AttemptRow): string {
  if (row.sent_at === null || row.settled_at === null) return "—"
  return `${((row.settled_at - row.sent_at) / 1_000).toFixed(2)} s`
}

function totalDuration(start: number, end: number): string {
  const seconds = Math.max(0, end - start) / 1_000
  if (seconds < 60) return `${seconds.toFixed(1)} s`
  return `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`
}

function stateClass(state: string, rejectedText: string | null): string {
  return rejectedText !== null || /failed|dead|rejected|cancel|superseded/i.test(state) ? "bad" : "ok"
}

function jsonText(value: unknown): string {
  return JSON.stringify(value, null, 2)
}

function metric(value: number): string {
  return value.toLocaleString()
}

export function summarizeUsageByModel(attempts: readonly CampaignAttemptView[]): ModelUsageSummary[] {
  const byModel = new Map<string, ModelUsageSummary>()
  for (const attempt of attempts) {
    const label = modelLabel(attempt.row)
    const id = `${label.key}\u0000${label.variant ?? ""}`
    const current = byModel.get(id) ?? {
      model: label.key,
      variant: label.variant,
      attempts: 0,
      usage: zeroUsage(),
      total: 0,
    }
    current.attempts += 1
    for (const [key] of TOKEN_COLUMNS) current.usage[key] += attempt.usage[key]
    current.total = totalUsage(current.usage)
    byModel.set(id, current)
  }
  return [...byModel.values()].sort((left, right) => left.model.localeCompare(right.model) || (left.variant ?? "").localeCompare(right.variant ?? ""))
}

function isAgenticTranscript(turns: TranscriptTurn[] | null): turns is TranscriptTurn[] {
  if (turns === null) return false
  let assistantTurns = 0
  for (const turn of turns) {
    if (turn.role === "assistant") assistantTurns += 1
    if ((turn.parts ?? []).some((part) => String(part.type ?? part.kind ?? "").toLowerCase().includes("tool"))) return true
  }
  // A normal one-shot Broca record has system, user, and one assistant turn.
  // Multiple assistant turns are an agentic continuation even when it uses no tool.
  return assistantTurns > 1
}

export async function buildCampaignAttemptViews(
  campaign: CampaignData,
  transcriptReader = createRunnerTranscriptReader(),
  personaByAttempt: ReadonlyMap<string, AttemptPersonaIdentity> = new Map(),
): Promise<CampaignAttemptView[]> {
  return Promise.all(
    campaign.attempts.map(async (row) => {
      const transcript = row.session_id ? await transcriptReader(row.session_id) : null
      return {
        row,
        usage: usageFromJson(row.usage_json),
        reply: await replyForAttempt(row, campaign.attempts, transcriptReader),
        // Broca also records one-shot replies in a one-turn session. Only an
        // agentic session adds the trajectory pane; one-shot leg HTML stays stable.
        sessionTranscript: isAgenticTranscript(transcript) ? transcript : undefined,
        persona: personaByAttempt.get(row.attempt_id),
      }
    }),
  )
}

function detailSection(id: string, title: string, text: string, reportedTokens?: number): string {
  return `<details class="content-section" data-template="${id}">
  <summary>${escapeHtml(title)} <span>${escapeHtml(countLabel(text, reportedTokens))}</span></summary>
  <div class="lazy-placeholder">Open to load this recorded text.</div>
</details>
<template id="${id}"><pre>${escapeHtml(text)}</pre></template>`
}

const TOOL_RESULT_PREVIEW_BYTES = 4 * 1024

function clipUtf8(text: string, maxBytes: number): string {
  const source = Buffer.from(text, "utf8")
  if (source.length <= maxBytes) return text
  let end = maxBytes
  while (end > 0 && (source[end] & 0b1100_0000) === 0b1000_0000) end -= 1
  return source.subarray(0, end).toString("utf8")
}

function partKind(part: TranscriptPart): string {
  return String(part.type ?? part.kind ?? "text").toLowerCase()
}

function partText(part: TranscriptPart): string | null {
  return typeof part.text === "string" ? part.text : typeof part.content === "string" ? part.content : null
}

function jsonTextForPane(text: string): string {
  try {
    return JSON.stringify(JSON.parse(text), null, 2)
  } catch {
    return text
  }
}

function highlightedJson(text: string): string {
  const json = jsonTextForPane(text)
  const token = /"(?:\\.|[^"\\])*"|\b(?:true|false|null)\b|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g
  let result = ""
  let cursor = 0
  for (const match of json.matchAll(token)) {
    const value = match[0]
    const start = match.index ?? 0
    result += escapeHtml(json.slice(cursor, start))
    const tail = json.slice(start + value.length)
    const className = value.startsWith('"')
      ? /^\s*:/.test(tail) ? "json-key" : "json-string"
      : /^(true|false|null)$/.test(value) ? "json-literal" : "json-number"
    result += `<span class="${className}">${escapeHtml(value)}</span>`
    cursor = start + value.length
  }
  return result + escapeHtml(json.slice(cursor))
}

function transcriptTokenLabel(turn: TranscriptTurn): string | null {
  const direct = turn.tokenCount
  if (typeof direct === "number" && Number.isFinite(direct)) return `${metric(direct)} tokens`
  const usage = turn.usage
  if (!usage) return null
  const explicit = usage.total_tokens ?? usage.totalTokens ?? usage.tokens ?? usage.tokenCount
  if (typeof explicit === "number" && Number.isFinite(explicit)) return `${metric(explicit)} tokens`
  const classes = [usage.input_tokens ?? usage.input, usage.cached_input_tokens ?? usage.cachedInput, usage.cache_write_tokens ?? usage.cacheWrite, usage.output_tokens ?? usage.output, usage.reasoning_tokens ?? usage.reasoning]
  const values = classes.filter((value): value is number => typeof value === "number" && Number.isFinite(value))
  return values.length > 0 ? `${metric(values.reduce((sum, value) => sum + value, 0))} tokens` : null
}

function renderTranscriptPart(part: TranscriptPart): string {
  const kind = partKind(part)
  const text = partText(part)
  if (kind.includes("reason") || kind.includes("think")) {
    const body = text ?? jsonText(part)
    return `<details class="transcript-part"><summary>Reasoning <span>${escapeHtml(countLabel(body))}</span></summary><pre>${escapeHtml(body)}</pre></details>`
  }
  if (kind.includes("tool") && typeof part.tool === "string") {
    const argumentsText = typeof part.arguments === "string" ? part.arguments : jsonText(part.arguments ?? {})
    const truncated = part.argumentsTruncated === true ? " · arguments capped by source" : ""
    return `<section class="transcript-part tool-call"><h4>Tool call · ${escapeHtml(part.tool)}<small>${escapeHtml(truncated)}</small></h4><pre class="json">${highlightedJson(argumentsText)}</pre></section>`
  }
  if (kind.includes("tool") && (typeof part.content === "string" || "byteCount" in part)) {
    const body = text ?? jsonText(part.content ?? {})
    const totalBytes = typeof part.byteCount === "number" && Number.isFinite(part.byteCount) ? part.byteCount : bytes(body)
    const preview = clipUtf8(body, TOOL_RESULT_PREVIEW_BYTES)
    const sourceCapped = part.truncated === true || bytes(body) < totalBytes
    const full = sourceCapped
      ? `<p class="transcript-note">The transcript service supplied ${metric(bytes(body))} of ${metric(totalBytes)} bytes for this result.</p>`
      : `<pre>${escapeHtml(body)}</pre>`
    return `<details class="transcript-part tool-result"><summary>Tool result · ${part.isError === true ? "error" : "ok"} <span>${metric(totalBytes)} bytes</span></summary><pre>${escapeHtml(preview)}${bytes(body) > bytes(preview) ? `\n… preview capped at ${metric(TOOL_RESULT_PREVIEW_BYTES)} bytes` : ""}</pre><details class="full-text"><summary>Full text: ${metric(totalBytes)} bytes${sourceCapped ? " (source-capped)" : ""}</summary>${full}</details></details>`
  }
  if (text !== null) return `<section class="transcript-part transcript-text"><h4>${escapeHtml(kind === "injected" ? "Injected context" : "Text")}</h4><pre>${escapeHtml(text)}</pre></section>`
  return `<section class="transcript-part transcript-text"><h4>${escapeHtml(kind)}</h4><pre>${escapeHtml(jsonText(part))}</pre></section>`
}

/** Render all durable session turns; tool calls and results never masquerade as output text. */
export function renderSessionTranscript(id: string, turns: TranscriptTurn[] | null): string {
  if (turns === null) {
    return detailSection(id, "Session transcript", "Transcript unreadable for this recorded session.")
  }
  const toolCalls = turns.flatMap((turn) => turn.parts ?? []).filter((part) => partKind(part).includes("tool") && typeof part.tool === "string").length
  const title = `Session transcript (${turns.length} turns, ${toolCalls} tool calls)`
  const renderedTurns = turns.map((turn, index) => {
    const timestamp = typeof turn.completedAtMs === "number" ? turn.completedAtMs : typeof turn.createdAtMs === "number" ? turn.createdAtMs : null
    const meta = [timestamp === null ? null : formatUtc(timestamp), transcriptTokenLabel(turn)].filter((value): value is string => value !== null).join(" · ")
    return `<article class="transcript-turn"><h3>Turn ${index + 1} · ${escapeHtml(turn.role ?? "unknown")}${meta ? ` <small>${escapeHtml(meta)}</small>` : ""}</h3>${(turn.parts ?? []).map(renderTranscriptPart).join("") || "<p class=\"transcript-note\">No typed parts were recorded for this turn.</p>"}</article>`
  }).join("\n")
  return `<details class="content-section session-transcript" data-template="${id}"><summary>${escapeHtml(title)}</summary><div class="lazy-placeholder">Open to load this recorded session transcript.</div></details><template id="${id}"><div class="transcript">${renderedTurns}</div></template>`
}

function metaRow(label: string, value: string): string {
  return `<tr><th>${escapeHtml(label)}</th><td>${escapeHtml(value)}</td></tr>`
}

function renderLegIdentity(identity: LegPersonaIdentity): string {
  return `<tbody data-persona-record="served_leg">
    ${metaRow("Persona record", "Served role material identity")}
    ${metaRow("Persona kind", identity.persona_kind)}
    ${metaRow("Role ID", identity.role_id)}
    ${metaRow("Source revision hash", identity.source_revision_hash)}
    ${metaRow("Top tier", identity.top_tier)}
    ${metaRow("Context hash", identity.context_hash)}
    ${metaRow("Contract hash", identity.contract_hash)}
    ${metaRow("Rendered digest", identity.rendered_digest)}
  </tbody>`
}

function optionalIdentityValue(value: string | null): string {
  return value === null ? "absent" : value
}

function renderAttemptedResolution(attempted: AttemptedResolutionRecord): string {
  return `<tbody data-persona-record="attempted_resolution">
    ${metaRow("Persona record", "Attempted role resolution (not served)")}
    ${metaRow("Persona kind", attempted.persona_kind)}
    ${metaRow("Role ID", attempted.role_id)}
    ${metaRow("Resolution scope", attempted.resolution_scope)}
    ${metaRow("Failure stage", attempted.failure_stage)}
    ${metaRow("Source revision hash", optionalIdentityValue(attempted.source_revision_hash))}
    ${metaRow("Top tier", optionalIdentityValue(attempted.top_tier))}
    ${metaRow("Context hash", optionalIdentityValue(attempted.context_hash))}
    ${metaRow("Contract hash", optionalIdentityValue(attempted.contract_hash))}
    ${metaRow("Rendered digest", optionalIdentityValue(attempted.rendered_digest))}
  </tbody>`
}

function personaIdentityRows(persona: AttemptPersonaIdentity | undefined): string {
  if (persona === undefined) return ""
  const rows = persona.leg === null ? "" : renderLegIdentity(persona.leg)
  return rows + persona.attempted.map(renderAttemptedResolution).join("\n")
}

function modelDescription(row: AttemptRow): string {
  const payload = payloadFromAttempt(row)
  const label = modelLabel(row)
  return `${label.key}${label.variant ? ` · variant ${label.variant}` : ""}\n${jsonText(payload.model ?? { model_key: row.model_key })}`
}

function renderLeg(view: CampaignAttemptView, index: number): string {
  const { row, usage, reply } = view
  const payload = payloadFromAttempt(row)
  const label = modelLabel(row)
  const system = payload.system ?? "No separate system prompt was recorded (the request may have used a flattened one-shot send)."
  const tools = payload.tools.length > 0 ? jsonText(payload.tools) : "No tool definitions were sent."
  const rawPayload = payload.raw
  const session = row.session_id ?? "Session absent: this attempt was not launched through a readable Broca session."
  const error = row.error_json ?? "—"
  const rejected = row.rejected_text ?? "—"
  const legId = `leg-${index}`
  const subject = row.subject_key || "campaign"

  return `<article class="main-panel leg-panel" id="${legId}" hidden>
  <h2>${escapeHtml(row.phase)} · round ${row.round} · ${escapeHtml(subject)}</h2>
  <p class="subhead">${escapeHtml(label.key)}${label.variant ? ` · ${escapeHtml(label.variant)}` : ""} · attempt ${row.attempt_n}, replacement ${row.replacement_n}</p>
  <table class="meta"><tbody>
    ${metaRow("Attempt ID", row.attempt_id)}
    ${metaRow("Campaign", `${row.consult_id} (${row.consult_kind})`)}
    ${metaRow("Phase", row.phase)}
    ${metaRow("Round", String(row.round))}
    ${metaRow("Subject key", row.subject_key || "campaign")}
    ${metaRow("Attempt number", String(row.attempt_n))}
    ${metaRow("Replacement number", String(row.replacement_n))}
    ${metaRow("State", row.state)}
    ${metaRow("Session", session)}
    ${metaRow("Model", modelDescription(row))}
    ${metaRow("Generation parameters", jsonText(payload.generation))}
    ${metaRow("Created / sent / settled", `${formatUtc(row.created_at)} / ${formatUtc(row.sent_at)} / ${formatUtc(row.settled_at)}`)}
    ${metaRow("Generation duration", durationSeconds(row))}
    ${TOKEN_COLUMNS.map(([key, labelName]) => metaRow(`${labelName} tokens`, metric(usage[key]))).join("\n")}
    ${metaRow("All reported token classes", metric(totalUsage(usage)))}
    ${metaRow("Error", error)}
    ${metaRow("Rejected text", rejected)}
  </tbody>
  ${personaIdentityRows(view.persona)}
  </table>
  <div class="sections">
    ${detailSection(`${legId}-system`, "System prompt", system)}
    ${detailSection(`${legId}-user`, "User prompt (full package)", payload.prompt)}
    ${detailSection(`${legId}-tools`, "Tool definitions", tools)}
    ${detailSection(`${legId}-payload`, "Frozen send payload JSON", rawPayload)}
    ${detailSection(`${legId}-reasoning`, "Reasoning", reply.reasoning, usage.reasoning)}
    ${detailSection(`${legId}-output`, view.sessionTranscript !== undefined ? "Final assistant reply" : "Output", reply.output, usage.output)}
    ${view.sessionTranscript !== undefined ? renderSessionTranscript(`${legId}-transcript`, view.sessionTranscript) : ""}
  </div>
</article>`
}

function compactRecord(value: Record<string, unknown>): string {
  const entries = Object.entries(value)
  if (entries.length === 0) return "none recorded"
  return entries
    .map(([key, item]) => `${key.replaceAll("_", " ")}: ${typeof item === "string" ? item : JSON.stringify(item)}`)
    .join(" · ")
}

function decisionText(payloadText: string): string {
  try {
    const value = JSON.parse(payloadText) as Record<string, unknown>
    for (const key of ["answer", "read", "summary", "assessment"]) {
      if (typeof value[key] === "string") return value[key]
    }
  } catch {
    // Plain verdict strings are already compact evidence.
  }
  return payloadText
}

function campaignContextRounds(campaign: CampaignData): number[] {
  return [...new Set([...campaign.rounds.map((record) => record.round), ...campaign.decisions.map((decision) => decision.round)])].sort((left, right) => left - right)
}

function renderRoundPanel(campaign: CampaignData, round: number, id: string): string {
  const record = campaign.rounds.find((item) => item.round === round)
  const decisions = campaign.decisions.filter((item) => item.round === round)
  const blocking = record
    ? Object.entries(record.findingCounts)
        .filter(([key]) => /block/i.test(key))
        .map(([, value]) => String(value))
        .join(", ") || "not separately recorded"
    : "no spec_round row"
  return `<article class="main-panel timeline-panel" id="${id}" hidden>
  <h2>Round ${round} campaign context</h2>
  <p class="metadata">${record ? `Recorded ${formatUtc(record.createdAt)} · findings: ${escapeHtml(compactRecord(record.findingCounts))} · blocking: ${escapeHtml(blocking)}` : "No spec_round row was recorded for this LLM round."}</p>
  ${record ? `<p class="metadata">Validation: ${escapeHtml(compactRecord(record.validation))}</p>` : ""}
  ${record && Object.keys(record.aggregator).length > 0 ? `<p class="metadata">Aggregator: ${escapeHtml(compactRecord(record.aggregator))}</p>` : ""}
  <h3>Convergence and owner decisions</h3>
  <ul class="timeline-list">${decisions.length === 0 ? "<li>No spec decision rows recorded.</li>" : decisions
    .map((decision) => `<li><strong>${escapeHtml(decision.kind)}</strong>${decision.verdict ? ` · ${escapeHtml(decision.verdict)}` : ""} · ${escapeHtml(decision.actor)} · ${escapeHtml(formatUtc(decision.createdAt))}${decision.trigger ? ` · trigger: ${escapeHtml(decision.trigger)}` : ""}<div class="decision-text">${escapeHtml(decisionText(decision.payloadText))}</div></li>`)
    .join("")}</ul>
</article>`
}

function renderAskPanel(campaign: CampaignData, askIndex: number, id: string): string {
  const ask = campaign.asks[askIndex]
  return `<article class="main-panel timeline-panel" id="${id}" hidden>
  <h2>Clarify ask</h2>
  <p class="metadata">Asked ${escapeHtml(formatUtc(ask.askedAt))}${ask.answeredAt === null ? " · unanswered" : ` · answered ${escapeHtml(formatUtc(ask.answeredAt))}`}</p>
  <h3>Ask</h3><div class="decision-text">${escapeHtml(ask.question)}</div>
  <h3>Owner answer</h3><div class="decision-text">${escapeHtml(ask.answer ?? "No owner answer was recorded.")}</div>
</article>`
}

type Group = { phase: string; round: number; views: Array<{ view: CampaignAttemptView; index: number }> }

function attemptGroups(views: CampaignAttemptView[]): Group[] {
  const groups: Group[] = []
  const byKey = new Map<string, Group>()
  for (const [index, view] of views.entries()) {
    const key = `${view.row.phase}\u0000${view.row.round}`
    const group = byKey.get(key) ?? { phase: view.row.phase, round: view.row.round, views: [] }
    if (!byKey.has(key)) {
      byKey.set(key, group)
      groups.push(group)
    }
    group.views.push({ view, index })
  }
  return groups
}

function renderTree(campaign: CampaignData, views: CampaignAttemptView[]): string {
  const groups = attemptGroups(views)
  const lastGroupForRound = new Map<number, number>()
  for (const [index, group] of groups.entries()) if (group.round >= 0) lastGroupForRound.set(group.round, index)
  const asksAfterGroup = campaign.asks.map((ask) => {
    let position = -1
    for (const [index, group] of groups.entries()) {
      const lastLeg = group.views.at(-1)?.view.row.created_at ?? 0
      if (lastLeg <= ask.askedAt) position = index
    }
    return position
  })

  const groupTree = groups
    .map((group, groupIndex) => {
      const legs = group.views
        .map(({ view, index }) => {
          const model = modelLabel(view.row)
          const badge = stateClass(view.row.state, view.row.rejected_text)
          return `<li><button class="tree-leaf" data-target="leg-${index}"><span>${escapeHtml(view.row.subject_key || "campaign")}</span><small>${escapeHtml(model.short)} · ${metric(totalUsage(view.usage))} tok</small><b class="badge ${badge}">${escapeHtml(view.row.state)}</b></button></li>`
        })
        .join("")
      const asks = campaign.asks
        .map((ask, askIndex) => ({ ask, askIndex }))
        .filter(({ askIndex }) => asksAfterGroup[askIndex] === groupIndex)
        .map(({ ask, askIndex }) => `<li class="tree-context"><button data-target="ask-${askIndex}">Clarify ask · ${escapeHtml(formatUtc(ask.askedAt))}</button></li>`)
        .join("")
      const roundTimeline = lastGroupForRound.get(group.round) === groupIndex
        ? `<li class="tree-context"><button data-target="round-${group.round}">Round ${group.round} context · findings and decisions</button></li>`
        : ""
      return `<li class="tree-phase"><details open><summary>${escapeHtml(group.phase)}</summary><ul><li class="tree-round"><details open><summary>Round ${group.round}</summary><ul>${legs}</ul></details></li>${asks}${roundTimeline}</ul></details></li>`
    })
    .join("")

  const leadingAsks = campaign.asks
    .map((ask, askIndex) => ({ ask, askIndex }))
    .filter(({ askIndex }) => asksAfterGroup[askIndex] < 0)
    .map(({ ask, askIndex }) => `<li class="tree-context"><button data-target="ask-${askIndex}">Clarify ask · ${escapeHtml(formatUtc(ask.askedAt))}</button></li>`)
    .join("")
  const ungroupedContexts = campaignContextRounds(campaign)
    .filter((round) => !lastGroupForRound.has(round))
    .map((round) => `<li class="tree-context"><button data-target="round-${round}">Round ${round} context · decisions without a recorded leg</button></li>`)
    .join("")
  return `<ul class="tree">${leadingAsks}${groupTree || "<li>No LLM attempts were recorded.</li>"}${ungroupedContexts}</ul>`
}

function lineageText(campaign: CampaignData): string {
  const pieces: string[] = []
  if (campaign.predecessors.length > 0) pieces.push(`predecessors: ${campaign.predecessors.join(" → ")}`)
  if (campaign.successors.length > 0) pieces.push(`successors: ${campaign.successors.join(" → ")}`)
  return pieces.length > 0 ? pieces.join(" · ") : "No refire lineage recorded."
}

function renderSpendTable(summaries: ModelUsageSummary[]): string {
  const totals = summaries.reduce((sum, summary) => {
    for (const [key] of TOKEN_COLUMNS) sum[key] += summary.usage[key]
    return sum
  }, zeroUsage())
  const row = (summary: ModelUsageSummary, title: string) => `<tr><th>${escapeHtml(title)}${summary.variant ? ` <small>${escapeHtml(summary.variant)}</small>` : ""}</th><td>${metric(summary.attempts)}</td>${TOKEN_COLUMNS.map(([key]) => `<td>${metric(summary.usage[key])}</td>`).join("")}<td>${metric(summary.total)}</td></tr>`
  return `<table class="spend"><thead><tr><th>Model</th><th>Legs</th>${TOKEN_COLUMNS.map(([, label]) => `<th>${label}</th>`).join("")}<th>All classes</th></tr></thead><tbody>${summaries.map((summary) => row(summary, summary.model)).join("") || "<tr><td colspan=8>No usage rows.</td></tr>"}${summaries.length > 1 ? row({ model: "Total", variant: null, attempts: summaries.reduce((sum, summary) => sum + summary.attempts, 0), usage: totals, total: totalUsage(totals) }, "Total") : ""}</tbody></table>`
}

/** Render a single, self-contained HTML audit document with no external resources. */
export function renderCampaignHtml(campaign: CampaignData, views: CampaignAttemptView[]): string {
  const summaries = summarizeUsageByModel(views)
  const contextRounds = campaignContextRounds(campaign)
  const firstLeg = views.length > 0 ? "leg-0" : contextRounds.length > 0 ? `round-${contextRounds[0]}` : campaign.asks.length > 0 ? "ask-0" : "empty"
  const panels = [
    ...views.map((view, index) => renderLeg(view, index)),
    ...contextRounds.map((round) => renderRoundPanel(campaign, round, `round-${round}`)),
    ...campaign.asks.map((_, index) => renderAskPanel(campaign, index, `ask-${index}`)),
  ].join("\n")
  const safeTitle = escapeHtml(campaign.campaign.title)
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${safeTitle} · campaign audit</title>
<style>
:root{color-scheme:dark;font-family:ui-sans-serif,system-ui,sans-serif;background:#111827;color:#e5e7eb}*{box-sizing:border-box}body{margin:0;min-width:900px}.layout{display:grid;grid-template-columns:340px minmax(0,1fr);min-height:100vh}.sidebar{background:#0b1220;border-right:1px solid #334155;position:sticky;top:0;align-self:start;max-height:100vh;overflow:auto;padding:16px}.audit-title{font-size:15px;line-height:1.4;margin:0 0 8px}.audit-meta,.lineage{font-size:12px;color:#a5b4fc;line-height:1.45;overflow-wrap:anywhere}.lineage{color:#cbd5e1}.tree{list-style:none;padding:0;margin:20px 0}.tree ul{list-style:none;padding-left:12px;margin:4px 0}.tree summary{cursor:pointer;color:#c4b5fd;font-weight:650}.tree button{width:100%;border:0;background:transparent;color:inherit;text-align:left;cursor:pointer;padding:6px;border-radius:5px;display:grid;grid-template-columns:minmax(0,1fr) auto;gap:4px}.tree button:hover,.tree button.active{background:#1e293b}.tree-leaf span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.tree-leaf small{grid-column:1;color:#94a3b8}.badge{align-self:start;font-size:10px;border-radius:99px;padding:2px 5px;background:#14532d;color:#bbf7d0}.badge.bad{background:#7f1d1d;color:#fecaca}.tree-context button{display:block;color:#fcd34d;font-size:12px}.main{padding:28px;max-width:1500px}.main-panel{margin:auto}.main-panel[hidden]{display:none}.main-panel h2{margin-top:0}.subhead,.metadata{color:#94a3b8;white-space:pre-wrap;overflow-wrap:anywhere}.meta,.spend{width:100%;border-collapse:collapse;margin:18px 0;font-size:13px}.meta th,.meta td,.spend th,.spend td{border:1px solid #334155;padding:7px;vertical-align:top;text-align:left}.meta th{width:220px;color:#c4b5fd}.meta td{white-space:pre-wrap;overflow-wrap:anywhere}.spend th{background:#1e293b}.spend td{text-align:right}.sections{display:grid;gap:10px}.content-section{border:1px solid #334155;border-radius:6px;background:#0f172a}.content-section summary{cursor:pointer;padding:10px;font-weight:650}.content-section summary span{color:#94a3b8;font-weight:400;font-size:12px}.lazy-placeholder{color:#94a3b8;padding:0 10px 10px;font-size:12px}.content-section pre{margin:0;padding:12px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere;tab-size:2;background:#020617;border-top:1px solid #334155;font:12px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace}.timeline-list{padding-left:20px}.timeline-list li{margin:12px 0}.decision-text{margin-top:5px;white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace;color:#e2e8f0}@media(max-width:900px){body{min-width:0}.layout{grid-template-columns:1fr}.sidebar{position:static;max-height:none}.main{padding:18px}}
</style>
<style>
.session-transcript summary{color:#fcd34d}.transcript{padding:12px}.transcript-turn{border-left:3px solid #475569;padding:0 0 12px 14px;margin:0 0 16px}.transcript-turn h3{margin:0 0 8px;font-size:14px;color:#e2e8f0}.transcript-turn h3 small,.transcript-part summary span,.tool-call small{font-weight:400;color:#94a3b8;margin-left:6px}.transcript-part{border:1px solid #334155;border-radius:5px;background:#111827;margin:8px 0}.transcript-part summary{cursor:pointer;padding:8px;color:#cbd5e1}.transcript-part pre{margin:0;padding:10px;white-space:pre-wrap;overflow-wrap:anywhere;max-height:none}.tool-call h4,.transcript-text h4{font-size:12px;margin:0;padding:8px 10px;color:#a5b4fc;border-bottom:1px solid #334155}.tool-call h4 small{float:right}.json{color:#e2e8f0}.json-key{color:#93c5fd}.json-string{color:#86efac}.json-literal{color:#f9a8d4}.json-number{color:#fcd34d}.full-text{margin:0 10px 10px;border:1px solid #475569;border-radius:4px}.full-text summary{cursor:pointer;padding:7px;color:#c4b5fd}.transcript-note{padding:0 10px;color:#94a3b8;font-size:12px;white-space:pre-wrap;overflow-wrap:anywhere}
</style>
</head>
<body>
<div class="layout">
<nav class="sidebar" aria-label="Campaign leg tree">
  <h1 class="audit-title">${safeTitle}</h1>
  <div class="audit-meta">Consult: ${escapeHtml(campaign.campaign.consultId)}<br>Phase / state: ${escapeHtml(campaign.campaign.campaignPhase ?? campaign.campaign.consultPhase)} / consult ${escapeHtml(campaign.campaign.consultPhase)}<br>Wall-clock span: ${escapeHtml(formatUtc(campaign.campaign.createdAt))} → ${escapeHtml(formatUtc(campaign.campaign.updatedAt))} (${escapeHtml(totalDuration(campaign.campaign.createdAt, campaign.campaign.updatedAt))})</div>
  <p class="lineage">Lineage: ${escapeHtml(lineageText(campaign))}</p>
  <h2>Recorded token spend</h2>
  ${renderSpendTable(summaries)}
  ${renderTree(campaign, views)}
</nav>
<main class="main">
  ${panels || "<article id=\"empty\" class=\"main-panel\"><h2>No LLM attempts were recorded.</h2></article>"}
</main>
</div>
<script>
(() => {
  const show = (id) => {
    document.querySelectorAll('.main-panel').forEach((panel) => { panel.hidden = panel.id !== id })
    document.querySelectorAll('[data-target]').forEach((button) => button.classList.toggle('active', button.dataset.target === id))
    document.getElementById(id)?.scrollIntoView({ block: 'start' })
  }
  document.querySelectorAll('[data-target]').forEach((button) => button.addEventListener('click', () => show(button.dataset.target)))
  document.querySelectorAll('details[data-template]').forEach((details) => details.addEventListener('toggle', () => {
    if (!details.open || details.dataset.loaded === 'yes') return
    const template = document.getElementById(details.dataset.template)
    if (!(template instanceof HTMLTemplateElement)) return
    const placeholder = details.querySelector('.lazy-placeholder')
    placeholder?.replaceWith(template.content.cloneNode(true))
    details.dataset.loaded = 'yes'
  }))
  show(${JSON.stringify(firstLeg)})
})()
</script>
</body>
</html>`
}

export async function exportCampaignHtml(consult: string): Promise<{ campaign: CampaignData; html: string }> {
  const db = openAuditStore()
  try {
    const campaign = loadCampaignData(db, consult)
    const personaByAttempt = loadCampaignPersonaIdentities(db, campaign.campaign.consultId, campaign.attempts)
    const views = await buildCampaignAttemptViews(campaign, createRunnerTranscriptReader(), personaByAttempt)
    return { campaign, html: renderCampaignHtml(campaign, views) }
  } finally {
    db.close()
  }
}

async function main(): Promise<void> {
  const consult = arg("consult")
  if (!consult) {
    console.error("usage: bun run script/export-campaign-html.ts --consult <ct_id or unambiguous suffix> [--out PATH]")
    process.exitCode = 2
    return
  }
  const result = await exportCampaignHtml(consult)
  const shortId = result.campaign.campaign.consultId.replace(/^ct_/, "").slice(-12)
  const date = new Date().toISOString().slice(0, 10)
  const out = arg("out") ?? join(".cortexkit/prefrontal/audit", `campaign-${shortId}-${date}.html`)
  mkdirSync(dirname(out), { recursive: true })
  writeFileSync(out, result.html)
  console.log(`${result.campaign.attempts.length} legs -> ${out} (${Buffer.byteLength(result.html).toLocaleString()} bytes)`)
}

if (import.meta.main) {
  await main()
  // The shared Broca transport intentionally keeps a route handle alive for reuse.
  // A one-shot exporter must terminate after its file has been written.
  process.exit(process.exitCode ?? 0)
}
