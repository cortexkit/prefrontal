import { Database } from "bun:sqlite"
import { readFileSync } from "fs"
import { describe, expect, test } from "bun:test"
import { createRunnerTranscriptSource } from "./lib/runner-transcript"
import {
  type AttemptRow,
  type CampaignData,
  type TranscriptTurn,
  createRunnerTranscriptReader,
  loadAttemptsForModel,
  loadCampaignData,
  replyForAttempt,
  usageFromJson,
} from "./model-run-data"
import {
  escapeHtml,
  renderCampaignHtml,
  renderSessionTranscript,
  summarizeUsageByModel,
  type CampaignAttemptView,
} from "./export-campaign-html"

const baseAttempt = (overrides: Partial<AttemptRow> = {}): AttemptRow => ({
  attempt_id: "at-1",
  consult_id: "ct_fixture",
  consult_kind: "spec",
  phase: "fanout",
  round: 0,
  subject_key: "reviewer-a",
  attempt_n: 1,
  replacement_n: 0,
  state: "replied",
  session_id: "session-1",
  model_key: "test/model-a",
  send_payload_json: JSON.stringify({
    model: { provider: "test", model: "model-a", variant: "high" },
    system: "system instructions",
    prompt: "user prompt",
    generation: { temperature: 0.2 },
    tools: [],
  }),
  usage_json: JSON.stringify({ input_tokens: 1, output_tokens: 2 }),
  error_json: null,
  rejected_text: null,
  created_at: 1_700_000_000_000,
  sent_at: 1_700_000_000_100,
  settled_at: 1_700_000_001_100,
  ...overrides,
})

function fixtureCampaign(attempts: AttemptRow[]): CampaignData {
  return {
    campaign: {
      consultId: "ct_fixture",
      title: "Fixture draft",
      consultPhase: "merge",
      campaignPhase: "merge",
      createdAt: 1_700_000_000_000,
      updatedAt: 1_700_000_003_000,
      refiredFrom: null,
    },
    attempts,
    rounds: [{ round: 0, findingCounts: { total: 2, blocking: 1 }, validation: { valid: true }, aggregator: {}, createdAt: 1_700_000_002_000 }],
    decisions: [{ round: 0, seq: 0, kind: "assessment", verdict: "CONTINUE", trigger: null, payloadText: JSON.stringify({ read: "One focused follow-up is needed." }), actor: "aggregator", createdAt: 1_700_000_002_100 }],
    asks: [{ requestId: "ask-1", question: "Should the plan continue?", answer: "Continue one round.", askedAt: 1_700_000_001_500, answeredAt: 1_700_000_001_700 }],
    predecessors: ["ct_predecessor"],
    successors: ["ct_successor"],
  }
}

function view(row: AttemptRow, reasoning = "recorded reasoning", output = "recorded output"): CampaignAttemptView {
  return { row, usage: usageFromJson(row.usage_json), reply: { reasoning, output, absence: null } }
}

const transcriptFixture = JSON.parse(readFileSync(new URL("./fixtures/broca-transcript-section-live.json", import.meta.url), "utf8")) as {
  provenance: { shape: string; session: string }
  response: unknown
}

describe("campaign HTML exporter", () => {
  test("escapes prompt strings that would otherwise close script or details elements", () => {
    const specimen = "payload-evil</script><details open>injected</details>"
    const row = baseAttempt({ send_payload_json: JSON.stringify({ model: { provider: "test", model: "model-a" }, system: specimen, prompt: specimen, tools: [] }) })
    const html = renderCampaignHtml(fixtureCampaign([row]), [view(row)])

    expect(escapeHtml(specimen)).toBe("payload-evil&lt;/script&gt;&lt;details open&gt;injected&lt;/details&gt;")
    expect(html).toContain("payload-evil&lt;/script&gt;&lt;details open&gt;injected&lt;/details&gt;")
    expect(html).not.toContain("payload-evil</script><details open>")
  })

  test("names a missing session instead of silently omitting reply sections", async () => {
    const row = baseAttempt({ session_id: null })
    const reply = await replyForAttempt(row, [row], async () => {
      throw new Error("an absent session must not be requested")
    })

    expect(reply.absence).toContain("session absent")
    expect(reply.reasoning).toContain("Transcript unavailable")
    expect(reply.output).toContain("Transcript unavailable")
    const html = renderCampaignHtml(fixtureCampaign([row]), [{ row, usage: usageFromJson(row.usage_json), reply }])
    expect(html).toContain("session absent")
  })

  test("renders synthetic Broca tool calls and full results from the runner wire shape", async () => {
    const { shape, session } = transcriptFixture.provenance
    expect(shape).toBe("llm-runner/v1 session.read")
    const reader = createRunnerTranscriptReader(createRunnerTranscriptSource({
      resolve: () => ({ runner: "broca", harness: "broca", session }),
      call: async () => transcriptFixture.response,
    }))
    const html = renderSessionTranscript("fixture-transcript", await reader(session))

    expect(html).toContain("Session transcript (4 turns, 2 tool calls)")
    expect(html).toContain("Tool call · search")
    expect(html).toContain("Tool result · error <span>119 bytes")
    expect(html).toContain("Full text: 133 bytes")
    expect(html).toContain('class="json-key"')
    expect(html).toContain("semantic_search: invalid_request")
  })

  test("uses the final assistant text instead of a tool-call argument as session output", async () => {
    const row = baseAttempt()
    const transcript: TranscriptTurn[] = [
      { role: "assistant", parts: [{ type: "tool", tool: "search", arguments: '{"query":"not the answer"}' }] },
      { role: "tool", parts: [{ type: "tool", content: "tool result", byteCount: 11 }] },
      { role: "assistant", parts: [{ type: "reasoning", text: "checked the evidence" }, { type: "text", text: "final evidence JSON" }] },
    ]
    const reply = await replyForAttempt(row, [row], async () => transcript)
    const html = renderCampaignHtml(fixtureCampaign([row]), [{ row, usage: usageFromJson(row.usage_json), reply, sessionTranscript: transcript }])

    expect(reply.output).toBe("final evidence JSON")
    expect(reply.output).not.toContain("not the answer")
    expect(html).toContain("Final assistant reply")
    expect(html).toContain("Tool call · search")
  })

  test("sums every explicit usage class by model", () => {
    const first = view(baseAttempt({ usage_json: JSON.stringify({ input_tokens: 10, cached_input_tokens: 2, cache_write_tokens: 3, output_tokens: 4, reasoning_tokens: 5 }) }))
    const second = view(baseAttempt({ attempt_id: "at-2", usage_json: JSON.stringify({ input_tokens: 7, output_tokens: 11 }) }))
    const summary = summarizeUsageByModel([first, second])

    expect(summary).toHaveLength(1)
    expect(summary[0]).toMatchObject({ attempts: 2, usage: { input: 17, cachedInput: 2, cacheWrite: 3, output: 15, reasoning: 5 }, total: 42 })
  })

  test("builds a navigable page from a small durable-store fixture", async () => {
    // Fixture provenance: these rows are synthetic export-contract data, not a captured production transcript.
    const db = new Database(":memory:")
    db.exec(`
      CREATE TABLE consult (consult_id TEXT PRIMARY KEY, consult_kind TEXT, prompt_json TEXT, phase TEXT, created_at INTEGER, updated_at INTEGER);
      CREATE TABLE campaign (campaign_id TEXT PRIMARY KEY, phase TEXT, spec_draft_path TEXT, refired_from TEXT, created_at INTEGER);
      CREATE TABLE llm_attempt (
        attempt_id TEXT PRIMARY KEY, consult_id TEXT, consult_kind TEXT, phase TEXT, round INTEGER, subject_key TEXT,
        attempt_n INTEGER, replacement_n INTEGER, state TEXT, session_id TEXT, model_key TEXT,
        usage_json TEXT, error_json TEXT, rejected_text TEXT, created_at INTEGER, sent_at INTEGER, settled_at INTEGER
      );
      CREATE TABLE llm_attempt_body (attempt_id TEXT PRIMARY KEY, send_payload_json TEXT NOT NULL);
      CREATE TABLE spec_round (campaign_id TEXT, round INTEGER, finding_counts_json TEXT, validation_json TEXT, aggregator_json TEXT, created_at INTEGER);
      CREATE TABLE spec_decision (campaign_id TEXT, round_index INTEGER, seq INTEGER, kind TEXT, verdict TEXT, trigger TEXT, payload_text TEXT, actor TEXT, created_at_ms INTEGER);
      CREATE TABLE ask_requests (request_id TEXT, asker_session_id TEXT, question TEXT, answer TEXT, asked_at INTEGER, answered_at INTEGER);
    `)
    db.query("INSERT INTO consult VALUES (?1, 'spec', ?2, 'merge', 1700000000000, 1700000003000)").run("ct_fixture", JSON.stringify({ prompt: "draft: fixture.md" }))
    db.query("INSERT INTO campaign VALUES ('ct_fixture', 'merge', 'fixture.md', NULL, 1700000000000)").run()
    const first = baseAttempt()
    const second = baseAttempt({ attempt_id: "at-2", phase: "merge", subject_key: "aggregator", session_id: null, created_at: 1_700_000_002_000, send_payload_json: '{"prompt":"merger input"}' })
    for (const row of [first, second]) {
      db.query("INSERT INTO llm_attempt VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)").run(
        row.attempt_id, row.consult_id, row.consult_kind, row.phase, row.round, row.subject_key, row.attempt_n, row.replacement_n,
        row.state, row.session_id, row.model_key, row.usage_json, row.error_json, row.rejected_text,
        row.created_at, row.sent_at, row.settled_at,
      )
      db.query("INSERT INTO llm_attempt_body VALUES (?1, ?2)").run(row.attempt_id, row.send_payload_json)
    }
    db.query("INSERT INTO spec_round VALUES ('ct_fixture', 0, '{\"total\":2,\"blocking\":1}', '{\"valid\":true}', '{}', 1700000002000)").run()
    db.query("INSERT INTO spec_decision VALUES ('ct_fixture', 0, 0, 'verdict', 'CONTINUE', NULL, 'CONTINUE', 'module', 1700000002100)").run()
    db.query("INSERT INTO ask_requests VALUES ('ask-1', 'ct_fixture', 'Need clarification?', 'Owner answer.', 1700000001500, 1700000001700)").run()

    const expectedPayloads = [first.send_payload_json, second.send_payload_json]
    expect(loadAttemptsForModel(db, "test/model-a", 0).map((row) => row.send_payload_json)).toEqual(expectedPayloads)
    const campaign = loadCampaignData(db, "fixture")
    expect(campaign.attempts.map((row) => row.send_payload_json)).toEqual(expectedPayloads)
    const views = await Promise.all(campaign.attempts.map(async (row) => ({ row, usage: usageFromJson(row.usage_json), reply: await replyForAttempt(row, campaign.attempts, async () => null) })))
    const html = renderCampaignHtml(campaign, views)
    db.close()

    expect(html).toContain('class="tree-phase"')
    expect(html).toContain("Round 0 context")
    expect(html).toContain("Clarify ask")
    expect(html).toContain("System prompt")
    expect(html).toContain("User prompt (full package)")
    expect(html).toContain("Reasoning")
    expect(html).toContain("Output")
    expect(html).toContain('data-template="leg-0-system"')
    expect(html).toContain("template.content.cloneNode")
  })
})
