import { SubcCallError } from "@cortexkit/subc-client"
import { Database } from "bun:sqlite"
import { expect, test } from "bun:test"
import { createRunnerTranscriptSource, resolveRunnerRoute } from "./runner-transcript"

test("uses the bound route for each recorded head, worker and sidekick", () => {
  const db = new Database(":memory:")
  try {
    db.exec("CREATE TABLE attribution_fact (seq INTEGER PRIMARY KEY, subject_key TEXT NOT NULL)")
    const insert = db.query("INSERT INTO attribution_fact(subject_key) VALUES (?1)")
    const head = { runner: "thalamus-harness", harness: "opencode2", session: "head-session" }
    const worker = { runner: "broca", harness: "broca", session: "alfonso:bg_worker" }
    const sidekick = { runner: "thalamus-harness", harness: "opencode2", session: "alfonso:sidekick-reader" }
    for (const route of [head, worker, sidekick]) insert.run(JSON.stringify({ kind: "session", ...route }))
    expect(resolveRunnerRoute(db, "head-session")).toEqual(head)
    expect(resolveRunnerRoute(db, "bg_worker")).toEqual(worker)
    expect(resolveRunnerRoute(db, "sidekick-reader")).toEqual(sidekick)
    expect(resolveRunnerRoute(db, "alfonso:bg_worker")).toEqual(worker)
    expect(resolveRunnerRoute(db, "consult-archived")).toEqual({ runner: "broca", harness: "broca", session: "alfonso:consult-archived" })
    expect(resolveRunnerRoute(db, "alfonso:oneshot-archived")).toEqual({ runner: "broca", harness: "broca", session: "alfonso:oneshot-archived" })
    expect(() => resolveRunnerRoute(db, "unknown")).toThrow("specify --runner and --harness")
  } finally {
    db.close()
  }
})

test("an explicit runner and harness bind the exact session without a ledger lookup", async () => {
  const source = createRunnerTranscriptSource({
    resolve: () => { throw new Error("override must not read the store") },
    call: async (route, params) => {
      expect(route).toEqual({ runner: "thalamus-harness", harness: "opencode2", session: "head-session" })
      expect(params).toEqual({ limit: 3, max_bytes: 2_097_152 })
      return { result: { messages: [{ ordinal: 11, written_at: 12, message: { type: "synthetic", text: "continued after restart" } }] } }
    },
  })
  expect(await source.readTail("head-session", 3, { runner: "thalamus-harness", harness: "opencode2" })).toMatchObject([
    { ordinal: 11, createdAtMs: 12, role: "synthetic", parts: [{ type: "text", text: "continued after restart" }] },
  ])
})

test("an audit starts at ordinal zero and follows the runner's forward cursor", async () => {
  const requests: Array<number | undefined> = []
  const source = createRunnerTranscriptSource({
    resolve: (session) => ({ runner: "broca", harness: "broca", session: `alfonso:${session}` }),
    call: async (route, params) => {
      expect(route.session).toBe("alfonso:consult-fixture")
      requests.push(params.from_ordinal)
      return { result: {
        history_version: 3,
        incarnation: "same",
        next_from_ordinal: params.from_ordinal === 0 ? 7 : null,
        messages: [{ ordinal: params.from_ordinal, message: { role: "assistant", content: [{ type: "text", text: `reply ${params.from_ordinal}` }] } }],
      } }
    },
  })
  expect((await source.readAll("consult-fixture")).map((turn) => turn.parts?.[0]?.text)).toEqual(["reply 0", "reply 7"])
  expect(requests).toEqual([0, 7])
})

test("Broca tool-route captures keep model input, tool results and the final answer separate", async () => {
  const capture = (name: string) => Bun.file(new URL(`../../test-vectors/broca-tool-routes-1128/${name}`, import.meta.url)).json()
  const source = createRunnerTranscriptSource({
    resolve: (session) => ({ runner: "broca", harness: "broca", session }),
    call: async ({ session }) => capture(`${session}.reply.json`),
  })
  const completed = await source.readAll("session_read")
  expect(completed.map(({ role }) => role)).toEqual(["user", "assistant", "tool", "assistant"])
  expect(completed[1]?.parts?.[0]).toMatchObject({ type: "tool", tool: "read" })
  expect(JSON.parse(String(completed[1]?.parts?.[0]?.arguments))).toEqual({ path: "notes.txt", machine: "laptop" })
  const success = completed[2]?.parts?.[0]
  expect(success).toMatchObject({ type: "tool", isError: false })
  expect(JSON.parse(String(success?.content))).toEqual({ kind: "text", text: "file contents\nRan on laptop." })
  const error = completed[2]?.parts?.[2]
  expect(error).toMatchObject({ type: "tool", isError: true })
  expect(JSON.parse(String(error?.content))).toMatchObject({ kind: "error", code: "outcome_unknown" })
  expect(completed[3]?.parts).toEqual([{ type: "text", text: "done" }])

  const interrupted = await source.readAll("interrupted_session_read")
  expect(interrupted.map(({ role }) => role)).toEqual(["user", "assistant", "tool"])
  const unsent = interrupted[2]?.parts?.[1]
  expect(unsent).toMatchObject({ type: "tool", isError: true })
  expect(JSON.parse(String(unsent?.content))).toEqual({
    kind: "error", message: "tool not run: the run was interrupted before this call was dispatched",
  })

  const answeredError = await source.readAll("session_read_answered_error")
  expect(answeredError.map(({ role }) => role)).toEqual(["user", "assistant", "tool", "assistant"])
  const answered = answeredError[2]?.parts?.[0]
  expect(answered).toMatchObject({ type: "tool", isError: true })
  expect(JSON.parse(String(answered?.content))).toMatchObject({
    kind: "error", code: "permission_denied", detail: '{"path":"notes.txt"}',
    message: "The target could not read the notes.\n\nRan on laptop.",
  })
  expect(answeredError[3]?.parts).toEqual([{ type: "text", text: "done" }])
})

test("tool-result-cut-v1 preserves the output and error flag in tail and complete transcripts", async () => {
  for (const cut of ["on", "off"]) {
    const capture = await Bun.file(new URL(`../../test-vectors/broca-reader-checks/tool-result-cut-v1/cut-${cut}.entries.json`, import.meta.url)).json()
    const source = createRunnerTranscriptSource({
      resolve: (session) => ({ runner: "broca", harness: "broca", session }),
      call: async () => capture,
    })
    const turns = await source.readAll("tool-result-cut")
    expect(await source.readTail("tool-result-cut", 4)).toEqual(turns)
    expect(turns.map(({ role }) => role)).toEqual(["user", "assistant", "tool", "assistant"])
    const result = turns[2]?.parts?.[0]
    expect(result).toMatchObject({ type: "tool", isError: cut === "off" })
    const output = JSON.parse(String(result?.content))
    if (cut === "on") {
      expect(output).toEqual({ kind: "text", text: "\n".repeat(2000) + "[The runner cut this result: 1 more lines (65537 bytes) were left out.]" })
    } else {
      expect(output).toMatchObject({ kind: "error", code: "tool_result_too_large" })
    }
    expect(turns[3]?.parts).toEqual([{ type: "text", text: "done" }])
  }
})

test("owner-only read refusal names the runner and keeps the original reason", async () => {
  const source = createRunnerTranscriptSource({
    resolve: (session) => ({ runner: "thalamus-harness", harness: "opencode2", session }),
    call: async () => {
      throw new SubcCallError("terminal", "managed call failed: only the session's owner may do this", "scope_owner_mismatch")
    },
  })
  await expect(source.readTail("head-session", 4)).rejects.toThrow(
    "thalamus-harness doesn't admit operator reads for this session yet (scope_owner_mismatch: managed call failed: only the session's owner may do this)",
  )
})

test("an audit cannot join pages from different history versions or follow a non-advancing cursor", async () => {
  const source = (change: boolean) => createRunnerTranscriptSource({
    resolve: (session) => ({ runner: "broca", harness: "broca", session }),
    call: async (_route, params) => ({ result: {
      history_version: change ? params.from_ordinal : 0,
      incarnation: "same",
      next_from_ordinal: 1,
      messages: [],
    } }),
  })
  await expect(source(true).readAll("session")).rejects.toThrow("history changed while paging")
  await expect(source(false).readAll("session")).rejects.toThrow("cursor did not advance")
})
