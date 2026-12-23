import { SubcClient } from "@cortexkit/subc-client"
import { Database } from "bun:sqlite"
import { homedir } from "node:os"
import { join } from "node:path"
import { prefrontalDataDirectory } from "./prefrontal-identity"

export type TranscriptPart = Record<string, unknown>
export type TranscriptTurn = {
  ordinal?: number
  role?: string
  parts?: TranscriptPart[]
  createdAtMs?: number
  completedAtMs?: number
  usage?: Record<string, unknown>
  tokenCount?: number
}

export type RunnerRoute = { runner: string; harness: string; session: string }
export type RunnerOverride = Pick<RunnerRoute, "runner" | "harness">
type ReadRequest = { limit: number; max_bytes: number; from_ordinal?: number }
type ReadCall = (route: RunnerRoute, params: ReadRequest) => Promise<unknown>

const MAX_PAGE_BYTES = 2 * 1024 * 1024
const AUDIT_PAGE_LIMIT = 100
const MAX_AUDIT_PAGES = 64

function brocaSession(session: string): string {
  return session.startsWith("alfonso:") ? session : `alfonso:${session}`
}

export function resolveRunnerRoute(db: Database, session: string): RunnerRoute {
  // Ownership facts keep the runner's bound session id, including the prefix
  // that prefrontal omits in its attempt and worker records.
  if (db.query("SELECT 1 FROM sqlite_schema WHERE name = 'attribution_fact' AND type = 'table'").get()) {
    const match = db.query(`
      SELECT json_extract(subject_key, '$.runner') AS runner,
             json_extract(subject_key, '$.harness') AS harness,
             json_extract(subject_key, '$.session') AS session
      FROM attribution_fact
      WHERE json_extract(subject_key, '$.kind') = 'session'
        AND json_extract(subject_key, '$.session') IN (?1, ?2)
      ORDER BY (json_extract(subject_key, '$.session') = ?1) DESC, seq DESC
      LIMIT 1
    `).get(session, brocaSession(session)) as RunnerRoute | null
    if (match) return match
  }

  // Older consult and one-shot session IDs predate the ownership ledger.
  const unwrapped = session.replace(/^alfonso:/, "")
  if (unwrapped.startsWith("consult-") || unwrapped.startsWith("oneshot-")) {
    return { runner: "broca", harness: "broca", session: brocaSession(session) }
  }
  throw new Error(`No runner recorded for session ${session}; specify --runner and --harness with the runner's session ID.`)
}

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined
}

function finiteNumber(...values: unknown[]): number | undefined {
  return values.find((value): value is number => typeof value === "number" && Number.isFinite(value))
}

function ordinal(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0
}

function textPart(text: string): TranscriptPart {
  return { type: text.trimStart().startsWith("<system-reminder>") ? "injected" : "text", text }
}

function projectPart(value: unknown, index: number): TranscriptPart | undefined {
  if (typeof value === "string") return textPart(value)
  const part = record(value)
  if (!part) return undefined
  switch (part.type ?? part.kind) {
    case "tool_call": {
      const name = part.name ?? part.tool_name
      return { type: "tool", tool: typeof name === "string" && name ? name : "unknown", arguments: JSON.stringify(part.input ?? {}) }
    }
    case "tool_result": {
      const result = part.content ?? part.output ?? null
      const content = typeof result === "string" ? result : JSON.stringify(result)
      return { type: "tool", content, byteCount: Buffer.byteLength(content), isError: (part.is_error ?? part.isError) === true }
    }
    case "reasoning":
      return typeof part.text === "string" ? { type: "reasoning", text: part.text } : undefined
    case "injected":
    case "system-reminder": {
      const text = part.text ?? part.content
      return typeof text === "string" ? { type: "injected", text } : undefined
    }
    case "text":
    case "text_with_state":
    case undefined:
      return typeof part.text === "string" ? textPart(part.text) : undefined
    case "file":
    case "artifact": {
      const artifact = record(part.artifact) ?? part
      const descriptor: TranscriptPart = { type: "file", partIndex: index }
      for (const [name, snake] of [["mime", "mime"], ["filename", "filename"], ["attachmentId", "attachment_id"],
        ["artifactId", "artifact_id"], ["title", "title"], ["byteCount", "byte_count"], ["width", "width"], ["height", "height"],
        ["sealed", "sealed"]]) {
        const field = artifact[name] ?? artifact[snake] ?? part[name] ?? part[snake]
        if (typeof field === "string" || typeof field === "number" || typeof field === "boolean") descriptor[name] = field
      }
      return descriptor
    }
    default:
      // Opaque parts can contain signatures or media bytes, not report text.
      return undefined
  }
}

function projectMessage(value: unknown): TranscriptTurn {
  const row = record(value)
  const message = record(row?.message)
  if (!row || !ordinal(row.ordinal) || !message) throw new Error("session.read returned a malformed message")
  const nativeSynthetic = message.type === "synthetic"
  const role = nativeSynthetic ? "synthetic" : message.role ?? row.role
  if (typeof role !== "string") throw new Error("session.read returned a message without a role")
  const body = message.content ?? message.parts
  const parts = nativeSynthetic && typeof message.text === "string"
    ? [textPart(message.text)]
    : Array.isArray(body) ? body.map(projectPart).filter((part): part is TranscriptPart => part !== undefined) : []
  return {
    ordinal: row.ordinal,
    role,
    parts,
    createdAtMs: finiteNumber(row.created_at_ms, row.createdAtMs, row.written_at, message.created_at_ms, message.createdAtMs),
    completedAtMs: finiteNumber(row.completed_at_ms, row.completedAtMs, message.completed_at_ms, message.completedAtMs),
    usage: record(row.usage ?? message.usage),
    tokenCount: finiteNumber(row.token_count, row.tokenCount, message.token_count, message.tokenCount),
  }
}

function decodePage(value: unknown) {
  const envelope = record(value)
  if (envelope?.error) {
    const error = record(envelope.error)
    throw new Error(`${error?.code ?? "session.read"}: ${error?.message ?? JSON.stringify(envelope.error)}`)
  }
  const page = record(envelope?.result ?? envelope)
  if (!page || !Array.isArray(page.messages)) throw new Error("session.read did not return a message page")
  const next = page.next_from_ordinal ?? page.nextFromOrdinal
  if (next != null && !ordinal(next)) throw new Error("session.read returned a malformed next_from_ordinal")
  return { turns: page.messages.map(projectMessage), next, incarnation: page.incarnation, version: page.history_version }
}

export function createRunnerTranscriptSource({
  projectRoot = process.cwd(),
  resolve = (session: string) => {
    const db = new Database(join(prefrontalDataDirectory(homedir()), "store.db"), { readonly: true })
    try {
      return resolveRunnerRoute(db, session)
    } finally {
      db.close()
    }
  },
  call,
}: { projectRoot?: string; resolve?: (session: string) => RunnerRoute; call?: ReadCall } = {}) {
  let connection: Promise<SubcClient> | undefined
  const read: ReadCall = call ?? (async (route, params) => {
    connection ??= SubcClient.connect({ connectionFile: join(homedir(), ".local/share/cortexkit/run/subc-connection.json") })
      .catch((error) => { connection = undefined; throw error })
    return (await connection).call(route.runner, "session.read", params, {
      identity: { project_root: projectRoot, harness: route.harness, session: route.session },
      timeoutMs: 10_000,
    })
  })

  async function readPage(route: RunnerRoute, params: ReadRequest) {
    try {
      return decodePage(await read(route, params))
    } catch (error) {
      const code = record(error)?.code
      const message = error instanceof Error ? error.message : String(error)
      if (code === "scope_owner_mismatch" || message.endsWith("only the session's owner may do this")) {
        const reason = typeof code === "string" ? `${code}: ${message}` : message
        throw new Error(`${route.runner} doesn't admit operator reads for this session yet (${reason})`, { cause: error })
      }
      throw error
    }
  }

  return {
    async readTail(session: string, limit: number, override?: RunnerOverride): Promise<TranscriptTurn[]> {
      const route = override ? { ...override, session } : resolve(session)
      return (await readPage(route, { limit, max_bytes: MAX_PAGE_BYTES })).turns
    },
    async readAll(session: string): Promise<TranscriptTurn[]> {
      const route = resolve(session)
      let from = 0
      let snapshot: { incarnation: unknown; version: unknown } | undefined
      const turns: TranscriptTurn[] = []
      // Range reads follow inclusive, forward cursors; the tail page cannot
      // recover the omitted early turns of a long session.
      for (let i = 0; i < MAX_AUDIT_PAGES; i += 1) {
        const page = await readPage(route, { from_ordinal: from, limit: AUDIT_PAGE_LIMIT, max_bytes: MAX_PAGE_BYTES })
        if (snapshot && (snapshot.incarnation !== page.incarnation || snapshot.version !== page.version)) {
          throw new Error("session.read history changed while paging")
        }
        snapshot ??= page
        turns.push(...page.turns)
        if (page.next == null) return turns.sort((left, right) => (left.ordinal ?? 0) - (right.ordinal ?? 0))
        if (page.next <= from) throw new Error("session.read cursor did not advance")
        from = page.next
      }
      throw new Error("session.read exceeded the audit page limit")
    },
  }
}
