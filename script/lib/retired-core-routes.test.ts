import { expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join, resolve } from "node:path"
import ts from "typescript"

const scriptRoot = resolve(import.meta.dir, "..")
const retired = new Set([
  "agent.role_tool_permissions", "ask.owner_heartbeat", "ask.plan_deliver_sweep",
  "attachment.prepare_for_model", "board.evaluate_turn_text", "comment_clarity.check",
  "comment_clarity.extract", "flow.approvals_export", "flow.audience", "flow.display",
  "flow.install_request", "flow.install_status", "flow.relay", "flow.revoke", "flow.target_scope",
  "gather.comment_result", "gather.context", "gather.detach", "gather.execute",
  "host.diagnose", "host.install_plan", "host.notice_vocabulary", "host.run_event_text",
  "host.startup_notice", "host.webfetch_result", "init.claim", "init.claim_handoff_attempt",
  "init.gate_tool_call", "init.get_handoff", "init.get_latest_handoff_for_project", "init.get_state",
  "init.hire_head_with_handoff", "init.increment_handoff_attempt", "init.list_pending_handoffs",
  "init.mark_handoff_delivered", "init.mark_handoff_failed", "init.resolve_phase", "init.save_global",
  "manager.concurrency_slots", "manager.get_task_by_session", "manager.heartbeat_provider",
  "manager.ingest_event", "manager.is_subagent_session", "manager.list_subagent_sessions",
  "manager.nodark_snooze", "manager.primary_session_evidence", "manager.provider_alive",
  "manager.register_provider", "manager.resolve_launch_substrate", "manager.run_tracer",
  "manager.set_artifacts_config", "manager.set_attachments_config", "manager.set_cadence_config",
  "manager.set_concurrency", "manager.set_module_config", "manager.set_provider_health",
  "manager.set_retention_config", "manager.set_substrate_config", "manager.set_worktrees_config",
  "manager.wake_parent_for_ask", "package.approved_versions", "persona.agent_surface",
  "persona.assembly_record", "persona.context_from_host_facts", "persona.delivery_invalidate",
  "persona.delivery_release", "persona.flows.revoke_version", "persona.material", "persona.tool_surface",
  "plugin_session.acknowledge", "plugin_session.deliver", "plugin_session.ingest", "plugin_session.recheck_ask",
  "plugin_session.register", "plugin_session.renew", "plugin_session.subscribe", "plugin_session.unregister",
  "policy.subscribe", "provider.tool_call", "provider.tools", "registry.resolve_active_identity",
  "rooms.hint_wait", "session.attachment_full", "session.attachment_thumbnail", "session.display_read",
  "session.display_watch", "session.enqueue_user_message", "session.identity", "session.scope_identity",
  "session.transcript_page", "session.transcript_watch", "sidekick.call_release", "sidekick.classify",
  "sidekick.comment_merge", "sidekick.comment_prepare", "spec.v2.control", "spec.v2.status",
  "status.line", "status.publish", "status.stamp", "work.spec_command",
])

function retiredNames(source: string): string[] {
  const names = source.match(/\w+(?:\.\w+)+/g) ?? []
  return [...new Set(names.filter(name => retired.has(name)))]
}

function property(object: ts.ObjectLiteralExpression, key: string): ts.Expression | undefined {
  for (const prop of object.properties) {
    if (ts.isPropertyAssignment(prop) && (ts.isIdentifier(prop.name) || ts.isStringLiteralLike(prop.name))
      && prop.name.text === key) return prop.initializer
  }
}

const coreIds = new Set(["prefrontal", "prefrontal-core"])
const coreIdConstants = new Set(["MODULE_ID", "LEGACY_MODULE_ID", "DEFAULT_MODULE_ID"])

function isCoreId(value: ts.Expression | undefined): boolean {
  return value !== undefined && (
    (ts.isStringLiteralLike(value) && coreIds.has(value.text))
    || (ts.isIdentifier(value) && coreIdConstants.has(value.text))
  )
}

function isLiteral(value: ts.Expression | undefined, text: string): boolean {
  return value !== undefined && ts.isStringLiteralLike(value) && value.text === text
}

function isEntorhinalLookup(path: string, identity: ts.ObjectLiteralExpression): boolean {
  // Entorhinal's deploy check keeps its bind only for the explicit enumerate call.
  const assignment = identity.parent
  if (path !== "check-folder-approval.ts" || !ts.isPropertyAssignment(assignment)) return false
  const options = assignment.parent
  const call = options.parent
  return ts.isObjectLiteralExpression(options) && property(options, "identity") === identity
    && ts.isCallExpression(call) && ts.isPropertyAccessExpression(call.expression)
    && call.expression.name.text === "call" && call.arguments[3] === options
    && isLiteral(call.arguments[0], "entorhinal") && isLiteral(call.arguments[1], "enumerate")
}

function markerLines(path: string, contents: string): number[] {
  const source = ts.createSourceFile(path, contents, ts.ScriptTarget.Latest, true)
  const lines: number[] = []
  function visit(node: ts.Node) {
    if (ts.isObjectLiteralExpression(node) && isLiteral(property(node, "harness"), "alfonso")
      && isCoreId(property(node, "session")) && !isEntorhinalLookup(path, node)) {
      lines.push(source.getLineAndCharacterOfPosition(node.getStart(source)).line + 1)
    }
    ts.forEachChild(node, visit)
  }
  visit(source)
  return lines
}

test("the route guard detects retired names and marker tuples, but allows the Entorhinal lookup", () => {
  expect(retiredNames('client.call("prefrontal", "session.scope_identity", {})')).toEqual(["session.scope_identity"])
  expect(markerLines("script.ts", 'const bind = { session: MODULE_ID, "harness": "alfonso" }')).toEqual([1])

  const options = '{ identity: { harness: "alfonso", session: "prefrontal" } }'
  expect(markerLines("check-folder-approval.ts", `client.call("entorhinal", "enumerate", {}, ${options})`)).toEqual([])
  expect(markerLines("check-folder-approval.ts", `client.call("prefrontal", "enumerate", {}, ${options})`)).toEqual([1])
})

test("production scripts do not name retired Core operations or bind the old Core marker", () => {
  const violations: string[] = []
  const paths = [...new Bun.Glob("**/*").scanSync({ cwd: scriptRoot })].sort()
  for (const path of paths) {
    if (/(^|\/)(?:tests?|__tests__|fixtures)\//.test(path)
      || /(^|\/)(?:test[-_][^/]+|[^/]+[._-](?:test|spec)\.[^/]+)$/.test(path)) continue

    const source = readFileSync(join(scriptRoot, path), "utf8")
    for (const name of retiredNames(source)) violations.push(`${path}: retired operation ${name}`)
    if (/\.(?:[cm]?[jt]sx?|jsonc?)$/.test(path)) {
      for (const line of markerLines(path, source)) violations.push(`${path}:${line}: old Core marker bind`)
    }
  }
  expect(violations).toEqual([])
})
