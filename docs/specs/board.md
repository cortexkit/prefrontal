# Board V3

Status: shipped. (`crates/prefrontal-core/src/rooms/types.rs`)

## Purpose
Board V3 gives a head a durable status surface, structured open-thread lanes, projected asks, projected work, and artifact pointers. Core serves and renders the tool. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-store/src/rooms.rs`)

## Vocabulary
Write lane: one of `asks`, `status`, `artifacts`, `work`, or `lanes` in the Rust wire vocabulary; tool updates still respect projection ownership. (`crates/prefrontal-core/src/rooms/types.rs`, `crates/prefrontal-core-module/src/dispatch.rs`)
Lane block: a `kind="lane"` block stored in the internal `lanes` lane and decoded independently so malformed neighbors remain opaque. (`crates/prefrontal-core-store/src/rooms.rs`, `crates/prefrontal-core/src/rooms/types.rs`)
Block kind: a free string on the wire; digest projection has explicit handling for `status`, `ask`, `show`, `work`, and `todos`, and preserves other kinds without a specialized digest branch. (`crates/prefrontal-core/src/rooms/types.rs`, `LiveBoardBlock`; `crates/prefrontal-core-store/src/rooms.rs`, `board_digest`)
Lane item state: `pending`, `active`, `done`, or `blocked`; only blocked items may carry waits. (`crates/prefrontal-core/src/rooms/types.rs`, `crates/prefrontal-core-store/src/rooms.rs`)
Lane caps: at most 20 live lanes and 25 items per lane. Prompt text targets are 40 characters per title, 100 per status, and 120 per item; the store deliberately allows 56, 140, and 160 respectively to avoid near-limit retries. The Rust contract test pins the persona/store caps. (`crates/prefrontal-core-store/src/rooms.rs`, `crates/prefrontal-runtime-tests/tests/it/persona_material_contract.rs`, `board_caps_match_personas_and_store`)
Wait reference state: `pending`, `terminal`, or `unknown`, computed for a typed reference at read time. (`crates/prefrontal-core/src/rooms/types.rs`, `crates/prefrontal-core-store/src/rooms.rs`)
`status.main`: the conventional live status block; its former `waits` property is rejected. (`crates/prefrontal-core-store/src/rooms.rs`)
Rotten wait: a projected wait whose `rotten` decoration is true; it remains agent-owned state rather than an automatic edit. (`crates/prefrontal-core/src/rooms/types.rs`)

## Surfaces
- The `board` tool accepts `verb=show|update`. Show renders state or named detail blocks. Update dispatches an op batch; the store applies the batch atomically. (`crates/prefrontal-core-module/src/dispatch/board.rs`, `board_update_is_atomic_and_detail_is_additive`)
- The Rust update dispatcher validates operations and refuses forged work projections. Ask and work blocks are generated from their owning ask and work-graph records, not authored through board updates. (`crates/prefrontal-core-module/src/dispatch/board.rs`, `board_post_rejects_forged_work_projection_blocks`)
- Runner-head calls use the head identity bound to the route. Board mutations also require positive primary-session evidence. (`crates/prefrontal-core-module/src/codemode_head_runtime.rs`, `route_as_head`; `crates/prefrontal-core-module/src/dispatch.rs`)
- Wire mutations are `board.post`, `board.retire`, `board.update` and `board.register_primary`; wire queries are `board.state` and `board.versions`. (`crates/prefrontal-core-module/src/dispatch.rs`)
- The dispatcher accepts either `session` or `sessionId` as the board owner session and rejects the retired `chat` lane with `chat_lane_retired`. (`crates/prefrontal-core-module/src/dispatch.rs`)
- `fleet.status` returns core-owned board status alongside residence and pending asks; clients join it to Entorhinal's identity half. (`crates/prefrontal-base/src/fleet_status.rs`)
- The module manifest collects board operations from `dispatch::manifest_operations` and serves them with module-managed concurrency. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-module/src/main.rs`)

## State
- `board` holds one row per agent with its operation sequence and counters. `board_lane` and `board_item` hold the lanes and their items, `board_block` holds the status and artifact blocks, and `board_change_log` records each change. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `board_request_receipt` keeps the outcome of each request by agent and send id. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- A partial unique index on `board_block` allows one live status block per agent. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `board_one_live_status`)
- The read shape carries vocabulary, served sequence, compatibility lanes, V3 lane blocks, projected blocks, counts, and health. (`crates/prefrontal-core/src/rooms/types.rs`)
- Work blocks are rendered from the work graph and are never written into the board event log. (`crates/prefrontal-core-store/src/rooms.rs`)

### Versions and cached reads

Every full `board.state` reply includes a short opaque `version`. Keep `servedSeq`
for event-log cursors, not cache validation: work and ask changes need not append
a board event. The `bv2-`-prefixed version fingerprints the serialized reply, excluding
`version` itself and the clock-derived fields listed below. It changes if and
only if the stored, rendered contents change (including `servedSeq`, digests,
health, work summary, and resolved lane/ask attachments). It replaces `bv1`,
whose broad source markers changed for unrendered peer traffic and research.
Unreferenced peer messages, consults and sidekick requests, ask renudge/delivery
bookkeeping, and worker progress that does not change a summary count do not
change the version. Referenced messages/replies, peer names, transitive item
waits, work readiness, ask content and attachments remain covered.

A bounded read-side cache retains at most 128 owner/view projections per store
handle, with a 16 MiB budget for serialized reply bytes (including non-wire fold
cursors and retirement metadata) plus marker, version and
key strings (and at most 128 map-entry metadata allocations). It stores boxed
serialized bytes, not unbounded typed JSON trees. Replacing an entry removes the
old entry first. If insertion would exceed either budget, all retained entries
are evicted; an individual reply exceeding the byte budget is served without
caching. Indexed fingerprints of source rows validate entries before use; these
may include unused fields and are internal invalidators, not public versions. Source changes may
require recomputing the projection, but cannot change its public version unless
the stable reply differs. Unchanged warm reads skip work/lane/ask construction,
digest generation and full-reply serialization. Cold reads (including the first
`board.versions` check after restart or eviction) populate the cache. No triggers
or write-path hooks, fan-out, or costs are added. Deterministically ordered
source rows and counts detect tied-timestamp edits and non-newest deletions.
Cache keys must include the store, owner identity and view options.

`workSummary` now counts durable state inside the same snapshot as the version,
not the work list's 24-hour completed-history display window. A terminal latest
execution is never running, including failed/cancelled executions without a
delivery. `awaiting_settle` counts distinct work items with a delivered terminal
execution still awaiting a settlement decision, using the work list's
`waiting=true` unfinalized execution predicates. Failures without delivery remain in the work
list's failed/cancelled buckets, not either board-summary count. Summary scope
still follows the owner's project directory, including other sessions' work.

`board.state {session, harness?, includeRetired?, ifVersion?}` returns exactly
`{unchanged: true, version}` when the supplied version matches. Otherwise it
returns the full state with `version` and the existing `servedSeq`. The comparison
and full projection use the same committed snapshot. A matching read does not
call the board builder on a warm validated cache entry. Keep separate cached views
for different `includeRetired` values: versions fingerprint the selected view.
`board.versions` checks the default (`includeRetired: false`) view.

`board.versions {sessions: ["session-a", "session-b"], harness?}` accepts at most
64 nonempty session strings (an empty batch is allowed; harness defaults to
`opencode`). It returns `{boards: [...]}` in input order, retaining duplicates.
Each entry is either `{session, version}` or `{session, error: {code, message}}`.
Each board has the same caller/owner authorization and refusal code as a
`board.state` read on the same route. A refusal never drops the entry. The phone's
daemon-attested operator route can check multiple owners; a session-bound route
cannot use the batch to bypass its single-board identity gate. The operation is
a query on the same carrier family and manifest as `board.state`.

Versions intentionally exclude the passage of time. Clients age these fields
locally between versions using the timestamps served in the cached state:

| Clock-derived value | Source in the reply | Rule |
| --- | --- | --- |
| Projected ask `props.ageMs` | `props.askedAt` | `max(0, now - askedAt)` |
| Lane wait `rotten` | `ref_terminal_at_ms`, `last_idle_transition_ms`, `ref_state` | `ref_state` is terminal, `now - ref_terminal_at_ms > 60 minutes`, and `last_idle_transition_ms > ref_terminal_at_ms` |

`last_idle_transition_ms` is additive and omitted when no turn anchor exists.
These are the only clock-derived fields built by `board.state`. The reply also
carries lane `updated_at_ms`, item `changed_at_ms`, wait `since_ms`, and the
resolved item `eta_ms`, so clients can compute their own lane age, wait age and
overdue/ETA display without fetching a new board. `board.update` returns only
the per-op results and `refused_count`. Reminders about stale items come from
Basal's board-hygiene flow, not from the board.

A blocked item waiting on `ask:`, `work:`, `consult:`, `item:`, or a `flow:`
instance with a scheduled `next_fire_at_ms` uses the target's due time when it
has one. Lane replacements and item patches store a valid `eta` or `eta_ms` as
a fallback, and a note on the update indicates whether the wait or the fallback
supplies the current due time. Invalid fallback inputs are discarded for these
waits. Other states and wait kinds keep manual ETA rules.
An ask is due at its filing time plus the global `notices.decision_wait_minutes`
delay used by the user decision-wait notice. An item wait follows its target's
resolved due time, with cycles yielding no due time. A scheduled flow is due at
its next fire time, without the six-hour manual ETA cap; a flow without a next
fire time keeps manual ETA rules. Work and consult waits use
the stall monitor's indexed deadline snapshot, updated only when its resolved
clock changes and removed when monitoring ends or is suppressed. A spec campaign
(a multi-part job the `work` tool plans and then runs as separate worker
tasks, its slices) has no deadline of its own once its slices are running; each
slice is monitored separately.
Without a snapshot, those waits use a stored fallback if present. An item that
reaches such work through another item takes the fallback of the item that waits
on the work directly, never its own. Board reads
never parse run records to infer a deadline. A returned `eta_ms` is accompanied by
`eta_source: "manual" | "wait"`; items without a due time omit both fields.
Board-hygiene ETA-passed nudges do not apply to wait-derived due times.

Full, unchanged and batch replies captured from a test-created empty primary
board with fixed inputs are in `test-vectors/board-versions-v2/`.
The batch also includes a refused missing board; the fixture test compares the
live replies and verifies their SHA-256 hashes.

## Lifecycle
1. A primary's first read returns an empty board shape without persistence; a mutating operation creates the board room. (`crates/prefrontal-core-store/src/rooms.rs`)
2. A whole-lane update validates and writes one lane block, and read projection independently decodes every live lane block. (`crates/prefrontal-core-store/src/rooms.rs`)
3. A caller's wait names only its `ref`; a blocked item without one, or a wait that sends `on`, is refused by name. Core derives `on`, the label readers show, from the ref: `ask:` is `user`, `work:` is `worker`, `consult:` is `athena`, `peer:` and `item:` are the agent's registry name, `flow:` is a short name for the watcher template (`timer`, `github`, `git`, `file`, `ci`, else `flow`), and `external:` is `external`. (`crates/prefrontal-core-store/src/rooms.rs`, `wait_label`)
4. Restating an unchanged item and wait ref preserves its original `since_ms`; changing the ref starts a new age. (`crates/prefrontal-core-store/src/rooms/board_owner/lanes/items.rs`)
5. Wait references resolve `ask:`, `work:`, `consult:`, `artifact:`, `peer:`, `item:`, `flow:`, `external:` and legacy `pm:` targets into state and optional display decoration. The agent that a `peer:` wait names, or that owns the item of an `item:` wait, can decline it with a reason (`{op:"decline",ref:"item:<waiting agent>/<waiting item>",reason}`); the wait then ends as declined. A `flow:` wait ends when the flow resolves it or when the flow ends first; an `external:` wait requires an eta. An agent can wait on its own copies of templates and packages, on a flow that has delivered to it, and on a flow that it wrote itself and that Automations reports as approved and enabled (`crates/prefrontal-core-module/src/fleet_share/board.rs`, `note_own_flows`). A new wait on a question to the person that another agent filed is refused, and the refusal names what to wait on instead (`crates/prefrontal-core-store/src/rooms/board_owner/ask_wait.rs`). (`crates/prefrontal-core-store/src/rooms.rs::resolve_lane_ref`, `crates/prefrontal-core-store/src/rooms_flow_wait.rs`) An `item:` ref names the item by its id alone; for a Fonso on another computer it names the Fonso, too: `item:<name>/<item_id>`. Core stores and returns the full `item:<agent_id>/<item_id>`.
   A pending `ask:` wait also carries `ref_unreadable: true` when the board owner's ask tool would not show that ask (it is neither from the owner's current head session, nor a parent-session ask addressed to it, nor a user ask the owner agent owns). The field is omitted otherwise and does not change `ref_state`. (`crates/prefrontal-core-store/src/rooms/board_agent_read/waits.rs::LaneRender::item`, `crates/prefrontal-core-store/src/ask/ownership.rs::ask_visible_to_head`)
6. Lanes with a wait on an ask sort before other lanes, then newer updates sort first. (`crates/prefrontal-core-store/src/rooms.rs::decode_lane_blocks`)
7. Ask blocks are projected from pending asks and refreshed from ask lifecycle state on every board read. (`crates/prefrontal-core-store/src/rooms.rs`)
8. Work blocks project graph status and dependencies, retaining only the most recent terminal items in the live view. (`crates/prefrontal-core-store/src/rooms.rs`)
9. The board liveness pass records each primary session's busy/idle flips durably and publishes session liveness. Those flips feed a wait's `rotten` flag, which marks a wait whose ref ended before the owner's session last went idle: the owner had a turn after the wait ended and did not clear it. It sends no prompt: core has no board staleness nudge, and Basal's board-hygiene flow nudges per item. (`crates/prefrontal-core-module/src/manager_runtime.rs::run_board_liveness_pass`)
10. Fleet overview reads the newest live status block from the materialized projection and falls back to folding events only when the projection marker is missing. (`crates/prefrontal-core-store/src/rooms.rs`)

## Item notices

- Existing prompt notices for work delivery, failure or cancellation, ask answers or dismissal, consult completion, and peer replies look up waits on the recipient's own live board at notice-render time. Each matching item gains `Board: lane "<title>", item "<text>" waits on this. Update it: done, active, or a new wait.` Unreferenced targets do not change the notice. No item state changes automatically. (`crates/prefrontal-runners/src/board_notices.rs`)
- Artifact publication remains a public projection event, not a new prompt notice. Artifact waits still render terminal when published. (`crates/prefrontal-ground/src/attachments/runtime.rs`, `crates/prefrontal-core-store/src/rooms.rs::resolve_lane_ref`)
- On the wire, `lanes` holds the lane summaries and `laneBlocks[].items` a typed array. A board has at most 20 live lanes and a lane at most 25 items; clients display all of them. (`crates/prefrontal-core/src/rooms/types.rs`, `crates/prefrontal-runtime-tests/tests/it/board_wire_v3.rs`)

## Invariants
- `a_runner_heads_peer_send_and_board_update_run_as_the_head` exercises the tool route and a real board update. (`crates/prefrontal-core-module/src/runner_head_tool_runtime_tests.rs`)
- Producer wire shape and lenient lane decoding are pinned by `board_wire_v3_fixture_is_producer_minted_and_decodes_lanes_leniently`. (`crates/prefrontal-runtime-tests/tests/it/board_wire_v3.rs`)
- Atomic update and additive detail behavior are pinned by `board_update_is_atomic_and_detail_is_additive`. (`crates/prefrontal-core-module/src/dispatch/board.rs`)
- Graph ownership is pinned by `board_post_rejects_forged_work_projection_blocks`. (`crates/prefrontal-core-module/src/dispatch/board.rs`)
- Chat retirement is pinned by `board_post_refuses_the_retired_chat_lane_with_a_typed_code`. (`crates/prefrontal-core-module/src/dispatch/board.rs`)

## Failure modes and recovery
- A missing projection marker causes a logged event-fold fallback instead of an empty fleet status. (`crates/prefrontal-core-store/src/rooms.rs`)
- A malformed lane element remains opaque and does not hide valid sibling lanes. (`crates/prefrontal-core/src/rooms/types.rs`)
- Unknown or malformed typed references project `ref_state=unknown`; no wait is silently treated as pending. (`crates/prefrontal-core-store/src/rooms.rs`)
