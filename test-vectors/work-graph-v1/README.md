# work.graph v1.7: how a consult or campaign ran

These samples are captured through core's real management request path: the daemon-stamped route admission, manager dispatch, SQLite reader queries, and the reply builder. Their rows are synthetic and deterministic (`prefrontal_core_store::work_graph_fixtures`). There are no model transcripts or live-store contents. The phone app can pin the JSON bytes with `SHA256SUMS`; the paths are relative to this folder.

Sample set v1.5 adds owner-paused executions to v1.4's node shape. The folder remains `work-graph-v1`; the reply's opaque `version` is a content digest, not this sample-set version.

Sample set v1.6 adds optional `runState` and `pausedTotalMs` on worker execution nodes without changing existing fields. The real-handler fixture uses a fixed test clock (`work_graph_fixtures::T + 100_000`) so current-pause durations and graph digests are deterministic. Production uses wall time.

Sample set v1.7 adds the optional `failure` on worker execution nodes.

`runState` is absent when core has no recorded run evidence, including legacy OpenCode and Pi workers without worker-turn records. Readers then retain their existing display. The state samples are `run-state-running.json`, `run-state-research.json`, `run-state-answer.json`, and `paused-campaign.json` (two pause episodes).

## Request and admission

`work.graph` is a read-only query with the same admission as `agent.details`: the daemon-attested `reserved:callosum` carrier plus a nonempty `fed-phone:` harness. Other routes, including agents, a spoofed phone harness on a `Direct` carrier, other carriers, and an empty fingerprint, receive `operator_carrier_required`.

Params: `{id}`, where `id` is a consult id (`ct_…`) or a spec campaign id (also `ct_…`). An unknown id receives `work_not_found`. An empty id, another type, or an unknown field receives `invalid_request`.

Poll it; there is no watch. Compare `version` to the version from the previous poll. The version is opaque and changes when any node, the title, or the root state changes. It is computed over every node, including nodes a truncated reply omits.

## Reply

```
{ id, kind: "consult"|"campaign", title, state, version,
  nodes: [ { id, kind, label, state, startedAtMs?, endedAtMs?, pausedAtMs?, pausedReason?, model?, variant?,
              runState?: {state: "running"|"waiting"|"paused", sinceMs, waitingOn?: "answer"|"research"}, pausedTotalMs?,
              session: {runner, harness, session} | null, parents: [node ids], group?, detail?, failure?,
             replaced?: {code: string, cause?: string} } ],
  truncated?: true, total? }
```

- `id` is opaque and stable across polls. Merge nodes by it.
- `group`, when present, names the round or slice node that contains this step.
  It is separate from `parents`, which describe execution dependencies. Campaign
  seats, ruling application, regather, discussion and aggregate steps use their
  stored round; convergence decisions use the round stored when the ask was
  filed. Historical decisions without a stored round omit `group` and retain
  their previous dependency. Slice executions name their slice or verifier node.
  Steps outside a group omit the field. Do not infer membership from node ids.
  A group node can be outside a truncated reply; display such steps ungrouped
  until the group is available.
- `label` is human-readable and at most 59 characters. It does not repeat the node's model; display `model` separately when needed. Round and seat numbers start at 1; stored rounds start at 0, so the stored round 0 is `Round 1`. A retry or replacement of a step is its own node with the same `parents` and a label ending `· attempt N`. Only the last attempt of a step is a parent of later steps; the attempts it replaced are dead ends with no children.
- `model` is `provider/model` and `variant` is the requested effort, when stored.
- `session`, when present, is exactly `{runner, harness, session}`, the same ref `agent.details` returns. Open it through Thalamus as for a worker. It is `null` when the step ran in no model session (rounds, slices, asks and mint rows), or when core holds no Entorhinal registration receipt for that session.
- `detail` is optional: one short plain line, such as `2 of 2 seats`, `failed: provider refused`, `relaunched`, `answered`, or `waiting for an answer`. It is never an error dump. Failure details carry only a stored error code.
- `failure` is present on every worker execution node with `state: "failed"`, and on no other node: a plain sentence that says why the worker failed, and after it what is known about the cause, such as the provider's code and the HTTP status, when there is something. Show the first sentence and let a person copy the whole. It has at most 600 Unicode scalars and never names a run, a session, an account or a task. `campaign-slices-masons.json` has one with a known cause, `delivered-revived-slice.json` one without.
- `replaced` is present only on superseded attempt nodes with a stored error code. It copies the stored `code` and optional string `cause` verbatim, never `message`. These strings are open vocabulary: consumers must tolerate unknown values, and must not parse `detail` to recover them. The existing `detail` text is unchanged for older consumers.
- Omitted `startedAtMs` or `endedAtMs` means unknown or not yet; it is never zero.
- An owner-paused execution has `state: "paused"` and `pausedAtMs`, plus the owner's `pausedReason` when nonempty (at most 200 Unicode scalars). Other states omit both fields. A paused execution keeps its registered `session`, so its transcript can still be opened. After resuming, the same execution reports its underlying task state again.
- `runState`: on worker execution nodes, what the worker is doing now. `running`: a model run is live. `waiting`: the execution is open but no run is live, for example between turns; `waitingOn` says why when core knows it: `answer` (its question to its head is unanswered) or `research` (a sidekick lookup it started is still running). `paused`: its owner paused it. `sinceMs` is when the current state began. Absent when core has no run evidence.
- `pausedTotalMs`: the total time the execution has spent paused, across every pause and including a current one up to now. Subtract it from the time since start to show active time.
- Slice and verifier clocks use their latest execution's start and finish, excluding earlier executions and the owner's wait to settle. A live execution has no end time.
- Execution clocks span the immutable first start to the last finish, including the gaps between delivery and a follow-up revival; they are not a sum of active run time. A revival still resets the task's current-leg start for admission checks, but never its first start. Historical first starts are recovered from `substrate_run_json.mason_initial_started_at`, retained pre-upgrade delivery run anchors, and the run timestamp encoded in `notify-<task>-r<start>` or `abort-<task>-r<start>` effect IDs (including retained effect tombstones). Delivery and effect timestamps equal to task creation do not establish a start unless `mason_initial_started_at` confirms it: those timestamps can fall back to the creation time. Without evidence of revival, the stored current start is the first start. If stored history shows a result before the current start, an older run start, or a follow-up prompt, but no trustworthy earlier start survives, `startedAtMs` is omitted: do not display a duration from the current leg alone. The execution nodes and `N runs` detail remain visible. Historical recovery is limited by retained evidence; fully pruned history cannot establish that a revival happened.
- Nodes are in start order: `startedAtMs`, or for a step that has not started, when it was created; ties are broken by id. When there are more than 1000 nodes, the reply has the first 1000 in that order, plus `truncated: true` and `total`. A kept node's `parents` may then name an omitted node; skip edges to unknown ids.

Consumers must tolerate kinds and fields they do not know.

## Kinds

Consult (`kind: "consult"`):

| kind | What it is |
|---|---|
| `classify` | the model call that classified the question |
| `gather` | the evidence gather |
| `seat` | one panel member's verdict in one round |
| `reader` | an evidence request the panel asked for between rounds |
| `increment` | the deterministic evidence increment rendered into the next round's prompts; never a model session |
| `synthesis` | the final synthesis (for a split consult, one per part plus one over the parts) |
| `partition` | one part of a split consult; that part's gather, seats and synthesis hang beneath it |

Between consult rounds, the next round's seats have one parent: `Evidence increment · round N`. That increment's parents are the preceding round's seats and any model readers that fetched evidence after them. With no model readers, only the seats are parents. Readers keep their own model/session references when registered; the increment has neither. Rendering has no stored timestamp, so increment nodes omit start/end times and sort immediately before the seats they feed. An increment is done once a next-round seat has been sent; otherwise it is pending (or skipped if the consult ended). Synthesis joins from the last round's seats.

V1 campaign (`kind: "campaign"`, ids `ct_…`):

| kind | What it is |
|---|---|
| `classify`, `gather` | as for a consult; `gather` also covers a round's targeted regather |
| `clarify` | a clarifying question asked of the head before the rounds |
| `plan` | the planner (older named campaigns only) |
| `round` | a summary of one panel round. `detail` is `N of M seats`; later seats depend directly on the preceding model steps, not this summary. A spec campaign can store the next round's panel before it knows whether that round will run; once the campaign has run as many rounds as its cap, such a round has no node, and later decisions hang from the last step that ran |
| `seat` | one panel member in a round |
| `discussion` | a member's discussion turn (older named campaigns only) |
| `aggregate` | the round aggregator, its continuations, ruling application, or the mint-only aggregator |
| `decision` | a head or user decision point (convergence decision, slice dispatch, plan approval, …) |
| `mint` | the slice plan model call and the minted graph |
| `slice` | one minted slice |
| `verify` | a slice's verifier (or the R3 whole-change verifier) |
| `execution` | one mason run under a slice or verifier, one node per run or relaunch |

The spec aggregator is a model session after its round's seats and before the next panel. A targeted regather, when present, follows that aggregator and is the next seats' only parent. Without regather the seats depend directly on the preceding aggregator. A refire's ruling-application model pass runs before the first panel, not beside its seats. No extra model pass is invented for ordinary round rulings.

## States

Every node and the root have one of `pending`, `running`, `paused`, `delivered`, `done`, `failed`, `cancelled`, `skipped`. On an unfinished slice or verifier, `running` means an execution is live and not owner-paused; `paused` means an execution is owner-paused and none is running. Group summaries prefer running over paused, and paused over pending or terminal children, so paused work never makes a group done. `delivered` means the latest execution completed and awaits owner review and settlement. `done` means the item is settled. Item status alone does not make a slice run. `skipped` means the step never ran because its run ended first. A cancelled consult or campaign, and one superseded by a refire, is `cancelled`.

## Files

- `grouped-rounds-and-retries.json`: a two-round campaign with a failed seat and
  its retry, and a slice whose Mason ran twice. Its convergence ask was filed
  after the next panel was pre-seated, but its stored round groups it with the
  first round and parents it on that round's aggregate.
- `truncated-round-group.json`: a campaign retaining 999 gather attempts and
  one round seat. The 1000-node response keeps the seat but omits its same-clock
  round summary, exercising the ungrouped fallback for a missing group node.
- `live-consult.json`: a running consult. Classify and gather are done, seat 1 answered, seat 2 is running, and seat 3 failed and waits as `attempt 2` under the same parent. The gather and the first two seats have registered sessions; classify and seat 3 have none.
- `partitioned-consult.json`: a finished split consult. The parent's classify leads to parts 1 and 2. Each part has its own gather, seats and synthesis, and the parent's synthesis covers both parts.
- `campaign-slices-masons.json`: a V1 campaign in dispatch. It has gather, a clarifying question, round 1 (two seats and the aggregator), a convergence decision, slice plan and mint, then slice 1 with its verifier and one finished mason. Slice 2 has a failed mason (`relaunched`) and its running relaunch, `Mason · attempt 2`; both are under slice 2.
- `paused-campaign.json`: the same V1 campaign with slice 2's relaunch owner-paused. Both the slice and execution report `paused`; the execution carries its pause time, reason and registered session.
- `delivered-revived-slice.json`: a V1 slice with two executions. The first failed; the second delivered after 10h 47m, was sent back a minute later, and delivered again. The slice is `delivered`, awaiting settlement, and both it and its latest Mason span 18h 18m from that execution's first start to its last finish, not the current leg's 7h 30m or the time since the first execution was dispatched.
- `multi-round-consult.json`: two verdict rounds with a registered model reader after round 1. The sessionless evidence increment joins round 1's seats and that reader; round 2's seats depend only on the increment, and synthesis joins those last seats.
- `multi-round-campaign.json`: a two-round spec review. A registered refire ruling application precedes round 1's seats, its registered aggregator leads to a registered targeted regather, and round 2's seats follow that regather before the final aggregator.
- `retried-gather-consult.json`: a finished consult whose gather failed twice (`replaced: provider timeout`) and succeeded on attempt 3. All three gathers hang from classify; both seats have only `Gather · attempt 3` as parent, and the replaced gathers have no children.
- `replaced-steps-campaign.json`: seven replaced gather attempts, followed by a successful one. The first five carry `cancel_grace_interrupted_run_superseded`, `cancel_grace_terminal_without_result_superseded`, `cancel_grace_missing_run_superseded`, `cancel_grace_active_run_superseded`, and `cancel_grace_unqueryable_run_superseded`. The sixth carries the active-run code with the synthetic stored cause `cancelled_at_deadline_while_generating`; the seventh carries the unknown `cancel_grace_future_reason_superseded`. Every replaced attempt has `replaced`; the successful attempt does not. The synthetic cause demonstrates pass-through, not a prescribed runtime cause value.
- `capped-campaign.json`: a spec campaign capped at one round, now in dispatch. After round 1's aggregator, the store pre-seated a round 2 panel that the cap rules out, so there is no `Round 2` node. The convergence decision, the slice plan and the slice dispatch decision hang from round 1's aggregator.
- `refused-unknown-id.json`: `work_not_found`.
- `refused-non-operator.json`: a `fed-phone:` harness on a `Direct` carrier receives `operator_carrier_required`.

## Reproduce

From the repository root, on a machine with the pinned Rust toolchain:

```sh
UPDATE_WORK_GRAPH_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(/work_graph_vectors_match_real_serving_handler/)'
cargo nextest run -p prefrontal-core-module --bins -E 'test(/work_graph_vectors_match_real_serving_handler/)'
(cd test-vectors/work-graph-v1 && sha256sum -c SHA256SUMS)
```

Without the update variable, the test rebuilds every record through the serving path and compares the files byte for byte, including `SHA256SUMS`. `PRINT_WORK_GRAPH_VECTORS=1` instead prints the generated map as base64 JSON, for carrying captures off a remote runner.
