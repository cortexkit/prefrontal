# agent.details v1 — operator app read

These synthetic records are captured from core's real management request path,
including daemon-stamped route admission, manager dispatch, SQLite reads and the
reply builder. There are no model transcripts or live-store contents here.
The phone app can pin the JSON bytes with `SHA256SUMS` (paths are relative to this folder).

The real-handler fixture uses a fixed test clock (`1_700_000_100_000`) so current-pause durations are deterministic. Production uses wall time. The additive fields below do not replace the existing `activity` string or lifecycle `status`:

- `runState?: {state: "running"|"waiting"|"paused", sinceMs, waitingOn?}`: what the worker is doing now. `running`: a model run is live. `waiting`: the execution is open but no run is live, for example between turns; `waitingOn` says why when core knows it: `answer` (its question to its head is unanswered) or `research` (a sidekick lookup it started is still running). `paused`: the owner or the runner paused the execution. For a runner's spending limit pause, `waitingOn` is `spend_limit` and `sinceMs` is when prefrontal first saw the pause. Draw `waiting` and `paused` as not running.
- `spendLimit?`: the runner's shared `budget/v1` `{limit, card_id?}` detail. The limit reports `scope`, optional `id`, `period`, `limit_nanos`, `spent_nanos`, and `resets_at_ms`. `card_id` is present only while an approval card is open. See `spend-limit-with-card.json` and `spend-limit-no-card.json`. These pauses leave the execution open and do not move it to the owner-paused list.
- `failure?`: why a failed worker failed. See the [v2 samples](../agent-details-v2/README.md).
- `pausedTotalMs?`: the total time this execution has spent on recorded owner pauses, including a current one up to now. Subtract it from the time since start to show active time.

`runState` is absent when core has no recorded run evidence, including legacy OpenCode and Pi workers without worker-turn records. Readers then retain their existing display. The state samples are `run-state-running.json`, `run-state-research.json`, `run-state-answer.json`, and `paused-work.json` (two pause episodes).

## Request and reply

`workspace-head.json` shows a workspace head with `seat: "workspace_head"` and
`workspace: {id, name}`. The workspace display name comes from the local
Entorhinal replica (null before the name is known). `reporting-tree.json` shows
the live direct `reports` ordered by name and then agent ID. `workspace-report.json`
and `project-report.json` show `reports_to: {agent_id, name}` and an empty
`reports` array. `reports_to` is omitted when the supervisor is unset, missing,
or terminal. Hirees retain `supervisorAgentId` for their project head rather
than using these fields.

`agent.details` is a query, available only to the existing paired-phone admission
check: the daemon-attested `reserved:callosum` carrier and a nonempty `fed-phone:`
harness. A harness name or request-body operator flag is not an attestation.
Non-operator calls receive `operator_carrier_required`.

Params: `{agentId, kinds?, omit?, workCursor?, asksCursor?, timelineCursor?, limit?}`.
`limit` defaults to 20 and
must be 1–50. An unknown agent receives `agent_not_found`; malformed requests or
cursors receive `invalid_request`. `kinds`, when supplied, must be a nonempty list
of distinct values from `mason`, `sidekick`, `consult`, and `spec_campaign`.
The server sorts the set before binding it to a work cursor; the request need
not already be sorted. Empty or duplicate lists and unknown kinds receive
`invalid_request`, with unknown kinds named in the refusal. The work list
includes only those kinds; omitting `kinds` includes all kinds.
`kinds` filters only `work`: it does not filter the timeline or bind
`timelineCursor`.
`omit`, when supplied, must be a nonempty list of distinct values from `prompt`.
An empty list, a repeated `prompt` or an unknown value receives
`invalid_request`; an unknown or duplicate value is named in the message. With
`omit:["prompt"]`, rows in `work` and, on the first work page, in `running` and
`paused` and `waiting` omit `prompt`. Titles (including titles derived from the prompt),
execution labels, counts, cursors, `parents` and every other field are
byte-for-byte what they are without `omit`. The work cursor does not bind `omit`,
so a caller may change it between pages. Omit `omit` (or pass `null`) to include
prompts.

Replies have `work`, `closedAsks`, and `statusHistory` arrays, plus `timeline`
(described below). Optional
`workCursor` and `asksCursor` are the next page tokens; absence means exhausted.
Each token is opaque, versioned and bound to the selected agent and collection.
Work tokens also bind the kind filter: repeat the same set of `kinds` (order does
not matter) on subsequent pages. Changing or omitting the filter is refused.
Omit a collection's cursor to read its first page again. The collections
advance independently, ordered newest first with deterministic ID tie-breaks.
Pages are keyset reads, not frozen snapshots: newer work does not shift a later
page, while deletions or newly closed asks can change what is available.

On the work first page (no `workCursor`), `workCounts` maps every kind the agent
has to its all-time stored row count, independently of `kinds` and `limit`.
Zero-count kinds are omitted. Later work pages omit `workCounts`; `asksCursor`
does not affect its presence. Counts reflect retained rows, not deleted history.

`activeCounts` appears beside `workCounts` on the same first work page. It counts
the same retained rows for the same agent, but excludes each source's terminal
states. Waiting, blocked, detached, and parked work remains active until it
finishes. The counts are independent of `kinds` and `limit`, so older unfinished
work still counts even when it is not on the returned page. Zero-count kinds
are omitted; an agent with no unfinished work has `activeCounts: {}`.

`runningCounts` appears beside `activeCounts` on the same first work page, with
the same shape and the same independence from `kinds` and `limit`. It counts
the subset of active rows that are executing now, so each count is at most the
matching `activeCounts` value; `activeCounts` minus `runningCounts` is the work
that is waiting or paused. Zero-count kinds are omitted; an agent with nothing executing
has `runningCounts: {}`. A row counts as running when its source is in one of
these states:

- `mason` work runs, and background tasks without a work run (listed as
  `sidekick`): the latest launch's task state is `starting` (a model slot is
  held and the session is being created), `running` or `completing`, and the
  work run itself is not closed. A worker that is idle between turns or blocked
  on an ask is still `running` and counts, because it keeps its slot. A launch
  queued for a slot (`pending`), a task parked by a crash or shutdown until it
  is resumed (`detached_pending`, `detached_running`), any finished task, and a
  campaign slice or verify leaf that has never been launched do not count.
  Tasks recorded before core kept a lifecycle state count when their stored
  public status is `running`.
- `sidekick` requests: status `running`. Sidekick requests have no queued state.
- `consult` (Athena) and V1 `spec_campaign`: every non-terminal phase except
  the ones that wait on the owner: `approval` (a campaign plan awaiting
  approval), `clarify` (a spec's clarification questions) and `mint_pending`
  (a spec holding its mint for the owner). A V1 spec that nothing can move
  without its owner reports status `awaiting_owner` instead of its phase and
  does not count: a dispatch whose leaves are all done or cancelled, with at
  least one cancelled (it waits for the owner to re-arm a stopped slice, or for
  its partial close), or a review parked on an owner-loop decision. Terminal
  phases are `done`, `failed` and `superseded`.
- V2 `spec_campaign`: every non-terminal phase except the owner waits
  `awaiting_rulings`, `awaiting_approval`, `awaiting_decisions`, `ready` (a mint
  ask) and `parked`. Terminal phases are `done`, `cancelled` and `failed`.

`pausedCounts` appears on the same first work page as `runningCounts` and is
another sparse map keyed by work kind. It counts owner-paused workers, independently
of `kinds` and `limit`; an agent with none has `pausedCounts: {}`. A worker with
an open owner pause never contributes to `runningCounts`, even when its underlying
task state is `running`. Paused workers still contribute to `workCounts` and
`activeCounts` as before.

`waiting-launch.json` shows a coding worker whose launch is held by Routing
before any session exists. On the first work page, `waiting` lists these rows
in the same form as `running`, with `wait: {since_ms, next_try_at_ms?, causes}`.
The shared `causes/v1` list starts with a cause code and its display values,
followed by any causes from Routing itself. The list respects `kinds` and is
capped at 50 with `waitingTruncated` when more rows match. `waitingCounts` is
unfiltered and counts all held launches by kind. Empty waiting fields are
omitted. Fleet status also includes optional `waitingCounts` on each agent row,
with the same kind keys. Waiting rows can also appear in history (`work`) and
are already counted in `activeCounts`; do not add `waitingCounts` to `activeCounts`.
What the launch waits for stands in the first cause's `values.waits_for`:
`paid_choice` in `waiting-launch.json`, `concurrency_full` in
`waiting-launch-concurrency.json`. `waiting-launch-limit.json` waits for a usage
limit: `waits_for` is missing there, as in every wait without a word of its own.
Say only that the task waits for a model then, and never show `reason`.
`waiting-launch-started.json` shows the same work after launch, when it has moved
out of `waiting` into `running`.

`waiting` doesn't follow the pages of `work`: a held launch can be listed there
while its row is on a later page. A read with a work cursor never carries
`waiting` or `waitingCounts`, so keep the list of the last read without a cursor.
On a read without a cursor, a missing `waiting` means that nothing waits.
`next_try_at_ms` is optional; the present writer always sets it.

Work entries have `{kind, id, title, parent?, prompt?, status, model?, variant?,
startedAtMs?, endedAtMs?, score?, session?, executions?}`. Known kinds are `mason`, `sidekick`, `consult`, and
`spec_campaign`; consumers must tolerate additional kinds, statuses and fields.

`parent`, when present, is `{id, kind, title}` copied from another work row of
the same agent. Campaign slice Masons and verifiers name their campaign;
work launched by a Mason names that Mason when core retains the caller link.
Work launched by the selected agent itself, rather than one of its delegated
workers, and work with no retained, listed parent omit the field.
The parent need not be on the same page or match the requested kind filter, so
its title can be used as a group header without fetching another page. A retry
remains an execution of its work row, not another level of parentage. The same
rule applies to first-page `running` entries.

When a referenced parent is absent from both `work` and `running`, an optional
top-level `parents` array supplies its full row, including its state, session and
executions when known. Rows in `parents` may name their own parent, which is also
supplied unless already in the reply. Each parent appears at most once, and the
array is omitted when empty. These supplementary rows do not count toward the
page size or affect its cursor. Merge by `(kind, id)`; do not append them to the
paginated work list.

On the same first work page, `running` lists executing rows,
newest start first, so a phone's Work tab can show what is executing now even
when newer, already finished rows fill the `work` page. Owner-paused rows leave
this list and appear in the sibling `paused` list instead. Entries have the same
shape as `work` entries, titles and sessions included. The list honours `kinds`
when the request gives it; `runningCounts` stays unfiltered, so it always counts
every kind. The list holds at most 50 rows: when more are executing,
`runningTruncated: true` is added and only the newest 50 are listed, and the
field is absent otherwise. An agent with nothing executing has `running: []`.
Later work pages (a request with `workCursor`) carry neither field.

The first-page `paused` list has the same row shape, kind filter, ordering and
50-row cap as `running`, independently of the paginated `work` list. An agent
with no paused work has `paused: []`. When more than 50 paused rows match,
`pausedTruncated: true` is added. Later work pages omit both paused-list fields.

An owner-paused worker row has `status: "paused"`, `pausedAtMs` and, when nonempty,
the owner's `pausedReason` cut to 200 Unicode scalars. Rows in other states omit
both pause fields. The row keeps its `session` and `executions`, so its transcript
remains available. Resuming restores the row's underlying task state.

`title` is a short display title of at most 60 Unicode scalars; a long prompt
never becomes the title whole. `prompt` (added after the first release of these vectors) is the full
request text core stored for the work: a Mason run's brief, a background task's
prompt, a sidekick request, or a consult's prompt. It is absent when core never
stored one: V2 spec campaigns (their request is a pre-draft document) and
sidekick requests recorded before core kept the request text. Show `prompt` on
the entry's card and `title` in lists. A list caller can pass `omit:["prompt"]`
and read one prompt with `work.row` when a card opens.

Core derives `title` when the entry is read, with one deterministic rule shared
by every kind and no model call:

1. a title the caller gave (a work run's or sidekick request's `title`). A work
   run without one stores the brief's first six words; that is not treated as
   a caller title;
2. for a spec campaign, the stored draft's (else pre-draft's) front-matter
   `title:` or first Markdown heading; core's stored copies are read, never
   files on disk;
3. the first sentence of the request, after leading Markdown markers and label
   prefixes such as `draft:` or `Repository worktree:` are stripped and absolute
   paths are shortened to their file names. A sentence that is only a path is
   skipped when more text follows;
4. the kind's name, such as `Athena consult` or `Spec campaign`.

A title longer than 60 scalars ends with `…` and is cut at a word boundary,
unless its first word alone is too long to fit.
Because titles are computed on read, rows stored before this rule get the same
titles; only sidekick requests store anything new (the request text and the
caller's title, kept separately from the derived title).
`model`, when known, is a `provider/model` string and `variant`, when stored,
is the requested effort as its own field; `score` is core's
recorded work-quality evaluation, not a computed estimate.

`session` has exactly `{runner, harness, session}`, suitable for joining Entorhinal's
`agent.sessions` rows and opening through Thalamus. Broca's session is the bound
`alfonso:…` identity, not the worker's native task or session id. The read and
session sync derive that bound identity with the same function, and the read
exposes it only with a successful registration receipt; older bindings without a
receipt stay unknown. A consult can open several sessions, one for each model
that reviews it; its entry names the most recent of those, not the session of
the agent that started the consult.

A sidekick row has `session` only when it ran exactly one session and that
session has a registration receipt. When its tasks ran several sessions,
counting retries and review groups, the row has no `session`, and its sessions
are listed under `executions`, each with its task's label. An older sidekick
that ran through a single lead session keeps that session here.

Core's existing retention pass keeps open sidekick work and 30 days of ended
sidekick work. Registration receipts expire 30 days after their latest successful
registration. Each pass deletes at most 128 expired rows from each table.

`executions` is an additive, optional array on both `work` and first-page
`running` entries: `[{runner, harness, session, rawSession, runIds}]`, and sidekick
entries also carry `label`. Each entry identifies a runner session used by the
work, including earlier retries and consult attempts.
`session` matches Astrocyte's stored session string exactly, so the app joins on
equality. The shared per-runner registration rule gives Broca its
`alfonso:<raw>` bind label; OpenCode, Pi and thalamus-harness keep the native
session id, so `session == rawSession` for those runners. Execution sessions of
other work don't require a registration receipt.
`rawSession` is the unprefixed string core sent to the runner. `runner` names the
session's substrate (`broca`, `thalamus-harness`, `opencode`, or `pi`). `runIds`
contains every Broca run id (Astrocyte's `run_ref`) core recorded for that session,
without duplicates, ordered by time where core recorded one. Older ids without
a time use run-id order; initial and latest/active ids anchor the ends. Order is
a convenience, not a join contract. The array is empty when none were stored, including
sidekick requests. Other harnesses join usage by `(runner, session)`. The field
is omitted when core has no execution session for the row.
Fresh-session worker revivals retain the earlier session as its own execution,
with only the runs that used it, before the live session. Rows written before
session history was retained keep the previous single-session fallback.
The revived worker row's registered `session`, when present, names the live session (the
last execution), not the retired one. Registration retries on the session sync
pass; the old receipt alone does not expose the new session.
Sidekick lane executions include every task session, including review groups and
retries, ordered by task position and then session opening order within the task.
For lane sessions recorded before opening order was stored, session id breaks
ties within a task. Older requests that ran through a single lead session rather
than per-task lanes retain their request-level session.

A sidekick execution's `session` is `null` until that session has a
registration receipt, so an app never offers a session it can't open;
`rawSession` and `runIds` are still present. Its `label` is the task the session
ran: the explore question, the map text or the review target from the stored
request, or the whole request text for an older single-lead sidekick. Whitespace
collapses to single spaces, and a label longer than 80 characters is cut to 79
plus `…`. Sessions of one task, such as a retry, share its label.
Each task execution can carry `route: {provider, model, variant?}` alongside
`runner` and `harness`. It describes that attempt, not the whole request. An
older session with only a stored route key keeps everything after the provider
in `model`; it omits `variant` rather than guessing where the model ID ends.

V1 spec campaign rows describe consult orchestration rather than aggregating
slices; their slice executions appear on the separate Mason rows.

Closed asks have `{askId, question, outcome, answer?, closedAtMs}`. `outcome` is
`answered`, `dismissed`, or `expired`; `answer` is stored response text (a chosen
label, operator text, or the rendered response block for a multi-question form),
never an inferred default. It is included only for answered asks with a stored
response. Only user-addressed
asks are included. Retention of the underlying asks can shorten this history.

Status history has `{text?, state?, atMs}` entries, newest first, bounded to 50
posts in 14 days independently of `limit`. It begins when this feature is
installed, records changed text/state (not every board revision), and omits an
unknown text or state from legacy/incomplete posts rather than inventing one.
Age and count are pruned in the posting transaction; the read also enforces the
age window when no recent post has triggered pruning.

### Merged timeline

`timeline` is `{events: [...], nextCursor?}`. Send its opaque `nextCursor` as
`timelineCursor` on the next request. It advances independently of work and asks
and uses the same `limit` (default 20, range 1–50). The timeline reads the
selected agent's own board room, resolved by current residence harness/session,
not delegated workers' boards. It includes the full retained room history with
**no age cutoff**, including status posts predating the `statusHistory` table.
The older `statusHistory` section and its 14-day/count limits are unchanged.

There are three entry shapes, and each carries `id`.

- Status: `{kind:"status", id, atMs, text, state?}` from the post's own stored fields.
  Retirement records do not repeat a status post. Incomplete records without
  text (or the legacy title field) are skipped rather than inventing text.
- Lane: `{kind:"lane", id, atMs, laneId, laneTitle, change, itemCount?}`.
  `change` is `added` for the first snapshot (including `itemCount`) or `retired`.
  Initial items do not also emit additions; retirement does not invent removals.
- Item: `{kind:"item", id, atMs, laneId, laneTitle, itemId, itemText, change,
  from?, to?, wait?}`. `change` is `added`, `removed` or `state`. State transitions
  carry `from` and `to` (`pending`, `active`, `blocked`, `done`, when known).
  A transition away from `done` is a reopen. Entering blocked or changing a
  blocked wait includes `wait: {on, ref}` when recorded; a wait-only change has
  `from=to=blocked`. Rewording changes the text-derived item ID and appears as a
  removal plus addition. Added items emit only `added`, not a state transition.

`id` is opaque, stable and unique within the agent's timeline; merge by it.

**Readers must skip unknown kinds and unknown changes.** Whole-lane restatements
with no item/state/wait-identity change emit nothing. ETA, follow-up, wait age
and wait-resolution metadata do not count; only wait `on` and `ref` do.

Status posts and lane snapshots share one authoritative room sequence. The
store streams that room's existing `(room_id, seq)` primary key backwards,
keeping status posts and lane diffs, stopping at the requested event count.
Each lane revision's `supersedes` fetches the prior snapshot directly by primary
key; no room-wide history fold, new index, derived table or full-history sort
is needed. `atMs` is always the source room event's `created_at`, including for
items: item `changed_at_ms` is not used. Order is sequence descending, then
ascending change and item ID within a diff. Equal timestamps across sources
are therefore broken by descending sequence, never by kind. The cursor keys
(sequence, diff ordinal), so a page can split equal timestamps or a large diff
without gaps or duplicates, and later posts do not shift a continuation.
Each request resolves current residence anew. On residence change, discard the
old `timelineCursor` and start a fresh read of the new board.

Omitted work/status fields mean unknown, not zero, an empty value, or a guessed
default. Earlier V2 campaigns have no stored creation clock and sort after dated
work without exposing a made-up `startedAtMs`.

## Files

- `delegation-tree.json`: a head's campaign and its two slice Masons, one with
  two executions, plus an independent Mason and the two sidekicks it called.
  One caller link comes from the worker tool-call ledger and the other from a
  sidekick request that continued after its caller's tool invocation returned.
  Both sidekicks name the Mason; both slices name the campaign.
- `slice-with-parent-off-page.json`: the same head's second one-row work page,
  reached through a real first-page cursor with no kind filter. The campaign
  sorts onto a later page, so `parents` supplies its full row once without
  changing the cursor or adding it to `work`. Continuations omit `running`.
- `broca-work.json`: agent A's mixed work, including a registered Broca Mason
  and sidekick lead, an unregistered native worker, Athena and a spec campaign,
  with first-page `workCounts` covering all four kinds and `activeCounts` omitting
  the already-answered sidekick. The request omits both
  `kinds` and `workCursor`. Titles show each rule: the Broca Mason keeps its
  caller title; the native worker and sidekick titles skip a leading
  `Repository worktree: <path>` line and use the next sentence; the Athena
  title is its prompt's first sentence cut to 60 scalars; the spec campaign's
  title is its stored draft heading, not its `draft: <path>` prompt.
- `consult-work.json`: only agent A's Athena consult, filtered in SQL with
  `kinds:["consult"]`, alongside unfiltered all-time `workCounts`.
- `no-session-work.json`: agent B's work has no core-registered worker session;
  `session` is absent. Agent A's rows do not leak into this read.
- `running-work.json`: agent C's unfinished work, where `activeCounts` and
  `runningCounts` differ. Of five Mason entries two run: one working and one
  idle on an open ask to its parent (both `running`). The queued launch
  (`pending`) and the never-launched campaign slice and verify leaf (`open`)
  are active but not running. The sidekick request and the spec campaign
  dispatching its slices are running. `running` lists exactly those four rows.
- `running-first-page.json`: agent D, which starts many short sidekicks between
  long Masons. Its twenty newest work rows are answered sidekick requests, so
  the default `work` page holds no running row, while three Masons and one
  sidekick request are executing: `runningCounts` is `{mason:3, sidekick:1}` and
  `running` lists all four, newest start first.
- `running-masons-page.json`: the same agent with `kinds:["mason"]`; `running`
  holds only the three Masons while `runningCounts` keeps its unfiltered
  `{mason:3, sidekick:1}`.
- `sidekick-lane-executions.json`: two sidekick requests, on both `work` and
  `running`. One ran a single review task whose session is registered, so it
  has a top-level `session` and one labelled execution. The other ran a map task
  with one retry and an explore task whose session has no registration receipt
  yet. It has no top-level `session` and three labelled executions; the explore
  execution has `session: null`, its `rawSession`, and empty `runIds`.
- `revived-running-work.json`: one running Broca worker after context-overflow
  revival, with its two original runs under the earlier session and its two
  later runs under the live session. Both `work` and `running` carry the live
  registered `session`, equal to the last execution's session.
- `paused-work.json`: a registered Broca Mason on an owner pause, still present
  in `work` and listed separately under `paused` with its session, `status:
  "paused"`, pause time and reason. The sibling `running` list and
  `runningCounts` exclude it; `pausedCounts` is `{"mason": 1}`.
- `omit-prompt.json`: the `paused-work.json` read repeated with
  `omit:["prompt"]`. Every row in `work`, `running` and `paused` omits `prompt`,
  and the whole reply equals `paused-work.json` with only those `prompt` fields
  removed, so prompt-derived titles and execution labels stay unchanged.
- `closed-asks-first.json`: a two-entry page with equal closure timestamps,
  label/text answers, and independent next-page cursors.
- `closed-asks-next.json`: follows the asks cursor to dismissed/expired asks.
- `timeline-first.json`: a mixed ten-entry page with a status post, lane additions
  and retirement, item addition/removal, done, blocked with wait, reopened, and a
  `nextCursor`. A status post and a lane have equal timestamps.
- `timeline-next.json`: follows that cursor to an older, pre-deploy status post.
- `start-failed.json`: an agent whose hire was approved, but whose chat couldn't
  start. `status` is `{state: "failed", code, text, detail?, retrying}`: show
  `text`, which gives the reason and then what the person can do. `detail` is only
  the reason, when it is known. `retrying` says whether Prefrontal tries the start
  again by itself. A direct hire that failed carries the same object.
- `refused-non-operator.json`: the same phone-like harness on a `Direct` carrier
  is refused by name before the builder reads the selected agent.
- `refused-work-filter.json`: a cursor from a real `kinds:["mason"], limit:1`
  handler page is reused with `kinds:["consult"]` and receives `invalid_request`.
- `refused-unknown-kind.json`: `kinds:["athena"]` receives `invalid_request` and
  names the unknown kind. Athena's work kind is `consult`, not `athena`.

## Reproduce

From the repository root, with the repository's pinned Rust dependencies:

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 \
  UPDATE_AGENT_DETAILS_VECTORS=1 cargo nextest run -p prefrontal-core-module \
  --lib --bins agent_details_vectors_match_real_serving_builder
```

Without the update variable, the same test rebuilds the records through the real
serving path, compares every file byte-for-byte, and checks `SHA256SUMS`.
In a read-only checkout, set `AGENT_DETAILS_VECTORS_OUTPUT` to a writable parent
directory for the regenerated `agent-details-v1` folder.
`PRINT_AGENT_DETAILS_VECTORS=1` instead prints the generated map as base64 JSON
for transporting captures from a remote runner; it does not validate disk pins.
The timeline fixture uses fixed historical clocks. The files are the actual
handler replies; no clocks, fields or cursor bytes are normalized.
