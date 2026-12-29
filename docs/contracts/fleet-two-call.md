# Two-call fleet view — v3

**Producer/consumer contract:** Entorhinal owns agent identity; prefrontal-core
owns residence, board, work, ask and session activity; the phone and desktop join
the two reads. The shared records are in
[`test-vectors/fleet-two-call-v3`](../../test-vectors/fleet-two-call-v3/README.md),
which cuts core over to `fleet.status` and adds `work.campaigns` while retaining
Entorhinal's v2 records byte for byte.

## Runnable v3 check

`join.json` holds results recorded from a client's join and cache; the Rust test
does not rerun that client.

To check the v3 core serving contract, run the
[Rust parity test](../../crates/prefrontal-runtime-tests/tests/it/fleet_contract_vectors.rs)
from the repository root:

```sh
cargo nextest run --locked -p prefrontal-runtime-tests --test it -E 'test(=fleet_contract_vectors::served_payload_matches_published_vectors)'
```

The test exercises `FleetView::read`, compares rows and refusals to
`core-served.json`, and checks that a current token omits rows. It does not pin
the random process epoch. The [v3 README](../../test-vectors/fleet-two-call-v3/README.md#regeneration)
also gives the core exporter command.

## Operations and phone routing

The two fleet reads are management **queries**:

| Module | Operation | Purpose |
| --- | --- | --- |
| `entorhinal` | `agent.fleet_identity` | Complete, token-validated identity half |
| `prefrontal` | `fleet.status` | Complete, token-validated core half |

`fleet.status` is a row in `crates/prefrontal-core-module/src/operations/fleet.rs`, served from
`crates/prefrontal-core-module/src/management_request/serve.rs` by `FleetView::read`, implemented in
`crates/prefrontal-base/src/fleet_status.rs`. It is separate from the registry operation inventory.
The former `agent.fleet_residence` and `agent.fleet_residence_watch` operations
have no compatibility aliases.

The client profile must expose `entorhinal agent.fleet_identity` as a query.
`agent.list` is a
paged registry digest read, not the tokenized fleet read. It cannot accept a
fleet token and does not return fleet project/workspace display records or avatar
fingerprints. Do not silently substitute it. `agent.avatar_read` remains the
on-demand genome read when a fleet avatar fingerprint changes; it is not a third
read required for every join (request: `{"agentIds":["…"]}`).

## 1. Entorhinal identity half

The shapes below come from the [captured Entorhinal replies](../../test-vectors/fleet-two-call-v3/entorhinal-served.json).
Prefrontal serves the core half. It also has an `agent.avatar_read` of its own, with the same request.

### `agent.fleet_identity`

Request: `{}` or `{"token":"<previous opaque token>"}`. The only accepted field
is optional `token`, which may contain any JSON value. Missing, null, non-string
or mismatching tokens are cache misses, not errors. Unknown fields are
`invalid_request`. No caller/session fields are part of this request schema.

Full **result body** (the transport encloses it in `{"result": …}`):

```json
{
  "incarnation": "0123456789abcdef",
  "generation": 6,
  "token": "0123456789abcdef:6",
  "unchanged": false,
  "agents": [
    {
      "agentId": "agent_0000000000000003",
      "displayName": "Project",
      "tag": "fixture",
      "labels": [],
      "role": "hiree",
      "project": {"id": "project-team", "name": "project-team", "canonicalRoot": "/projects/team"},
      "workspace": {"id": "moved-workspace", "name": "moved-workspace"}
    }
  ]
}
```

This schema example is illustrative. See the served JSON fixtures for the
integration cases and `SHA256SUMS` for their pins.

When the submitted token validates the previously served identity rows, the
handler acknowledges unchanged rows without sending them again:

```json
{"incarnation":"0123456789abcdef","generation":6,"token":"0123456789abcdef:6","unchanged":true}
```

`agents` is **absent**, not empty, on unchanged. Each full row has:

| Field | Type and source |
| --- | --- |
| `agentId` | string; identity row's durable `agent_id` |
| `displayName` | string; identity row's `name` |
| `tag` | string; identity row's tag |
| `labels` | string array, including `[]`; user-authored identity labels |
| `role` | string; stored role, preserved by the client |
| `avatar` | optional `{fingerprint: string, type: string, version?: integer}`; genome-derived cache validator, **not** the genome |
| `project` | optional `{id: string, name: string, canonicalRoot?: string}`; project registry row, first canonical root in sorted order when present |
| `workspace` | optional `{id: string, name: string}`; derived through the project's current placement |

For an avatar-bearing identity, `avatar.fingerprint` is the first 32 lowercase
hex characters of BLAKE3 over `genome + "\n" + type + "\n" + version`; an
unset version contributes the empty string. The genome itself is not part of the
fleet identity row. The served vector records one avatar with version 2 and one
without a version, while the other two live identities omit `avatar` entirely.

All live identities are included, even without residence or project. Retired and
merged agents are excluded. Workspace-only heads omit `project` and `workspace`
in this fleet projection; it does not project the agent's stored workspace
without a project. Missing avatar/project/workspace fields are omitted, not null.
An empty successful fleet has `agents: []`; a storage refusal is not that answer.

The token is currently `incarnation + ":" + generation`. `generation` is the
**registry journal head**, including project changes and accepted writes whose
stored agent fields stay the same but which still append a journal entry;
it is not a per-agent generation. `incarnation` is a new 16-lowercase-hex process
nonce at startup, not persisted. The same generation after a restart does not
validate the old token. Clients treat tokens as opaque and never compare their
numeric suffix with core's token. Payload and token are read in one store
snapshot. This read does not require agent import activation; an unactivated
empty store can return an empty fleet. Storage not ready refuses with
`storage_unavailable`; store failures propagate as errors.

### `agent.avatar_read`

The request is `{ "agentIds": ["…"] }`: it requires 1 through 64 non-empty ids.
An invalid size refuses with `invalid_request` and
`agentIds must contain 1..=64 non-empty entries`. The handler retains request
order among returned rows, but omits unknown ids and known agents whose avatar
is unset; it does not emit null or placeholder rows. Each returned row is
`{agentId, genome, type, version?}`, with `version` absent when unset. The
served records include two present ids (one with and one without a version), a
request mixing present, unset and unknown ids, and a 65-id refusal.

`agent.avatar_read` also returns the stored avatar of a retired agent, as core's
read did, while `agent.fleet_identity` lists live agents only. A phone that
looks up an avatar for a fingerprint it saw earlier may therefore still get a
row after that agent has left the fleet view.

The raw Entorhinal result also has top-level `generation` and `incarnation`.
The phone-side core decoder accepts only the top-level `avatars` key, so the
Entorhinal and core replies are **not byte-shaped alike**: Entorhinal adds those
two metadata fields. The avatar rows themselves have the same field names and
optional-version rule as core's avatar-read vector,
`crates/prefrontal-core-module/tests/fixtures/agent_avatar_read/contract_vectors.json`
(`avatar-read-vectors-v1.0`). Its sparse result is an ordered filtered list,
not a list of positional placeholders.

### The already-exposed `agent.list` is a different query

The request validation rule permits these optional fields and refuses unknown
fields, so a misspelled filter cannot silently widen a query:

```text
{
  role?: "assistant" | "workspace_head" | "head" | "hiree",
  project_id?: string,
  workspace_id?: string,
  include_gone?: boolean,     // default false
  activated_only?: boolean,  // default false
  cursor?: string,            // exclusive agent-id lower bound
  limit?: integer            // default 50; range 1..200
}
```

Empty cursors or out-of-range limits refuse with `invalid_cursor`. Results are
sorted by agent id. `next_cursor` is omitted when there is no further page.

```text
{
  incarnation?: string,
  generation?: integer,
  agents: [{
    agent_id: string, name: string, name_version: integer,
    tag: string, labels: string[], role: string, created_at: integer,
    agent_generation: integer, project_id?: string, workspace_id?: string
  }],
  gone?: [{agent_id: string, gone: {reason: "deleted", at: integer}
        | {reason: "merged", at: integer, into_agent_id: string}}],
  next_cursor?: string
}
```

`include_gone: true` lets terminal rows occupy page slots and puts their tombstones
in `gone`, not `agents`. A terminal-only page can therefore have `agents: []`
and still have a next page. `activated_only: true` yields empty agents before
activation. Prefrontal's paired active read includes `incarnation` and
`generation`; an unpaired result can omit them. This operation has **no `token`
or `unchanged` field**. The capture above includes an actual `agent.list` read
to pin the difference.

### Unchanged-token spelling

The design asks for an unchanged-token pattern, not particular field names.
The field is spelled **`token`**. Send the last one you received, keep the previous
rows on an unchanged answer, and replace them on a full answer.

## 2. Core status half

Source: `crates/prefrontal-base/src/fleet_status.rs` and
`crates/prefrontal-core-store/src/fleet_status.rs`.

Request: `{}` or `{"token":"<previous opaque token>"}`. Optional ambient fields
`harness`, `sessionId`, `session`, `callerDirectory`, `callerSession` are accepted
and ignored; they must be strings when non-null. `token` accepts any JSON value;
only a matching string validates the cache. Unknown fields are `invalid_request`.

```text
full      = {token: string, unchanged: false, agents: CoreRow[], unreadNoticeCount: integer}
unchanged = {token: string, unchanged: true}  // agents omitted
CoreRow   = {
  agentId: string,
  computer?: {id: string, name: string},
  project?: {id: string, name?: string, roots?: string[],
             repository?: {host: string, owner: string, name: string}},
  residence: null | {harness: string, state: "active", session?: string},
  board: {statusText?: string, statusState?: string, updatedAtMs?: integer,
          lanes: {laneId: string, title: string, pending: integer, active: integer,
                  blocked: integer, done: integer, onUser: integer}[], truncated: boolean},
  work: {masons: integer, sidekicks: integer, consults: integer, campaigns: integer},
  waitingCounts?: {mason?: integer, sidekick?: integer},
  latestActivityMs?: integer,
  pendingAskCount?: integer,
  activity: "busy" | "idle" | "unknown",
  activityAtMs?: integer,
  unreadNoticeCount: integer,
  dnd_until_ms?: integer,
  dnd_layers?: {layer: string, until_ms: integer}[],
  unavailableGroups?: string[],
  releasedHere?: boolean,
  probe?: true,
  waitingModulesKnown: boolean,
  status?: {state: "waiting", text: string}
         | {state: "failed", code: string, text: string, detail?: string, retrying: boolean}
}
```

A row can also carry `switch`, `supervisorAgentId`, `seat`, `plan`, `workspace`,
`reports_to` and `waitingModules`.

`waitingCounts` counts delegated launches held by Routing before a session
starts. It uses the work kind keys of `agent.details`, not the plural keys of
`work`. A full row omits it when no launch waits; a watch patch clears a
previous count with `waitingCounts: null`.

`status` is there while a hired agent's chat hasn't started; `agent.details`
serves the same object. `waiting` means that its persona hasn't arrived yet.
`failed` means that the start, or the first message, failed: `text` is what a
person reads, `detail` is only the reason, when it is known, and `retrying` says
whether core tries again by itself. A watch patch clears it with `status: null`.
See `response.start-failed.json` in the
[fleet status samples](../../test-vectors/fleet-status-v1/README.md).

Rows are keyed by durable `agent_id`, spelled **`agentId` on this wire**; the
reply is an array, not an object dictionary. `residence` is always present on a
core row and may be **null**. A present residence has `state: "active"`, which
is neither a liveness probe nor a Sleep indicator. The person's
Sleep hold is reported by the `move_hold` layer in `dnd_layers` and its deadline,
when finite, in `dnd_until_ms`.
`board.statusState` is the core board status used for attention order/avatar
mood; it must survive the join. Missing optionals are omitted, not null.
`computer` reflects the agent's last accepted location from Entorhinal, not a
live check. It requires both the computer's 32-hex ID and display name.
The full result includes a fleet-wide unread notice count as well as each row's
count. `dnd_until_ms` is the latest expiry among the applicable committed layers.

`project` is the `project-information-v1` object also served by `agent.details`.
Workspace-only agents omit it; an affiliation without further replica data is
`{id}`. Names and roots come from the committed local project replica, with no
request-time network call to the project authority. Roots retain the replica's
wire order, which has no primary-root meaning. Repository coordinates come from
the origin in the agent's current harness-session working directory. If that is
unknown, core uses the working directory saved when its runner was configured,
then the sole project root if unambiguous; otherwise coordinates are omitted. URL
credentials and transport ports are never projected. Clients ignore unknown
members of `project`. Full reads and phone/desktop watches use the same rows.
Repository config changes become visible on the next store-backed fleet refresh,
including its five-minute periodic refresh. A fleet join merges the
identity and core project members when their ids match, preferring core's
members; differing ids use core's project whole rather than mixing projects.

Core's local runtime/residence rows define membership, not a live upstream
identity call. A committed ready identity replica supplies project affiliation.
A core-only row may exist after restore and is served but dropped by the join.
One writer recomputes dirty groups from a SQLite snapshot after input commits;
requests read only its held view. Before the first build, reads wait up to ten
seconds, then refuse `fleet_status_warming`. An unready registry refuses
`registry_not_activated`; project rows with no committed placement refuse
`workspace_membership_unavailable`. A failed store read in the writer retains the
last good built view and retries; if no build has succeeded, the read eventually
refuses `fleet_status_warming`. None of those failures fabricates an empty fleet.
If only some per-agent groups cannot be read, the row lists them in
`unavailableGroups` and omits the affected values instead of fabricating counts.

The fleet read groups pending asks by the stored asker agent ID, falling back
to the stored head agent ID. Task ancestry can affect attribution when the ask
is filed. Project roots and the residence session establish whether the count is
known; the fleet read does not walk task parents again.
`pendingAskCount` is **absent when attribution cannot be computed**, rather than
fabricating zero. A known attribution with no pending asks is `0`. A committed
last-good placement remains usable during an upstream outage. `latestActivityMs`
is the maximum of attributable *pending user ask* timestamps and board update
time, absent if neither exists. The residence half does not add Entorhinal's
project-route activity time. These distinctions are implemented in the store's
projection, not reconstructed by the phone.

`activity` reports the resident session's last known state from runner events
or authoritative host status. Core can also restore persisted runner-host
readings after a restart. The state is `unknown` without a resident session or
a usable reading. `activityAtMs` is the time of the recorded state and is absent
while it is `unknown`. Unlike `latestActivityMs`, session activity does not
depend on asks or board posts.

The token is `<process epoch>:<view version>`, opaque, process-local and independent
of Entorhinal's incarnation/generation. Only served field changes advance the
version. Returning to a previously served value still advances it: versions are
not content hashes. A matching token is one in-memory comparison; it does not
read the store. An unavailable view refuses even with a formerly matching token.

### `fleet.status_watch {cursor?}`

The first notice is `{kind:"resync", cursor, final:true, agents:[full rows]}`.
A retained cursor from the same process instead receives `kind:"changes"`.
Later notices contain only fields newer than the cursor, a full row for an
entered agent, or `{agentId, removed:true}`. In patches, `null` means a field
became absent. Another process epoch or a cursor older than removal memory
requires resync. Slow readers get one merged patch, not a queue of commits.
A batch over the notice bound splits into notices sharing a cursor; only the
last has `final:true`, and clients advance their cursor only then. A split
resync begins with `kind:"resync"`; subsequent parts use `kind:"changes"`.
Admission is the read's admission. Watches wait while the view is unavailable.

## 3. Join, cache and failure rules

The [v3 join cases](../../test-vectors/fleet-two-call-v3/join.json) record these
consumer rules. Prefrontal's `fleet.status` handler does not perform the join.

1. Materialize each half's last full `agents` array. An unchanged result is a
   validator acknowledgement, **not an empty array**. With no local full payload,
   request a full answer without a token; never join an absent payload.
2. Reject duplicate `agentId` values on **either** side before publication,
   including duplicates in core-only rows that would otherwise be dropped. The
   join cases expect `AgentRegistryInvalidResponseError` with
   `duplicate identity agentId <id>` or `duplicate residence agentId <id>`.
3. Identity is the left side and controls row order. Match by exact `agentId`,
   never name, session, array position or project. Merge core residence/board/
   activity/count into its identity row. Drop core-only ids.
4. Preserve these three distinguishable states:

   | Identity row | Core row | Joined residence | Meaning |
   | --- | --- | --- | --- |
    | present | present with residence | object | running |
   | present | present with null residence | null | not running |
   | present | absent | **field absent** | unknown to core; still visible |

   Do not turn unknown into null residence, delete the identity row, or fill
   absent activity/counts with zero. The join adds no `state` property: these
   states are interpreted from property presence and nullness.
5. The two modules do not provide a shared transaction or equal-generation
   fence. A full join is two successful reads, not proof of a globally atomic
   fleet snapshot. Poll core while retaining the validated identity half.
6. If either read fails, do not publish a partial fleet or erase rows. The join
   cases expect the cache to retain the last complete join for ordinary read
   errors, or throw the original error if there is no previous complete join.
   Duplicate/invalid-response errors throw even when a previous join exists;
   they do not replace the previous complete join. Show source failure/staleness
   separately from per-row unknown. A real empty full answer is allowed to
   replace a previous payload; a refusal is not.

The shared test cases in
[`test-vectors/fleet-two-call-v3/join.json`](../../test-vectors/fleet-two-call-v3/join.json)
contain the two actual full replies as inputs, expected
joined rows from the real client join, both duplicate refusals (including a
core-only duplicate), and each side failing both with and without prior rows.
Expected state labels are annotations for consumers, not extra wire fields.

## Recommendations for clients

The contract doesn't fix these points. They are recommendations for clients:

- **Polling/cache maximum age:** no numeric polling interval, maximum stale age,
  backoff or source-health presentation is specified. Recommend retaining the
  last complete join with visible per-source staleness while retrying; do not
  infer “not running” from an outage. Don't interpret
  generations as wall clocks.
- **Malformed unchanged reply or cache lost across restart:** the array-level
  join has no wire decoder/token cache. Recommend refusing an unchanged reply
  without matching cached payload and retrying with no token, and validating
  full reply schemas before updating either cache.
- **Paged `agent.list` consistency if used for a different view:** pagination
  has no pinned journal-head request. Recommend restarting enumeration if the
  observed `(incarnation, generation)` changes between pages; do not mix pages
  from different authorities. This is unnecessary for `agent.fleet_identity`,
  which is unpaged.
