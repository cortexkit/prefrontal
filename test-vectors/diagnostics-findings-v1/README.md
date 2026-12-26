# diagnostics.findings v1

Implement `diagnostics.findings` as a read-only, flow-callable **query**. Declare
the query kind in the module's operation catalog and include the op in the
manifest's `flow_operations`; accepting ordinary calls alone does not make it
callable from a flow. Core and routing admit agent head routes (the long-lived
agent, not a spawned worker) and routes carrying the daemon's authorization
stamp for a running flow. Flow identity and authorization come from that route
scope, not from caller-supplied params; worker routes are refused. The query
reads the serving module's own health and state, without repairing or otherwise
changing that state.

## Request

The JSON request body is `{ "method": "diagnostics.findings", "params": { ... } }`:

| Field | JSON type | Required | Meaning |
| --- | --- | --- | --- |
| `method` | string | yes | Exactly `diagnostics.findings`. |
| `params` | object or null | no | Defaults to an empty object when omitted or null. |
| `params.window_ms` | integer or null | no | Lookback in milliseconds; absent/null defaults to **21,600,000** (6 hours), range **1–604,800,000** inclusive (7 days). Values outside the range are errors, not clamped. |

The window applies to recent-history checks. Conditions that are still standing
(for example, a stuck effect or a credential fence) can predate the window.
Send only documented request fields: core and routing differ in their handling
of unknown params (see below).

## Successful reply

The files show successful response **frame bodies**, including the `result`
envelope, not protocol headers. Every field below is required on success;
no findings is `findings: []`, not a missing field or an error.

| Field | JSON type | Meaning |
| --- | --- | --- |
| `result` | object | The query result. |
| `result.generated_at_ms` | integer | The serving module's Unix-epoch clock in milliseconds. Measure sample ages against this clock. |
| `result.window_ms` | integer | The effective lookback, including the default when omitted. |
| `result.findings` | array of objects | Reportable conditions, most severe first. An empty array means no checks found a reportable condition in the evidence examined. |

Each finding has all of these fields, including `samples` even when it is empty:

| Field | JSON type | Meaning |
| --- | --- | --- |
| `check` | string | Module-local check identifier, such as `stuck_effect_intents` or `credential_fences`. |
| `key` | string | Stable condition identifier within the check; correlate by module + check + key, not by array position or prose. |
| `severity` | string | Core emits `info`, `warn` or `error`; routing emits `info`, `warning` or `error`. Consumers must normalize both `warning` and `warn` to **warn**. New modules should send **`warn`** (or `error`) for warnings; `info` denotes an informational finding. |
| `count` | integer, nonnegative | Check-specific measured value. Usually this is the number of observations or rows **before sample trimming**, not the length of `samples`. For an unshipped settlement group, this is elapsed whole days since the oldest settlement. |
| `first_seen_ms` | integer | Earliest relevant evidence time, Unix-epoch milliseconds. This is not necessarily the time the finding was first returned. |
| `last_seen_ms` | integer | Latest relevant evidence time, Unix-epoch milliseconds; a standing condition may use the report time. |
| `summary` | string | Human-readable sentence describing the condition. Not a machine-readable identifier. |
| `samples` | array of objects | Up to **5** representative evidence objects for this condition. Fields and units within each object are check-specific; samples are bounded evidence, not a complete ledger or a pagination cursor. |
| `hint` | string | Human-readable investigation or recovery guidance: where to look next. There is **no `next` wire field**. Do not execute a hint as an instruction automatically. |

Failures to serve the read (invalid params, permission refusal, store failure)
use error frames instead of a successful empty result. Findings are diagnoses,
not transport failures.

## Caps and current implementation differences

Both modules cap samples at 5 per finding and target **64 KiB (65,536 bytes)**
of serialized JSON. Neither emits a top-level truncation flag or continuation
token: a bounded reply is not a promise of exhaustive evidence.

| Aspect | Core | Routing |
| --- | --- | --- |
| Warning spelling | `warn` | `warning` |
| `key` granularity | Usually equals `check`; `unshipped_settled_work` and `waiting_on_campaign_branch` group by repository and branch/ref. | Separates conditions within a check, e.g. `provider/credential`. |
| Unknown params | Ignored. | Rejected (`deny_unknown_fields`). |
| Size accounting | Compact result object, excluding the `result` envelope; at most 65,536 bytes. | Compact response body including `result`; strictly below 65,536 bytes. |
| Trimming | Drains samples from the first finding that still has any, popping its last sample first. Once no samples remain, drops findings from the tail; retained findings keep their counts. | Keeps whole findings in severity order until the next would reach the cap, then omits the remaining tail. |
| Text caps | No general per-string summary/detail cap; total-size trimming is the bound. | All summaries clipped to 400 Unicode characters; whole-route sample `detail` and key-wall sample `reason` clipped to 160. Hints have no independent cap. |
| Evidence scan | Store-backed checks and current health report; some checks inspect standing conditions independently of the requested window. The periodic `unshipped_settled_work` scan examines the newest 200 settlements from the last 14 days that are older than 12 hours, independently of the requested window, and reports when this settlement window is cut. Its git-backed results are cached; the query never runs git. | At most 20,000 newest decisions in the window, plus current blocking state. Decision-based summaries say when the scan was truncated. |
| Tie ordering | Severity, descending count, then check name. | Severity, check rank, descending count, then key. |

For new modules, keep the entire response body below 64 KiB, emit at most
5 samples per finding, and document any scan limits or additional caps. Do not
infer completeness from `count` when the check's underlying scan was limited.

Core's `unshipped_settled_work` group keys encode `[repository, holding_ref]` as a
JSON string. A campaign's holding ref is its recorded integration branch; when
no branch was retained, the settlement's recorded commit is used instead. Each
group's `first_seen_ms` is its oldest examined settlement time, not the probe
time; samples are newest first. The group is `warn` after the 12-hour grace and
`error` once its oldest unshipped work reaches three days. The grace and severity
clock starts at settlement, except for a slice contained in its own campaign's
integration branch: its clock starts when the campaign closes. The 14-day scan
window still starts from each item's settlement time. Until the first
sweep of the 14-day window finishes, the summary notes that older settlements
have not been checked. If no examined items are unshipped, a `scan_limit` key
reports the incomplete sweep instead of claiming the unchecked items shipped.

`waiting_on_campaign_branch` is an `info` finding from the same sweep. It groups
unshipped slices whose work is contained in their open spec campaign's recorded
integration branch. The `key` encodes `[repository, integration_ref]` as a JSON
string. The finding carries `repository`, `integration_ref`, the sorted
`campaign_ids` represented in the group, and `oldest_age_ms` measured at sweep
time, which can be earlier than the reply's `generated_at_ms`. Here `count` is the number of slices
in the group, not the number of days. After the campaign closes or is cancelled,
unshipped slices on its integration branch move to `unshipped_settled_work` once
the close-time grace elapses. Slices off that branch use the usual settlement-time
grace, regardless of campaign state.

## Core: shared rooms numbered differently

`shared_room_numbers` reports one `warn` finding per shared room whose events
have other numbers on the serving computer than on another one. The `key` ends
with the room id. The sample carries `room_id` and what is known:

- `difference`, `first_hub_seq`, `last_hub_seq`: a record from the hub named a
  message by event id and by a number that isn't its number here. `difference`
  is the number here minus the number in the record. The two hub numbers name
  the first record that showed a difference and the one that showed the present
  difference first.
- `unnumbered_events`, `first_seq`: events without a hub number after the
  room's switch to the hub, among its newest 5,000. They exist only here.

`count` is the number of such events, or without any, the size of the difference.

## Core: slow store access

`slow_store_access` is keyed per operation label and examines a fixed 15-minute
monotonic window, independently of the requested history window. Labels follow
the dispatched wire operation or the background pass's task-local store label;
unlabelled callers use the enclosing store function's name. Displayed labels are
limited to 192 UTF-8 bytes; keys also include a stable hash of the full label.
The in-memory table retains at most 256 labels, evicting the least recently used.
Evidence is lost on restart or eviction; this is not a durable performance ledger.

A phase over 1 second warns; a phase over 10 seconds, or slow phases totalling
over 60 seconds in the window, errors. A slow phase is over 500 milliseconds.
Samples carry `label`, `duration_ms`, Unix-epoch `at_ms`, read/write `kind`, and
`phase` (`execution` or `wait`). Wait measures time until the backend hands the
closure its connection, including opening its read snapshot; execution includes
the closure and backend completion/commit. Writer-gate contention is wait, not
execution. The last three slow phases are retained, plus up to two older samples
that crossed the per-phase warning or error threshold. The rolling-sum error
basis is reported separately in `slow_window_total_ms_lower_bound`.

`count`, the summary's maxima, `execution_total_ms` and `wait_total_ms` cover all
store calls since collection began for that label. The finding's first/last
times bound its retained recent samples. `slow_window_total_ms_lower_bound`
sums the newest 128 slow phases still in the window. When more are present, the
retained sum already exceeds 60 seconds, so bounding evidence cannot change the
error decision. Queries return at most five samples per finding and use the
ordinary 64 KiB reply trimming. A completed phase over 2 seconds also emits one
stderr line per label per five minutes, naming both execution and wait times.

## Additive compatibility

Response envelope/result fields, per-finding fields, checks, and sample-object
fields may be added. Consumers must ignore unknown response fields, accept new
`check`/`key` values, and treat sample objects as check-specific extensible data.
The required fields and their types above remain stable; removing or changing
them is not additive. Severity values other than `info`, `warn`, `warning`, and
`error` are not defined by this v1 contract. Unknown request params are **not** a portable extension mechanism
because routing rejects them. Array/key order and summary/hint wording are not
API identifiers.

## Files and regeneration

- `request-empty.json`: empty params (default six-hour lookback).
- `request-window.json`: explicit 60,000 ms lookback.
- `request-max-window.json`: maximum seven-day lookback.
- `reply-healthy.json`: core's empty-store, healthy-report reply.
- `reply-core-findings.json`: core with a degraded health report and a recorded
  overdue effect intent; two findings with samples and investigation hints.
- `reply-unshipped-settled-work.json`: core's periodic snapshot of settled work items
  on an unmerged branch after the campaign closed, grouped with bounded item evidence.
- `reply-waiting-on-campaign-branch.json`: core's periodic snapshot of two settled
  slices waiting on their open campaign's integration branch.
- `reply-routing-findings.json`: routing with a ten-minute-old billing fence;
  one finding illustrating routing's `warning` spelling and condition key.
- `reply-routing-unscored-admissible-model.json`: one admissible model without a
  Fusiform operator grade, checked byte-for-byte by
  `unscored_admissible_model_vector_matches_bytes` against routing's report renderer.

### Routing: missing operator grade

Routing records models admitted by routing decisions. Only after Fusiform
publishes a non-empty operator grading table (`quality_scores` present), a model
without a grade produces one `unscored_admissible_model` finding at severity `info` if it
was eligible in the requested window. `model` is the canonical ID, or
`provider/model` when no canonical ID is known. The durable `first_seen_ms` is
set on the first such decision, not when diagnostics is read, and is unchanged
by later decisions or report windows. Gaining a grade deletes the record; losing
that grade starts a fresh first-seen on the next eligible decision.

The synthetic sample below includes these machine-readable fields:

```json
{
  "check": "unscored_admissible_model",
  "model": "synthetic-lab/ungraded-model",
  "first_seen_ms": 1799999990000,
  "severity": "info",
  "hint": "ask the operator to grade synthetic-lab/ungraded-model in Fusiform"
}
```

Flows match the check name exactly and correlate `model` plus `first_seen_ms`.

Replies are generated by the **serving implementations**, not manually composed:
core's `diagnostics_findings::reply` reads a migrated scratch store and a seeded
health report; routing's route harness calls `diagnostics_findings::handle` on a
permitted head route after recording a fence in the live store. Only the clocks
and evidence are fixed by the tests. The success envelope is the same
`{ "result": ... }` used by both handlers.
The unshipped-work sample also runs core's periodic collector over seeded
settlements, using fixed repository paths and fixed git-containment evidence.

Each crate's `diagnostics_findings_v1_vectors_match_serving_replies` test compares
the generated request/reply bytes against these files (UTF-8, serde_json pretty
printing, trailing newline). The wire normally uses compact JSON; whitespace
is a fixture convention, not a protocol requirement. Both crates also validate
the request windows. To regenerate intentionally, from the repository root:

```sh
UPDATE_DIAGNOSTICS_FINDINGS_VECTORS=1 cargo nextest run \
  -p prefrontal-base -p prefrontal-core-module --lib \
  -E 'test(diagnostics_findings_v1_vectors_match_serving_replies)'
UPDATE_DIAGNOSTICS_FINDINGS_VECTORS=1 cargo nextest run \
  -p prefrontal-base --lib \
  -E 'test(diagnostics_findings_v1_waiting_vector_matches_serving_reply)'
UPDATE_DIAGNOSTICS_FINDINGS_VECTORS=1 cargo nextest run \
  -p prefrontal-routing-module --bins \
  -E 'test(diagnostics_findings_v1_vectors_match_serving_replies)'
```

Review the generated diff, then run without the update variable to enforce the
byte match. A remote regeneration writes files in the remote checkout; copy
those generated bytes back before running the ordinary comparison tests.
