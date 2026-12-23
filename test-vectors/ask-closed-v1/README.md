# Closed ask reads, v1

Each JSON file is an `ask.get` request and reply from the real management
handler on the direct desktop operator route. The test uses fixed ask IDs and
times and replaces only the fixture's session and agent IDs with placeholders.
It records asks using the store, sends answers and the dismissal through the
handler, and uses the store's delivery and lifecycle transitions to set up the
remaining reads. No reply fields are synthesized. `SHA256SUMS` covers all eight
JSON files.

| File | Case |
| --- | --- |
| `answered-option.json` | Selected an option label; answer delivered. |
| `answered-free-text.json` | Answered in the person's own words; answer delivered. |
| `answered-form.json` | Answered a choice and a text question in round 1; answer delivered. |
| `answered-undelivered.json` | Answer persisted, not yet delivered; no `resolution` or `resolutionAtMs`. |
| `dismissed-with-note.json` | Operator dismissed the ask with a note. |
| `auto-proceeded.json` | Veto window elapsed; proceeded on the default with no answer. |
| `cancelled-task-ended.json` | The task completed; its outstanding ask was cancelled. |
| `cancelled-withdrawn.json` | A pending request was cancelled by ID without a stored reason. |

## Closing fields

`ask.get` serves the [stored ask fields](../../crates/prefrontal-core/src/ask/types.rs)
and [adds aliases and resolution metadata](../../crates/prefrontal-core-store/src/ask.rs):

- **Answered:** `answer` and `answeredAt` (also `answeredAtMs`). A form also
  has per-question values in `rounds[].answers`. The
  [delivery write](../../crates/prefrontal-core-store/src/ask/forms.rs)
  gives these delivered answers `resolution: "answered_delivered"` and
  `resolutionAtMs`; the undelivered sample has neither field.
- **Dismissed:** `canceledAt`, `resolution: "dismissed"`, and `resolutionAtMs`.
  The **note is in `answer`**, not in `resolution`, even though the dismissal
  operation takes the note in a parameter named `resolution`
  ([dispatch](../../crates/prefrontal-core-module/src/dispatch.rs),
  [store write](../../crates/prefrontal-core-store/src/ask.rs)).
- **Cancelled:** `canceledAt`. Task terminalization supplies a cause in
  `resolution` (here `execution_completed`), with `resolutionAtMs`
  (task lifecycle terminal cleanup and cause mapping,
  [store write](../../crates/prefrontal-core-store/src/ask.rs)).
  Per-request cancellation of a pending ask records no cause and returns
  neither resolution field ([store write](../../crates/prefrontal-core-store/src/ask.rs)).
  The absence of a cause is not an explicit withdrawal marker.
- **Proceeded on silence:** `autoProceededAt` and the original `defaultDecision`;
  the single-question sample has no `answer` or resolution fields
  (task lifecycle veto-window handling,
  [store write](../../crates/prefrontal-core-store/src/ask/forms.rs)).
- **Expired:** No separate `ask.get` case or field. The
  [store's closing states](../../crates/prefrontal-core-store/src/ask.rs)
  have no distinct expired state; `expired` is the list label for the
  auto-proceeded row, so there is no separate expired vector.

## List outcomes and retention

For user asks, [`agent.details.closedAsks`](../../crates/prefrontal-core-store/src/agent_details_closed_asks.sql)
includes both kinds of cancellation as `outcome: "dismissed"` and an
auto-proceeded ask as `outcome: "expired"`. It checks `answeredAt` first,
so a row with an answer timestamp is `answered` even if also cancelled.

`ask.get` has no read-time age cutoff. The
[manager's retention pass](../../crates/prefrontal-core-module/src/manager_runtime.rs)
deletes asks whose stored `resolution_at` is older than 30 days, in batches,
[except asks still held](../../crates/prefrontal-core-store/src/ask/retention.rs).
After deletion, the operator gets `{"result":null}` with **no error code**;
the [session-scoped read](../../crates/prefrontal-core-module/src/dispatch.rs)
instead reports `result.code: "not_found"` for a missing ask. An answered but
undelivered ask with no stored `resolution_at` is not eligible for that prune.

## Reproduce

The test compares the pretty-printed JSON and checksum manifest byte for byte:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(=page_bundle_wire_tests::ask_closed::ask_closed_vectors_match_real_handler)'
```

Set `UPDATE_ASK_CLOSED_VECTORS=1` to regenerate. Leave it unset for verification.
