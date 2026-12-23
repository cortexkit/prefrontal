# llm-runner 0.8.11 real serve-path samples

All serve samples are unnormalized JSON frame bodies from `delivery_rig`'s real
in-process Subconscious connection, not reconstructed typed replies. Dynamic run IDs,
incarnations, timestamps, history versions and digests naturally differ across runs.
`SHA256SUMS` covers every listed JSON body, including the two separate model pins.
The fixtures contain only synthetic text and synthetic module principals.

## The original 57-body comparison

- `before/` (22 bodies) and `before-denied/` (6 bodies) retain the original
  0.8.7 runner / 0.17.9 kit / 0.1.2 compaction-view serving implementation.
- `after/` (23 bodies) and `after-denied/` (6 bodies) are regenerated from the
  corrected writer. The additional stream body is `notice_delivered`.
- The carrying ride in `before/session.*` and `before/subscribe.*` was recorded
  **before the envelope**, as a legacy `SendDelivered` with no `ride`. Its ordinary
  read/history output remains `worked\n\nsynthetic notice ☃`.
- The carrying ride in `after/session.*` and `after/subscribe.*` was recorded
  **with the writer enabled**, using the `rides-v2/v1` envelope. Its tool output is
  `worked` on every application path. Notice text is separate in opted-in facts
  and the event, and is still joined by the shared renderer for the model.
- The denied-call fixtures contain no riding send: they exercise the denied
  result's call identity in reads and live frames, not a legacy/envelope transition.

`role.describe.json` is discovery; `session.head.json` is the session head;
`session.read.default.json` is the default read; `session.read.facts.json` opts in
with `include_display_facts`; the raw/display history files exercise their named
forms. Numbered `subscribe.N.json` files preserve stream arrival order.
The after discovery also includes the `routed_accounts` addition (`apikey`).

Legacy records receive neither notice facts nor notice events. Their existing
subscribe ToolResult and compaction entry already served the tool's own output;
those shapes and compaction's separate `delivered` metadata are preserved.
There is no history rewrite or `history_version` increment for the read correction.

## Added Core-reader comparison: nine files on each side

`core-before/` is the first 0.8.11 implementation, **before the serving
correction**, not 0.8.7: 0.8.7 could not emit `cursor_expired`.
`core-after/` is the corrected final writer. The two turns in this fixture have
no riding sends, so neither turn belongs to the legacy/envelope ride categories.
Every file below exists in both directories:

| File | What the real frame body shows |
| --- | --- |
| `session.send.accepted.json` | An accepted first send, `state: active`, its run ID and admission baseline. |
| `session.send.pending.json` | A second send durably queued while the first model call is held, `state: pending`, with its submission ID. |
| `session.send.refused.json` | An actual ERROR from retrying the pending send ID with a different prompt: `send_id_reuse`, `detail.field: prompt`. No fabricated refusal. |
| `run.status.json` | The first run after completion, including its final finish reason and usage. |
| `run.result.json` | The same completed run, with final message identity and text. |
| `session.read.page.0.json` | A two-entry page returning ordinals 1 and 2 (`m0`, `m1`); its `next_from_ordinal` is 3. |
| `session.read.page.1.json` | The next request follows that exact continuation and returns ordinals 3 and 4, with no further continuation. |
| `session.subscribe.cursor_expired.error.json` | The ERROR frame body for a well-formed position-only cursor, before any event. |
| `session.subscribe.invalid_params.error.json` | The ERROR frame body for a malformed cursor missing `sub_index`, with `detail.field: from`. |

## Model-byte equality pins

`model/frozen-ride-request.json` and `model/physical-append-request.json` pin the
same synthetic model-input body. One uses the shared frozen-ride renderer; the
other physically appends the same text using the legacy helper. Both exact bodies
are asserted independently against a literal and against each other. These two
files are model-input pins, **not serve-response captures**.

## Capture

The bodies come from Broca's filtered `upgrade_wire_samples`,
`denied_call_wire_samples`, `core_reader_wire_samples` and model pin tests, run
with `BROCA_CAPTURE_SAMPLES=1`. No body is pretty-printed or normalized after
capture. There are 77 JSON bodies: the 57 of the original comparison, 18 added
core-reader bodies, and the two model pins.
