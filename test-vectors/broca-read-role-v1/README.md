# Known read-role envelope: real before/after replies

There are **58 untouched reply/frame bodies**, 29 per endpoint. `SHA256SUMS` covers all
bodies, this README, `PROVENANCE.json`, and the independent four-golden delta audit.

## What changed

The known stored message role is now appended to the runner-neutral read envelope,
using exactly `system`, `user`, `assistant`, or `tool`. Broca's stored `Message.role` is
closed over these four values: there is no persisted unknown-role case to omit. No body,
WAL record, stored message, digest, history version, or capability declaration is changed.

Every conversation used one synthetic user prompt, one assistant tool call, its tool
result, and a final assistant text answer. The literal expected roles are
`user, assistant, tool, assistant`; the test does not compute them from the implementation.

The affected raw response families are:

- `read-default`: `session.read {}`.
- `read-head`: newest/head selection, `session.read {"limit":4}`.
- `read-range`: explicit ordinal range, `{"from_ordinal":1,"limit":4}`.
- `read-page-1` through `read-page-4`: four one-entry ordinal pages, collectively including
  the user, assistant with its tool call, tool result, and final assistant.
- `read-facts`: the same entries with `include_display_facts:true`.
- `read-descriptors`: the same entries with `media:"descriptors"`; the body and content
  identities are not changed by adding an envelope role.
- `history-raw`: `session.history {"limit":4}`, which uses the same read-entry serializer.

The remaining artifacts are unchanged-schema controls:

- `history-display` already carried the normalized role in `row.role`; it still does.
- `head-control` is `session.head`, which has no ReadMessage envelope.
- `run-result-control` carries a distinct `final_message {ordinal,mid,text}`, not a
  ReadMessage envelope.
- `subscribe-control-*` carry dedicated durable control units/live events, not
  ReadMessage envelopes. In particular the private assistant payload is not a read row.

`form:"display"` is a **session.history** option. Strict `session.read` parameters do
not define it; no new request alias or compatibility shim was added.

## How these bytes were obtained

The native `known_roles_are_served_on_every_read_message_envelope` regression runs the
existing fake-executor/file-WAL/SQLite rig through the **real serve_connection** over an
in-process subc duplex. The synthetic tool and model do not contact providers or live
stores. Every sample is the exact returned frame's `body`, captured before parsing or
normalizing; no RPC envelope was rebuilt by the sampling code. The before and after
fixtures are separate fresh sessions, so generated run/lineage IDs, write/call timestamps,
history versions, opaque cursors, and frame digests naturally differ. The public
fixtures replace generated run IDs with same-width synthetic IDs without making
separate sessions match.

The baseline test records all 29 bodies before checking roles. It fails with
the baseline serializer because the default user envelope has no role, and
passes with the updated serializer. `PROVENANCE.json` lists the capture inputs
and the unaffected surfaces used as controls.

`GOLDEN_DELTA.json` records a separate comparison of four producer read goldens.
The only change to those goldens was one added role per entry (16 total). Removing
that member restores the original bytes, including member order, body contents
and descriptor digests.
