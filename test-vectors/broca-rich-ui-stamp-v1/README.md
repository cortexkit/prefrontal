# Broca rich-UI stamp serve-path samples

Exact response and frame bodies, including the producer's trailing newlines.
`SHA256SUMS` is copied unchanged;
the Rust sample tests verify all five files against it.

The `rich_ui_stamp` tests in Broca's `head_read_additions` integration suite
seed a synthetic frozen manifest
and completed run in the rig's WAL, then uses the production session-bound
management adapter. No real conversation, credential, or live Occipital fetch is
included.

- `session.history.json`: display history; the assistant's `row.rich_ui` is stamped.
- `run_started.json`: subscription frame; `event.rich_ui` is stamped, while the
  legacy `unit` is unchanged.
- `session.head.json`: `result.last_run_rich_ui` beside `last_run_state`.
- `session.read.opt-in.json`: `include_rich_ui: true`; the assistant entry has
  `rich_ui` beside `mid`, outside `message`.
- `session.read.default.json`: default read with no stamp members. Removing the
  assistant stamp from the opted-in reply gives the same parsed response.

The stamp is absent, never null, when unavailable. No `role.describe` capture was
provided; capability coverage derives an additive `rich_ui_stamp` group from a
previously pinned role description rather than calling it a producer capture.
