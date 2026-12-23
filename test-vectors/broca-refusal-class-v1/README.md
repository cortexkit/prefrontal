# Run-resolution refusal bodies, before and after classification

Every file is the exact error body broca's serve path answers a refused `session.send` with, as
bytes. They were produced by `crates/broca-module-serve/tests/it/resolution_refusal_class.rs`
(`each_resolution_refusal_has_one_body_on_every_path`) over synthetic sessions: an executor that
refuses the run before it starts with the `RunError` the module's resolution returns for each
cause, on a real `serve_connection`, registry and session actor.

- `before/` — baseline (broca-module sources at the
  base, same test; for the `module_stopping*` files, broca-module-serve's sources at the base too).
- `after/` — this change.
- `core-plan-send/` — the path Core sends on, copied out of the two folders above:
  `<case>.before.json` and `<case>.after.json`. A first send with session class `consult` (kept in
  the new session storage), a fetch plan and a daemon-attested scope stamp.

File names in `before/` and `after/` are `<case>.<storage>.<plan>.json`:

- storage `todays`: the session is kept in today's WAL storage; `new`: in the new session storage
  (session class `consult`, as the daemon configures it).
- plan `plain`: no fetch plan; `plan`: the send carries a fetch plan.

The refusals because broca is stopping come from the same file
(`a_keyed_resend_refused_while_stopping_is_answered_after_the_restart` as well): after
`begin_stop`, `module_stopping.<storage>.<plain|plan>.json` is a first send to a new session,
`module_stopping_resend.<storage>.plan.json` is a keyed resend of a send already admitted and
finished (after the restart that resend is answered from the record with the original run), and
`module_stopping.<storage>.cancel.json` is a `run.cancel` of that run, an operation other than a
send.

Every send also carries `model: {provider: "google", model: "antigravity-gemini-4-carbon",
variant: "high"}`, `session_class: "consult"` and a head scope stamp owned by `prefrontal-core`.

## What changed

- New storage (`*.new.*`): before, every refusal came back as `open_failed` with no `detail`,
  because the store actor turned the typed refusal into a plain string. After, it is the same body
  today's storage answers: `variant_unsupported`, `open_failed` with `detail.class`, or `transient`. For the transient causes the message changes too, from
  `open failed: run admission temporarily unavailable: …` to `transient admission failure: …`, which
  is today's storage's message for the same cause.
- `variant_unsupported` gains `detail.class: "permanent"` on both storages.
- `transient` gains `detail: {"class": "transient"}` on both storages.
- `open_failed` for a permanent resolution cause was already classified on today's storage and is
  byte-identical there (`cmp` reports it equal).
- The vault credential listing not having loaded yet is answered with the runner contract's
  retryable code: `credentials_unavailable` becomes
  `{"code":"transient","message":"the vault credential listing has not loaded yet","detail":{"cause":"credentials_unavailable","class":"transient"}}`
  on both storages, with the message unchanged.
- A request refused because broca is stopping (`module_stopping*`, sends and other operations,
  first sends and keyed resends) changes from `open_failed` with no detail to
  `{"code":"transient","message":"open failed: module is stopping","detail":{"cause":"module_stopping","class":"transient"}}`,
  with the message unchanged: the request did nothing and may be repeated after the restart.

Check the files against `SHA256SUMS` with `shasum -a 256 -c SHA256SUMS` from this folder.
