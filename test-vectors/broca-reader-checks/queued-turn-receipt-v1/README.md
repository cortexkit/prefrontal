# Plain queued send: turn receipt

These are untouched response bodies from the in-process module serve handler, backed by a real
temporary session store and a scripted provider. The project, session, send IDs, prompts, model
and deployment identity are synthetic. No live stores, tools or credentials are used.

- `before/`: the plain queued send after its run completed, using production code from
  `8219a30f8eadd869b11e1d58ab983b3bf6672067` with the regression test added. All three replies
  name the run, but none has `delivered`.
- `after/`: the same scenario with the fix. Each reply has `delivered.as == "turn"` and
  `delivered.ref == run_id`. The run ID may differ between captures because it is derived from
  the synthetic session's scratch path.
- `immediate/`: the fixed build's replies for the first send, which started directly. They name
  its run, but omit `delivered`. Each matches its baseline capture byte for byte except for the
  synthetic run ID.

In each directory, `session.send_status.json`, `send.status.json` and `resend.json` are the two
status methods and the identical `session.send`, respectively. Status was read with the actor
closed for the queued send after reopening the store; the re-send reopened the actor. Verify the
raw bytes with `shasum -a 256 -c SHA256SUMS` from this directory.

To capture these replies, set `BROCA_QUEUED_TURN_SAMPLE_DIR` to an absolute output directory and run:

```sh
nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve -E \
  'test(=provisional_run_status::a_plain_queued_send_reports_its_own_turn_across_reopen)'
```

The baseline assertion fails after the test captures the response bodies.
