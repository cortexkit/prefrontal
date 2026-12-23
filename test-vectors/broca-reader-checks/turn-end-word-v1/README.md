# broca turn_end_word samples (v1)

Frame bodies broca served through its real serve loop, log writer and episode executor
(`crates/broca-module-serve/tests/session_change.rs`), printed by
`BROCA_CAPTURE_SAMPLES=1 cargo nextest run --locked -p broca-module-serve --test session_change --no-capture -E 'test(turn_end_word)'`
on the Linux build server.

- `session.plan_view.before_word.json`: the applied plan (generation 0) carries no word, so
  the reply has no `turn_end_word`.
- `session.plan_view.word_pending.json`: after `session.refresh` accepted the same plan with
  `turn_end_word: "sent"` (generation 1, policy `immediately`). The word is pending, so it is
  not served; `pending.generation` is 1 and system text and tools are unchanged.
- `session.plan_view.word_applied.json`: after the next run applied generation 1, the reply
  serves `turn_end_word: "sent"` with the same system text and tools.
- `session.refresh.turn_end_word_invalid.json`: the error body of a `session.refresh` whose
  plan carries `turn_end_word: "sent "` (trailing space), refused before any fetch or write.

`applied_at_ms` is 1 because the test rig's clock starts there.
