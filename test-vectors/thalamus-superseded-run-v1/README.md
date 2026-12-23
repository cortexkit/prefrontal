# Superseded run (v1)

A run sealed as `interrupted` because the runner started a newer send's turn
in the same history while an earlier run still looked active, and the runner
has no evidence of how the earlier turn ended. The runner-specific reason
`superseded_by_new_run` is the same on `run.status` and on the
`run_finished` event from `session.subscribe`.

Copied verbatim from Thalamus's `thalamus-superseded-run-v1` sample set (recorded
with a stand-in host and synthetic prompts, no live account, by
`thalamus-harness-runner` test
`runner::tests_isolation::a_new_opencode2_run_seals_an_unexplained_earlier_run_before_its_start`).
The shared `SHA256SUMS` file's own sha256 is
`03497ab4358448faf30f8d2befa35fe73ae3f2641cf0ef0a1b88c475d6778` and
`sha256sum -c` verified clean; both sample files here are byte-identical to
the shared copies.

- `run-status.json`: bare `run.status` result body of the ended run.
  `state` is `interrupted` and `reason` is the new runner-specific string
  `superseded_by_new_run` (open text: no prefrontal reason table names it).
- `run-finished.json`: full `session.subscribe` control frame for the same
  ending (`runner_event: run_ended`, `event.type: run_finished`), carrying the
  same `reason` beside `state: interrupted`.
