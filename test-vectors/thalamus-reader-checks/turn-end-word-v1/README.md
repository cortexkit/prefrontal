# thalamus-turn-end-word-v1

Thalamus's `turn_end_word` (llm-runner 0.10.37, CONTRACT §9.27) as its handlers answer
it, for the readers of `session.plan_view` (Chat Views, Occipital) and the plan composer
(Prefrontal).

Recorded by the runner crate's stand-in host tests
(`crates/thalamus-harness-runner/src/runner/tests_turn_end_word.rs`) with
`THALAMUS_TURN_END_WORD_SAMPLES` naming the output folder:

```
THALAMUS_TURN_END_WORD_SAMPLES=$PWD/out cargo test --locked -p thalamus-harness-runner --lib -- turn_end_word
```

Every file is a reply produced by dispatching the request through `Runner::dispatch` on a
stand-in host registered under that harness's name (OpenCode 2, Pi, Claude Code). Each is
the reply body inside the `result` envelope (or the refusal's `{code, message, detail}`
error body), decoded and re-encoded as pretty JSON with keys sorted; the wire bytes order
keys as the handler encoded them. `implementation_version` is the test build's `0.1.0`.

| File | Request | What it shows |
|---|---|---|
| `role-describe-<harness>.json` | `role.describe {}` | `capabilities` lists `turn_end_word` beside `plans` and `plan_view`; `check_describe` accepts it. |
| `plan-view-pending-<harness>.json` | `session.plan_view {}` after a `session.refresh` (generation 1, plan with `turn_end_word: "sent"`) is accepted and before it applies | The plan in force (generation 0) has no word, so `turn_end_word` is absent; `pending: {generation: 1}`. The pending plan's word is not served. |
| `plan-view-applied-<harness>.json` | `session.plan_view {}` after generation 1 applied at a run's start | `generation: 1`, `turn_end_word: "sent"`, no `pending`. |
| `plan-view-applied-word-pending-change-<harness>.json` | `session.plan_view {}` after a refresh to generation 2 (`turn_end_word: "done"`) is accepted, before it applies | Still `turn_end_word: "sent"` (the plan in force) with `pending: {generation: 2}`. |
| `admission-refusal-<harness>.json` | first `session.send` whose plan has `turn_end_word: "sent "` (trailing space) | `invalid_params {field: "plan.turn_end_word"}`; the test checks no session record was written. |

Harnesses: `opencode2`, `pi`, `claude-code`. The stand-in host serves the same plan the
same way under each name, so the `plan-view-*` files of the three harnesses are
byte-identical. On the Pi and Claude Code names the plan view runs as a recovery read
(`recovery_reads::LOCAL_BODIES`), because the stand-in stores OpenCode 2-shaped rows those
hosts' transcript readers refuse; `session.plan_view` reads no transcript. Pi's view is
served after the test reports Pi's tool order for the generation in force, as Pi's
extension does after each install.

Not declared: Antigravity and the fallback list (a module with no OpenCode 2 host answering
a route of another harness) serve no `session.plan_view`, so they can't declare the group;
any plan carrying the member is refused there with the same `invalid_params` error.

`SHA256SUMS` pins every other file in this folder.
