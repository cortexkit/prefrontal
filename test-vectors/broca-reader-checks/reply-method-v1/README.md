# Model Runner reply-method wire samples

These are real serve-path JSON bodies from a fixture session. The actor, store,
and subscription stream are the production implementations; the model and tool
responses are scripted. No model-provider credentials are needed.

The session starts with `plan.reply_method: "say"`. While the first tool call
is held, the owner submits a replacement plan with `"text"`, then later one
that omits the member. Each change applies between model steps. The first
assistant row stays `say`, the second stays `text`, and the third is unstamped;
user and tool messages are always unstamped.

| File | Request or observation |
| --- | --- |
| `role.describe.reply.json` | `role.describe {}` on the declaration build. |
| `session.subscribe.live.frames.jsonl` | `session.subscribe {"from":"live"}` before the run, after the initial attach frame. The first `run_started` carries `say`; the two `reply_method_changed` controls carry `text` and explicit `null`, before the corresponding message starts and text deltas. |
| `session.head.say.reply.json` | `session.head {}` while the replacement plan is pending. |
| `session.head.text.reply.json` | `session.head {}` after the first apply, while the second model step is still answering. |
| `session.head.cleared.reply.json` | `session.head {}` after the final step; `last_run_reply_method` is absent, not `null`. |
| `session.plan_view.pending.reply.json` | `session.plan_view {}` before apply. The effective plan's `say` is present; the pending plan does not expose a method. |
| `session.plan_view.applied.reply.json` | `session.plan_view {}` after applying the plan with `text`. |
| `session.history.display.reply.json` | `session.history {"form":"display"}` after the run. The two stamps are on the matching assistant rows. |
| `session.read.plain.reply.json` | `session.read {}` after the run. No entry includes the new member. |
| `session.read.opt-in.reply.json` | `session.read {"include_reply_method":true}` at the same cursor. The only byte difference is the stamp beside the assistant entries' `mid`. |

Rebuild the samples using the declaration tree and the focused fixture:

```sh
export BROCA_REPLY_METHOD_SAMPLES_DIR="$PWD/.cortexkit/internal-docs/samples/reply-method-v1"
nice -n 10 env CARGO_INCREMENTAL=0 cargo nextest run --locked -p broca-module-serve \
  --features test-clock --test session_change \
  -E 'test(reply_method_switches_after_durable_apply_and_before_live_and_replayed_steps)'
```

Message ids, cursors and timestamps are minted by the fixture and can differ
between captures. `SHA256SUMS` pins this capture, not those minted values in
future captures.
