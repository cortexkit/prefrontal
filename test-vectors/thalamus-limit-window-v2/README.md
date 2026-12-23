# Thalamus run errors with limit_window (v2)

Recorded on Linux from Thalamus `d6877503f0` (llm-runner 0.10.20) by the
stand-in runner test `a_withheld_refusal_builds_the_runs_error_from_routings_answer`.
Routing is a stand-in that refuses the account with `account_pool_exhausted`,
`detail.retry_after_s: 120`, `detail.reset_at_ms` and `detail.limit_window: "seven_day"`.
No live store or account was used. v1 stays unchanged beside this set.

Change from v1: routing's `reset_at_ms` is routing's time to ask again, not the
provider's reset, so the run error no longer carries it as `resets_at_ms`.
Routing's wait stays in `retry_after_secs`. `resets_at_ms` on an
`account_limit_exhausted` run error now comes only from the provider: a sign-in
plugin's `exhausted` report or the Claude Code gateway's own 429.

- `run-status.json`: `run.status` of the ended run.
- `session-head.json`: `session.head`, with `last_run_error`.
