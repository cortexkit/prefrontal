# Thalamus run errors with limit_window (v1)

Recorded on Linux from Thalamus `c20f9476d9` (llm-runner 0.10.20) by the
stand-in runner test `a_withheld_refusal_builds_the_runs_error_from_routings_answer`.
Routing is a stand-in that refuses the account with `account_pool_exhausted`
and `detail.limit_window: "seven_day"`. No live store or account was used.

- `run-status.json`: `run.status` of the ended run. `error.limit_window` is new.
- `session-head.json`: `session.head`. `last_run_error.limit_window` is new.

The member is absent when Thalamus doesn't know the window. Values seen
today: `five_hour`, `seven_day`, `credit`.
