# Session describe wire samples

These are replies from Prefrontal's real management handler for `session.describe`,
the read of `session-description/v1`. A module that serves a session names the
session's scope and gets to know what the session is and what its plan says about
it. The answer is for display and for choosing a rule, never proof of who is calling.
All names, packages and projects are invented.

| Sample | What it shows |
|---|---|
| `fonso` | a Fonso, with the persona package that serves it |
| `worker-built-in-role` | a coding worker with the built-in role: `package` is `null` |
| `worker-package-role` | the same contract, filled by an installed package |
| `reviewer-seat` | a panel seat of a review: `read_only` is `true` |
| `program-run` | a code program's run, described by the session that started it |
| `replaced-plan` | the plan a run still goes by, after a newer one was applied |
| `current-plan-after-a-change` | the same worker without `plan_id`: its newer plan |
| `invalid-params`, `scope-unknown`, `scope-epoch-stale`, `plan-unknown`, `not-ready` | the refusals |
| `scope-unknown-from-a-phone` | a caller who may not ask gets the bytes of a ref that never existed, although this scope is live |

- `role.contract` is `null` for a kind of work that has no role contract, for example
  the step of a review that gathers files.
- `role.package` is the package's name without a version, so that a rule about a role
  doesn't break with each new version. `role.package_version` holds the version, for a
  private persona its digest. Both are `null` for a built-in role.
- `session` has the names of Prefrontal's own scope record, the same as in every other
  answer of Prefrontal. A runner may bind its routes to a provider under other names, so
  don't join a program's conversation to its session's by them. The daemon's stamp on the
  program's route names the parent scope, and the runner's route to the provider stands
  under that same scope.
- `plan_id` is the lowercase hex SHA-256 of the RFC 8785 bytes of the plan as the runner
  received it.

Scope refs are random. The generator replaces each real one by a fixed value after the
handler has answered for it.

Regenerate from `crates/prefrontal-core-module/src/session_describe_tests.rs` with:

```sh
UPDATE_SESSION_DESCRIBE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/session_describe_samples_match_the_real_handler/)'
```

Omit `UPDATE_SESSION_DESCRIBE_VECTORS=1` to verify the checked-in samples and their
`SHA256SUMS` instead of rewriting them.
