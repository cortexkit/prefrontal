# Quick-session persona choices, v1

These samples come from the serving management handlers with synthetic installed
catalog packages and private personas. The desktop and paired phone
can use both operations.

- `read-default.json`: When no choices are stored, the three starters are
  returned in chat, code, code-web order without storing them. The candidates
  include installed session personas, a catalog fork of Code, a catalog persona
  with no base, and a private persona. They exclude the persona-base chain,
  the private persona on the embedded base, and dependency-only packages.
  Beside them, `without_project` says that a session can start without a
  project, and `set_model` that `session.set_model` changes the model of a
  running one. A computer that can't leaves the member out.
- `set-accepted.json` and `read-stored.json`: The computer stores exactly three
  names, in the submitted order. The reply returns their current metadata,
  including the custom package's optional title.
- `set-private.json`: The private slot uses the `local:persona-<slug>@<digest>`
  string from `persona.list` and returns the digest as `version`.
- `read-not-installed.json`: A removed package stays in its slot until the
  person picks a replacement. No version is returned for that slot, and the
  removed package is no longer a candidate.
- `read-unsupported.json`: An installed persona with a checked capability
  at recommended need that uses Search or Pinned delivery is not usable in a quick session.
- `set-wrong-count.json`: A request that doesn't contain exactly three names
  returns `invalid_params`, without a slot.
- `set-not-installed.json`, `set-not-a-session.json`, and
  `set-delivery-unsupported.json`: The first refused slot is reported as
  `detail.slot` (zero-based). Delivery refusals also report `detail.capability`.
- `open-delivery-unsupported.json`: The same delivery rule applies to
  `session.open`, with `detail.capability` but no slot.

A failed set leaves every slot unchanged. To restore the defaults, send all
three starters again using the same operation. The title is the package's
optional `title` or, when absent, its name. The installed description is its
summary. The slots are choices for the picker, not an allowlist for `session.open`.

Only `session.personas` returns `candidates`, ordered by title and then `persona`.
Each candidate has `persona`, `title`, `description`, `version`, and
`eligible`. An ineligible candidate has a `reason` with the same refusal code as
`session.set_personas`, plus `capability` for unsupported delivery or `package`
and `version` for a missing private dependency. The reason has no slot because
it applies whichever slot the person is editing. A mandatory or recommended
`prefrontal:` capability is ineligible; an optional one adds no quick-session tool.

Verify or re-record (set `UPDATE_QUICK_SESSION_VECTORS=1`) with:

```sh
cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(=app_operation::quick_sessions::tests::quick_sessions_persona_vectors_match_serving_handlers)'
```

Set `QUICK_SESSION_VECTOR_OUT` to an absolute writable directory to record into
its `session-personas-v1` subfolder instead of the checkout.
