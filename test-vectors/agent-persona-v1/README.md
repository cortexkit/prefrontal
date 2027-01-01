# Alfonso persona choice and application

These samples come from the core management handler using a local desktop
operator route. Captures replace the runner's test scratch folder with
`/example/project` and the folder-dependent skill inventory revision with a
fixed value. `SHA256SUMS` pins every JSON capture in this directory.

- `details-catalog.json` uses the recorded package and version in effect,
  not the newer installed version listed in `persona_pending`. `details-default.json` shows a head that has not yet
  composed a plan and reports the installed default pin. Both use the installed
  package's display title; the active revision falls back to the package id if
  the package is not installed. `details-legacy.json` describes an active
  revision that still uses built-in material while the default catalog persona waits. `details-private.json` shows a
  private persona by its own title and the digest chosen for the head. The
  `agent.details` persona is
  optional: workers have no persona, and a head without an active revision
  omits it if the package is not installed.
- `details-pending-catalog.json`, `details-pending-private.json`, and
  `details-pending-version.json` show changes awaiting runner application: to a
  different package, to a private persona, and to a newer version of the same
  package. `persona_pending` has the same `id`, `title`, and `source` as
  `persona`, with `since_ms` if the waiting plan's request time is known.
  `details-persona-applied.json` shows that `persona_pending` goes away when the
  runner applies the chosen persona.
- `details-pending-base.json` shows a new version of the package that the persona builds
  on, while the persona's own version stays. `persona_base_pending` has the same form as
  `persona_pending` and can stand beside it. `agent.set_persona` with the Fonso's present
  persona and `apply: "now"` takes everything that waits into use.
- `configuration-persona-in-effect.json` shows `agent.configuration` editing the
  chosen persona, with `persona_in_effect` (`id`, `title`, `version`) identifying
  the differing persona that still runs.
- `choices-default.json` and `choices-catalog.json` show `agent.persona_choices`
  with only the default installed and with other catalog packages installed.
  Served root personas for Alfonsos are selectable. Dependency and
  quick-session personas are omitted. Only `@cortexkit/persona-swe-head` has
  `default: true`, which an app
  can use to preselect a persona for a new hire before sending its id.
  `current` marks the chosen persona, even before a runner applies it.
  `choices-without-agent.json` omits `current`; `choices-local.json` and
  `choices-unready.json` show non-selectable current personas.
- `choices-private-versions.json` lists two versions of one private persona.
  Only private choices have `latest`, true for the newest version of that
  persona; the others are older versions that heads may still run.
- `choices-catalog-titles.json` shows a titled package, a package that falls
  back to its name, and a titled package outside the `@cortexkit` namespace.
  Every choice includes a string `title`.
- `set-now.json` and `set-next-refresh.json` show the two accepted `apply` values
  on `agent.set_persona`. `set-default.json` omits `apply` and uses
  `next_refresh`, and passes `null` to select the catalog default. This leaves
  delivery to the next plan rebuild. `now` requests an
  immediate flush on an adopted head. The fixture has no
  runner session attached to the agent, so no reply reports a plan sent.
- `set-catalog.json` selects an installed root persona; `set-from-catalog.json`
  selects the fallback without advancing the applied catalog revision.
- `refused-apply.json` records an unknown `apply` value. `refused-catalog.json`
  refuses a non-root catalog persona. `refused-hire-in-progress.json` refuses
  a switch while the hire is still waiting for its initial persona plan. `refused-default-not-installed.json`
  shows a reset refused because the default isn't installed.
  `refused-stored.json` shows a `now` change that stored the persona and then
  failed before sending its plan: the refusal keeps its code and message and
  adds `"detail": {"stored": true}`.

The published `agent-details-v1`, `agent-details-v2`, and
`agent-details-runner-harness-v1` samples remain unchanged. Their tests compare
the corresponding live replies with the additive persona fields removed.

Regenerate from the repository root:

```sh
UPDATE_AGENT_PERSONA_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module \
  --features fault-seams,test-support --bin ck-prefrontal \
  -E 'test(=agent_details_vectors::agent_persona_vectors_match_real_handler)'
```

For remote captures, also set `AGENT_PERSONA_VECTORS_OUTPUT` to an untracked
output directory and copy its `agent-persona-v1` captures and checksum file back.
Run the same filtered test without the update environment to verify the pins.
