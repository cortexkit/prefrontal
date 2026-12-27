# `agent.person_wrote` (`person-wrote/v1`)

When the person writes to a chat on this computer — text, a photo alone or shared
text — Chat Views (`reserved:occipital`) tells Prefrontal with `agent.person_wrote`
instead of calling `dnd.clear` first. Cores that serve it advertise the capability
`person-wrote/v1`.

```json
{"runner": "broca", "harness": "broca", "session": "…", "written_at_ms": 1798300000000}
```

answers:

```json
{"woke": true, "held": false}
```

## Rules

- **Who may call it:** only the daemon-attested principal `reserved:occipital` on a
  management route with no scope. The harness and session that the caller names for
  its route don't matter (up to 0.1.3 a session other than an empty one was refused).
  Every other caller or scope gets the `occipital_required` error before anything is
  read or written.
- **Which Fonso:** the live Fonso (`head`, `hiree` or `workspace_head`) whose current
  residence on this computer has harness `harness` and session `session` and whose
  runner for that chat is `runner`. A worker's chat, another agent role, a quick
  session, a Fonso's previous chat, a chat nobody knows, or a Fonso whose residence
  is not held on this computer answers `{"woke": false, "held": false}` with no error.
- **What ends:** the `person` claim of the `move_hold` layer (the person's Sleep),
  and only when that Sleep holds the Fonso and its latest setting time is strictly
  before `written_at_ms`. The latest setting time is the claim's `set_at_ms` column
  (falling back to `created_at_ms` when it is null, for example on a row imported
  from an older core); `created_at_ms` itself keeps the start of the continuous hold.
  A Sleep set again after `written_at_ms` stays.
- **How it ends:** inside one write transaction, overdue expiries commit first, then
  the `person` claim is deleted and the same post-clear steps as a person's Wake on
  `move_hold` run: the layer's deadline and remaining claims are reconciled, and if
  no `move_hold` claims remain the layer expires at now, the DND episode closes,
  paused item expiry clocks get their paused time back and an open release record
  sends what waited (unless ordinary Do not disturb still holds the episode open).
- **What stays:** a `move` or `restart` claim never ends here (unlike `dnd.clear` on
  the person's route, which also clears `restart`). Ordinary Do not disturb
  (`user_fleet`, `user_agent`, `agent_self`) is never touched. `dnd.clear` itself is
  unchanged.
- **The answer:** `woke` is true only if this call deleted an unexpired `person`
  claim. `held` is true if a `move` or `restart` claim holds the Fonso afterwards.
  Both can be true at once (for example a move claim holds the Fonso even after its
  Sleep ended).
- **Clock and repeats:** a `written_at_ms` in the future counts as now. Repeating a
  call changes nothing and reports `woke: false`.
- **Errors:** invalid or extra request fields give `invalid_params`. A store that
  cannot be read or written gives `store_unavailable` (an error frame, never a
  `{woke: false}` reply) so the caller repeats.

## Samples

Ids are synthetic.

- `woke.json`: person Sleep set before `written_at_ms` -> `{"woke": true, "held": false}`; the Sleep claim is gone.
- `sleep-began-later.json`: person Sleep set after `written_at_ms` -> `{"woke": false, "held": false}`; the Sleep claim remains.
- `not-asleep.json`: Fonso with ordinary Do not disturb and no Sleep -> `{"woke": false, "held": false}`; Do not disturb remains.
- `held-by-a-move.json`: Fonso held by a `move` claim and no Sleep -> `{"woke": false, "held": true}`; the `move` claim remains.
- `quick-session.json`: a quick session's chat -> `{"woke": false, "held": false}`.
- `unknown-chat.json`: a chat nobody knows -> `{"woke": false, "held": false}`.
- `other-sender.json`: `reserved:other-module` on an unscoped route -> `occipital_required`; the target's Sleep claim remains.

The JSON files are recorded through the real serving handler (route bind,
dispatch and store) by `agent_person_wrote_samples_match_serving_handler`, which
also checks `SHA256SUMS` when not recording. Verify checksums with
`shasum -a 256 -c SHA256SUMS` (or `sha256sum -c SHA256SUMS`). Record them anew with:

```sh
UPDATE_PERSON_WROTE_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module \
  --features fault-seams,test-support --lib --bins \
  -E 'test(/agent_person_wrote_samples_match_serving_handler/)'
```
