# Local head release samples, version 1

These samples use synthetic identities and come from the real Prefrontal app
handlers on an operator route. The two fleet samples contain the selected
`result.agents` row, not the response envelope or the process-specific token.

- `agent-details-held-elsewhere.json`: `agent.details` after the local residence
  was released. `detail.holderBox` is the other computer from the confirmed
  Entorhinal location, not a live location lookup or a guess from the address.
- `fleet-held-elsewhere.json`: the same release in `fleet.status`, with the
  local `residence` now `null`.
- `fleet-live-again.json`: the same agent adopted a live session locally again,
  so `releasedHere` is absent. An existing `fleet.status_watch` subscription
  receives `releasedHere: null` in the patch that clears the field.

`atMs` is the time Prefrontal released the local residence, not the provider's
session-end time. `endConfirmed` says whether the session end was confirmed;
in the sample, the provider returned `not_found`, so it is `false`. A location
claim on its own, a retirement prevented because several heads appeared to
move at once, and old end receipts without recorded release evidence do not
produce the field. Fleet membership
is unchanged; a deleted or merged identity's release can appear in its details
but does not keep that identity in fleet.

The reason is `held_elsewhere` after a confirmed location on another computer,
`moved` after a committed move away, `deleted` or `merged` after local retirement
of an identity. `registration_lost` is retained for cleanup of legacy Pi
residences whose plugin registration disappeared.

## Reproduce

From the repository root:

```sh
UPDATE_RELEASED_HERE_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins \
  -E 'test(=phone_watch::tests::fleet_released_here_vectors_follow_local_retirement_and_readoption)'
```

Without the update variable the test compares the three samples and
`SHA256SUMS` byte for byte. The same test checks both watch patches.
