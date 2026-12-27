# Agent DND v1 — wire samples for the phone app

Sample-set tag: `agent-dnd-v1`. These preserved JSON samples were captured by the
real core management-route handler, not a client model. `SHA256SUMS` covers every
JSON sample in this directory. The original fleet observations below describe the capture at that
tag; the retired fleet residence operations are not served or aliased. Current
`fleet.status` and `fleet.status_watch` samples are in `../fleet-status-v1/` and
`../phone-watch-v1/fleet.status_watch/`.

- `set-fleet.json` / `set-agent.json`: timed user requests and successful results.
  A supplied `until_ms` is an integer deadline in Unix milliseconds, later than now.
  Re-setting a layer replaces its deadline; `replaced_until_ms` is the previous
  deadline, or null if there was no layer or it had no deadline. User layers have
  no one-hour cap.
- `fleet-three-layers-active.json`: full `agent.fleet_residence` result, including
  all three layers. `dnd_until_ms` is the maximum applicable committed deadline.
  `dnd_layers` contains `{layer, until_ms}` in user-fleet, user-agent, agent-self
  order. Both fields are absent when no layer applies (not null or an empty array).
- `watch-partial-expiry.json`: the fleet layer expired but the other two remain.
  The latest deadline did not change; the layer array and row token still change.
- `clear-agent.json`: clearing only the user's per-agent layer.
- `watch-agent-self-remains.json`: clearing a user layer cannot clear agent-self.
- `watch-full-expiry.json`: the last layer expires; both DND fields disappear.
- `refused-until-not-in-future.json`: `dnd.set` with `until_ms` at or before
  now returns `until_not_in_future` (the sample uses exactly now).
- `refused-unknown-head.json`: `dnd.set` for an agent id that is not a live
  head returns `unknown_head` (the sample uses the nonexistent id `missing`).
- `refused-blank-agent.json`: an agent scope with an empty `agent_id` returns
  `invalid_request`.
- `refused-unknown-scope-kind.json`: a scope kind other than `fleet`, `agent` or
  `agent_move` returns `invalid_request` (the sample uses `agent_self`).
- `refused-not-operator.json`: either mutation on a route that is not the
  user's returns `operator_required` (the sample uses `dnd.clear`).

The refusal samples are captured from the current DND handler by
`inbox_phone::ckios_refusal_samples_match_real_handler`, with route admission
supplied by the test. Like the desktop operator samples, they use
`{"request": {...}, "frame": "error", "reply": {"code": "...", "message": "..."}}`;
`reply` is the error frame body, not a successful `result` wrapper. Route identity
metadata is omitted because these captures call the DND handler directly.

Both mutations require an attested user/operator route, never a body-supplied
principal. For ordinary DND, apps send `scope` as exactly `{"kind":"fleet"}` or
`{"kind":"agent","agent_id":"…"}`. There is no app scope for `agent_self`.
The agent's own layer requires a deadline (at most one hour) and can be ended
through its tool.
Workers are not held by fleet DND. The current held fleet view observes committed
expiry writes, not an independent read-time clock filter. Current watch cursors
and field-removal patches are documented in `../phone-watch-v1/README.md`.

## Ordinary DND with no deadline

For `agent` and `fleet`, attested desktop or Callosum-paired app routes can omit
`until_ms` to hold the layer until `dnd.clear`. This is the same route check as
the `person` claim in [Sleep and move holds](#sleep-and-move-holds--phone-and-desktop-wire-samples).
Sending `null` is not the same as omitting the field. A terminal route that
omits `until_ms` receives `person_route_required`; timed ordinary DND and ordinary
`dnd.clear` remain app-only.

A fleet row omits `until_ms` on any indefinite layer and omits `dnd_until_ms`
when any applicable layer is indefinite. In a watch patch, `dnd_until_ms: null`
removes a previously visible deadline, and `dnd_layers: null` removes the list
when the final layer clears.

| Sample | Observation |
| --- | --- |
| `set-agent-indefinite.json` | The attested desktop sets a per-agent layer without a deadline. |
| `set-fleet-indefinite.json` | The paired phone replaces a timed fleet layer with an indefinite one. |
| `fleet-user-layers-indefinite.json` | Both layers appear in `fleet.status`, with no per-layer or overall deadline. |
| `refused-user-dnd-person-route-required.json` | A terminal route is refused when it attempts an indefinite fleet layer. |
| `clear-fleet-indefinite.json` | The paired phone clears the indefinite fleet layer. |

Regenerate the five captures from the real management handler to a writable directory:

```sh
DND_PHONE_WRITE_USER_VECTORS=1 DND_PHONE_USER_VECTOR_DIR="$PWD/user-dnd-vectors-out" \
  cargo nextest run -p prefrontal-core-module --bin ck-prefrontal \
  -E 'test(/dnd_user_layers_can_be_held_until_cleared_on_person_routes/)'
```

Copy the five files here, update their entries in `SHA256SUMS`, then rerun the
test without the environment variables to check the committed bytes.

## Sleep and move holds — phone and desktop wire samples

Sample-set label: `agent-dnd-move-hold-claims-v1`.

Apps use `scope: {"kind":"agent_move","agent_id":"…"}` for **Sleep**, the same
all-delivery hold that Core uses for restarts and agent moves. Ordinary DND
still lets the person's messages and answers and delegated-work results through.
Sleep lets the current turn finish, queues new deliveries, and pauses the
remaining TTL of queued items. It does not pause delegated work.

Core chooses a claim from the route, never from the request: `person` for an
attested operator app or Callosum-paired app, `restart` for a terminal operator,
and `move` for the agent-move driver. `dnd.set` changes only the caller's claim.
A trusted app can omit `until_ms` to hold until cleared. A supplied deadline
must be an integer Unix-millisecond timestamp in the future. A terminal route
that omits `until_ms` gets `person_route_required`, including when the desktop
app is admitted as a terminal because the daemon hasn't attested it.
`dnd.set` returns `ok`, `replaced_until_ms` (the old deadline for that claim or
null), `held`, and `held_by`.

A person's **Wake** (`dnd.clear`) removes both `person` and any `restart` claim
for that agent. It never removes `move`, so an agent move keeps deliveries held.

A replaced computer adds the indefinite `replaced` claim. No app or runner
sets or clears it; clearing `person` or ending `restart` leaves it in place.
`replaced-set-person.json` and `replaced-clear-person.json` show it in the
mutation replies. `fleet-replaced.json` shows the full `fleet.status` reply,
and `watch-replaced.json` shows the changed `agents` projection in a
`fleet.status_watch` patch. `agent.person_wrote` does not expose claim names;
while `replaced` holds the target, it replies `woke: false, held: true`.
Once the source freezes the person's claim for transfer, it refuses changes to
that claim. The claim travels with the move and can be cleared on the destination.
A terminal or the move driver clears only its own claim. `dnd.clear` returns
`ok`, `cleared` (whether the request removed any claim), `held`, and `held_by`.
`held` reports whether any claim for this hold remains, independently of ordinary DND.

The full fleet row carries one `move_hold` entry with `held_by`, a list of
`{"claim":"person"|"restart"|"move","until_ms":…}` entries. Each claim omits
`until_ms` when indefinite. The layer omits `until_ms` if any claim is indefinite;
otherwise it uses the latest claim deadline. `dnd_until_ms` is when the head will
be free of **all** applying layers: the latest deadline when every applying layer
and claim has one. It is absent when any claim is indefinite, even though
`dnd_layers` is nonempty. Both fields are absent when no layer applies. In a
watch patch, `null` removes a field; an omitted field is unchanged. Unknown
layer or claim names should not fail the reader.

| App or terminal mutation | Full `fleet.status` result after the commit |
| --- | --- |
| `person-hold.json`: the app holds indefinitely | `fleet-person-hold.json` |
| `restart-hold.json`: the terminal adds a timed hold | `fleet-restart-hold.json` |
| `restart-clear.json`: the terminal clears, leaving the person's hold | `fleet-restart-clear.json` |
| `person-clear.json`: the app clears the last claim | `fleet-person-clear.json` |
| `restart-clear-no-claim.json`: the terminal has no restart claim to clear and leaves the person's hold | — |
| `person-wake-move-remains.json`: Wake clears the person and restart claims, leaving only the move claim | — |

`refused-person-route-required.json` captures the error when a terminal route
attempts to set a hold with no `until_ms`.

The successful captures run the real management handler, with test fixtures
that stand in for the daemon's route stamps (the desktop's and phone's
attested routes, and a plain terminal route). Regenerate them to a writable directory and update their checksums:

```sh
DND_PHONE_WRITE_SLEEP_VECTORS=1 DND_PHONE_SLEEP_VECTOR_DIR="$PWD/sleep-vectors-out" \
  cargo nextest run -p prefrontal-core-module --lib --bins \
  -E 'test(/sleep_phone_handler_and_fleet_watch_vectors/)'
```

Copy the ten files into this directory, update their entries in `SHA256SUMS`,
then rerun without the environment variables to check the committed bytes.

## Verify

The `inbox_phone::ckios_samples_have_a_complete_checksum_manifest` integration
test verifies these preserved captures against `SHA256SUMS`. Use the original
`agent-dnd-v1` tag to reproduce the retired fleet capture; use the regeneration
instructions in `../fleet-status-v1/README.md` for the current handler.

The refusal test also compares each request and error reply byte for byte with
the current DND handler. Regenerate its six files with:

```sh
DND_PHONE_WRITE_REFUSAL_VECTORS=1 DND_PHONE_REFUSAL_VECTOR_DIR="$PWD/refusal-vectors-out" \
  cargo nextest run -p prefrontal-core-module --test it \
  -E 'test(=inbox_phone::ckios_refusal_samples_match_real_handler)'
```

Copy the six generated files into this directory, then update only their
entries in `SHA256SUMS`. Refusal request deadlines use the same normalized base time,
1700000000000, with a 60000 ms future offset where needed.

Agent IDs, opaque tokens, process incarnations, observation counters and
wall-clock timestamps were normalized at capture. Layer deadlines retain their
distinct order as offsets from 1700000000000. Null counters/scopes are
placeholders, not wire values clients may send. `opaque-row-token` stands for a
process-specific token; clients treat it as opaque.
