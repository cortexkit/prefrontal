# Fleet status samples

`last_turn_failed` says that the last turn of a Fonso's chat on this computer
failed: when (`at_ms`), why (`code`, `message`) and how many turns failed one
after another (`in_a_row`). The next turn that ends well clears it. A full row
then leaves the member out, and a watch patch carries `last_turn_failed: null`.
`response.last-turn-failed.json` and `response.last-turn-recovered.json` show the
same row before and after a successful turn.

`response.reporting-tree.json` comes from `fleet.status` on a paired app route.
Workspace heads and project heads with a live workspace supervisor carry
`reports_to: {agent_id, name}`. Hirees retain `supervisorAgentId` for their
project head. Full rows omit an unset link; a watch patch clears a link with
`reports_to: null`.

To regenerate that sample into an untracked folder, set
`FLEET_REPORTING_TREE_VECTOR_OUTPUT` to the output folder and run:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(=dispatch::agent_hire::samples::reporting_tree::reporting_tree_reads_live_heads_not_hirees)'
```

Copy the result into this folder and update its entry in `SHA256SUMS`.

`response.start-failed.json` shows a hire from the app whose chat couldn't start.
The row carries `status: {state: "failed", code, text, detail?, retrying}`: show
`text`. `detail` is only the reason, when it is known, and `retrying` says whether
Prefrontal tries again by itself. A hire that waits for its persona carries
`status: {state: "waiting", text}`. A row without a pending or failed start omits
`status`, and a watch patch clears it with `status: null`. `agent.details` serves
the same object; see `../agent-details-v1/start-failed.json`. Regenerate the
sample like the one above, with `FLEET_START_FAILED_VECTOR_OUTPUT` and

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(=dispatch::agent_hire::samples::start_failure::a_failed_direct_start_shows_in_the_fleet_and_in_the_details)'
```

`response.degraded-head.json` is captured from the real `fleet.status`
management-route handler with two heads: `agent-a` has a mismatched board-room
creator and an unreadable open ask, while `agent-b` remains healthy.
`unavailableGroups` names per-head summaries that could not be read (`board`,
`work`, or `asks`); it is omitted on healthy rows. A reader should retain its last
known value for an unavailable group, not display an absent count as zero or an
absent board as empty. The degraded row omits `board`, `pendingAskCount`, and the
dependent `latestActivityMs`. The phone-watch set's `degraded-resync.json` pins
the same full rows; `degraded-changes.json` removes those fields with `null` and
sets `unavailableGroups: ["board","asks"]`, while `recovered-changes.json` restores
their values and clears the marker with `unavailableGroups: null`.

## Degraded head regeneration

Run the producer-backed test on the Linux Rust runner from the worktree root:

```sh
PHONE_WATCH_PRINT_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins \
  -E 'test(=phone_watch::tests::fleet_watch_vectors_capture_degraded_groups_and_recovery)' \
  --success-output immediate
```

Save the `FLEET_STATUS_VECTOR response.degraded-head <json>` capture plus one
newline to `response.degraded-head.json`, and the three `PHONE_WATCH_VECTOR`
captures to their matching paths in `../phone-watch-v1/`. Process identifiers and
timestamps are replaced with the fixed placeholders described at the top of
`../phone-watch-v1/README.md` (for example `1700000000000` for times); the full
read's token is opaque.
Recompute the SHA-256 entries for the added files in each set's `SHA256SUMS`,
using `<lowercase digest>  <relative path>` and leaving existing samples unchanged.
Run the test without the print flag to compare fresh handler captures with the
published samples. Remote build jobs can't write tracked files, so generate the
samples locally, or save the printed captures from a remote run into these files
by hand.

## DND

`response.dnd-three-layers-active.json` is captured from the real `fleet.status`
management-route handler. It includes all three committed DND layers on a head.
`dnd_until_ms` is the latest deadline when every applicable layer has one, and
`dnd_layers` contains `{layer, until_ms}` in user-fleet, user-agent, agent-self
order. A `move_hold` layer also carries `held_by` and omits `until_ms` when a
claim is indefinite; its row then omits `dnd_until_ms` even when ordinary DND
has a deadline. See `../agent-dnd-v1/README.md` for these samples. Both fields
are absent when no layer applies. Workers carry neither field, including under
fleet-wide DND.

The held view's change token covers both fields. A partial expiry invalidates
the token even when the latest deadline stays unchanged. Watches send patches
from the same view; setting and clearing samples are in
`../phone-watch-v1/fleet.status_watch/`. A `null` patch value removes an optional
field; a full row omits it instead. Existing no-DND sample bytes are unchanged.

Regenerate on the Linux Rust runner from the worktree root:

```sh
CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 DND_PHONE_WRITE_VECTORS=1 \
  PHONE_WATCH_PRINT_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib --bins \
  -E 'test(=phone_watch::tests::dnd_phone_user_controls_and_committed_partial_and_full_expiry_wake_the_fleet)' \
  --success-output immediate
```

The test writes the full DND read sample. Save the four printed
`PHONE_WATCH_VECTOR fleet.status_watch/dnd-* <json>` captures to the matching
phone-watch sample files and recompute both directories' `SHA256SUMS`. Without
those environment flags, the test compares live captures to the published data.
Agent IDs, process identifiers and counters are normalized, the token is an
opaque placeholder, and DND deadlines retain distinct offsets from 1700000000000.
The unchanged operator DND request/reply samples remain in `../agent-dnd-v1/`.

## Pending plans

`response.pending-plan-internal-only.json` captures a pending cache policy
change with `plan.internal_only: true`. `response.pending-plan-model-visible.json`
captures a pending notice-template change. The model reads those notices, so
`plan.internal_only` is `false`. A full row without a pending plan omits `plan`
entirely. The same plan objects appear in the initial watch snapshots in
`../plan-change-view-v1/`; a watch clears an applied plan with `plan: null`.

`plan.pending_generation` and `plan.apply_mode` match
`runner_head.pending_changes`. `response.pending-plan-idle-apply-now.json`
shows `now` for an accepted plan waiting on an idle head's next run.
All immediate plans report `plan.applies: "next_run"`.
`response.pending-plan-next-view-fallback.json` shows `apply_mode: "next_run"`
when the runner does not support applying on the next view.
`response.pending-plan-inherited-explicit.json` shows `apply_mode: "now"` for
a successor carrying forward Apply now. `response.pending-plan-inherited-automatic.json`
shows `apply_mode: "next_run"` when the inherited urgency was automatic.

Regenerate both sets with the fleet recorder described in
`../plan-change-view-v1/README.md`, then update the pending-plan response
entries in this directory's `SHA256SUMS`.

## Modules still waiting after a move

`response.waiting-modules.json` shows `waitingModules` on the holder computer's
row for `agent-a`. Entries are sorted by module ID and contain `module`,
`sinceMs`, and `reason`. Known reasons are `not_installed`, `format_unreadable`,
and `import_failed`; an unfamiliar reason is passed through as a string.
`response.waiting-modules-import-failed.json` shows the optional
`detail: {code, message?}` on an `import_failed` entry.

A full row always carries `waitingModulesKnown`. With `true`, an omitted
`waitingModules` means the last successful residence read found no waits.
With `false`, the waits are unknown and `waitingModules` is absent, as shown
in `response.waiting-modules-unknown.json`. The flag is false before a successful
read, after a failed read, or after the Entorhinal subscription is lost.

The paired watch examples in `../phone-watch-v1/fleet.status_watch/` show the
sequence: `waiting-modules-set.json` sets the flag to `true` and adds the list;
`waiting-modules-unknown.json` sets it to `false` and removes the list with
`null`; `waiting-modules-known-empty.json` sets it back to `true` with no list.
`waiting-modules-clear.json` shows a list clearing while the flag stays `true`.
If any entry changes, the patch carries the updated list; a patch that omits
`waitingModules` leaves the list unchanged. Flag transitions advance the view
version just like other visible changes; repeating the same read does not.

Capture all seven waiting-module samples from the real management-route handlers:

```sh
PHONE_WATCH_PRINT_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal \
  -E 'test(=phone_watch::tests::fleet_watch_vector_tests::fleet_status_waiting_modules_full_and_watch_vectors_match_real_handlers)' \
  --success-output immediate
```

Save the JSON after each `FLEET_STATUS_VECTOR` or `PHONE_WATCH_VECTOR` label,
plus one newline, into the corresponding file. Update `SHA256SUMS` in both
directories. Run again without the print flag to compare the handlers' output
with the saved samples.

`paused` says that the Fonso's turn stands still until something outside changes
(`response.paused.json`): `reason` (`account_limit` when the account of its model has no
quota left; new words can come, so show a general sentence for one that you don't know),
`since_ms`, and `next_ms`, the time at which the chat program looks again, which doesn't
promise that the turn goes on then. `next_ms` can be missing. Without a pause the member
is missing, and a watch patch carries `paused: null` when the pause ends. `agent.details`
has the same object as `turn_paused`, because `paused` is the list of paused work there.
