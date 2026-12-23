# Phone watch v1 vectors

Room-list rows include additive `unreadCount` and `mentionCount` fields. The
room-list change and removal samples are regenerated from the watch serving
handler, not patched client expectations. Updating the operator's read
position changes these counters and wakes the room-list watch, just as a new
post does. Existing room and permission fields retain their meaning.

`rooms.watch_for_user/shared-room-after-mark-read.json` is the phone's change
notice on B after A's offline mark reaches the hub. B still shows one unread
post: it was committed on B before the mark but was not yet visible on A. The
post that failed the room's checks never counts. The real-handler test captures
this notice alongside the desktop transcripts and mark reply in
`../desktop-operator-v1/`.

These notices are captured from the real core management-route handler by the
`phone_watch::tests` Rust tests. Timestamps and process incarnations are replaced
with fixed placeholders. Tests normalize random agent IDs, scopes and counters
when comparing fresh captures, and separately check ordering guarantees.
`SHA256SUMS` covers every JSON fixture (not this README).

## What a client may rely on

This holds for `ask.watch_pending_for_user`, `rooms.watch_for_user` and
`fleet.status_watch`:

- Every notice is the difference to the last one sent, so nothing is lost without
  a sign: a notice carries the change, a `resync` replaces it, or the watch ends.
  Changes that come faster than they can be sent are merged, so a client sees
  each resulting state but not every step on the way.
- A `resync` can come at any time. For asks and rooms it has no rows, and the
  client reads the list again. A `pending` that is missing in a room `resync` was
  too large, and is in that list. A fleet `resync` carries every row itself.
- Two notices in a row can have the same `cursor.seq`: a rejected room post leaves
  `pending` after a while without a write. Apply both, in the order they came.
- A notice that was under way while the client read the list can put an older row
  over a newer one. The next notice repairs that, because it is compared with the
  last notice and not with the read.
- When the ids of the watched set alone exceed one notice, the watch ends with
  `reply_too_large`. Opening it again doesn't help; the list read still works.

## Fleet and pending asks

`fleet.status_watch` follows the held fleet view, not the store replay journal.
Its initial `resync` carries full rows; a resumable cursor instead gets `changes`.
Every notice carries a string cursor `<process epoch>:<view version>` and `final`.
The `agents` list contains full entered rows, patches with only changed fields,
or `{agentId, removed:true}`. A `null` patch value tells the client to remove that
field from its row. A cursor
from another process requires resync. Slow readers get a merged patch since their
cursor. Split batches share one cursor, and only the last part has `final:true`;
clients advance their cursor only then. `split.json` captures all parts of one
batch as an array. The former `agent.fleet_residence_watch` operation has no alias.

Fleet rows retain board status and bounded lane summaries, plus
`work: {masons, sidekicks, consults, campaigns}`. Lane changes and running work
refresh the view; in-memory session activity changes need no store commit.
A manager-progress write with no served field change produces no notice.

`unavailableGroups` names per-head summaries that could not be read (`board`,
`work`, or `asks`) and is omitted on healthy full rows. Keep the last known value
for an unavailable group rather than show zero or an empty board.
`fleet.status_watch/degraded-resync.json` shows `agent-a` with a mismatched
board-room creator and an unreadable open ask next to healthy `agent-b`, matching
`../fleet-status-v1/response.degraded-head.json`. The same head's
`degraded-changes.json` patch sets `board`, `pendingAskCount`, and dependent
`latestActivityMs` to `null`, with `unavailableGroups: ["board","asks"]`;
`recovered-changes.json` restores those values and clears the marker with
`unavailableGroups: null`. These patches are captured from the real watch path by
`fleet_watch_vectors_capture_degraded_groups_and_recovery`; its filtered
regeneration command is in the fleet-status set's README.

Full fleet rows always carry `waitingModulesKnown`. These three
`fleet.status_watch` patches show how a client distinguishes waits from an
unknown or empty list:

1. `waiting-modules-set.json` sets `waitingModulesKnown: true` and a list of
   waiting entries sorted by `module`, with `sinceMs`, `reason`, and optional
   `detail`.
2. `waiting-modules-unknown.json` sets `waitingModulesKnown: false` and clears
   the old list with `waitingModules: null`.
3. `waiting-modules-known-empty.json` sets `waitingModulesKnown: true` with
   no `waitingModules` member, because a successful read found no waits and the
   list was already cleared.

A patch replaces the list when membership or any entry changes, even when the
module IDs stay the same. `waiting-modules-clear.json` clears the list with
`null` while leaving `waitingModulesKnown` true. Omitting either field in a
patch leaves it unchanged. See `../fleet-status-v1/README.md` for the matching
full reads and recorder.

`ask.watch_pending_for_user` retains its journal and terminal-record convention:
`changed` contains new/changed rows; a departing ask is sent once there when its
record still exists, and is absent from `ids`. An ask reminder sweep with no
served change is quiet. Board watches retain their bv2-version/error comparison.

The pending-list projection omits exactly **`renudgeAttempts`** and
**`lastRenudgedAt`**. This applies to management-route
`ask.list_pending_for_user` rows and pending-watch rows (including terminal
records). They are retry bookkeeping, not pending-list display data. Other ask
APIs and the stored ask records retain these fields; delivery-status fields that
are part of the remaining projection still count as served data changes.

### Revised file attachments

File attachments optionally carry `earlier`, the files that attachment replaced,
oldest first. Each entry has `artifactId`, `byteCount`, and, when known, `sha256`
and `attachedAtMs` (the file's original attachment time, not its replacement time).
The current file row also carries `sha256` and `attachedAtMs` when known.
Adjacent copies with the same SHA-256 count as one version, retaining the newer
artifact and title and the older attachment time. A retitle-only reattachment
therefore changes the current title without adding an earlier version.
Only files attached before migration 483 can lack that recorded time; their
entries omit `attachedAtMs` rather than substitute a timestamp. Unrevised files
omit `earlier`, including unchanged attachments beside a revised file.

`sha256` is the SHA-256 of the stored bytes, never the BLAKE3 CAS address. New
blobs cache it when created or sealed, without rereading the file. Legacy blobs
can omit it until an artifact stat reader or a replacement operation computes and
caches it. Pending-list and watch replies never hash stored bytes; a missing
legacy checksum remains absent until that cache is populated.

The same attachment data appears on `ask.list_pending_for_user`, pending-watch
rows (including terminal records), and `ask.get`. Clients can fetch each version
with `artifact.read`. A review round records the new ask subject replacing the old
one. An ask update records a replacement only when one file leaves and a new file
with the same recorded `sourcePath` joins in that update. Titles and positions do
not establish lineage; neither do removing and later re-adding a file, or keeping
multiple files with the same path.

Historical ask-update replacement edges before migration 500 are unavailable and
are not inferred from retained associations. Historical review rounds are
backfilled only where recorded round times identify ask revisions with exactly
one file association. Review snapshots have different artifact IDs from ask
attachments; missing, inline, reactivated, or ambiguous mappings are not guessed.

`ask.watch_pending_for_user/attachment-revised-twice.json` shows a single current
file with two earlier versions. `attachment-partially-revised.json` shows two
current files, only one with an earlier version. These captures come from the
real watch handler; the capture test also compares attachments against both the
pending-list and `ask.get` handlers. Artifact IDs are normalized to fixed IDs;
timestamps use the same placeholders as other watch samples. Assertions before
normalization verify the distinct attachment times and oldest-first order.
`attachment-byte-change-then-retitle.json` shows one byte change followed by a
title-only update: one earlier version, the new title, and the byte change's
attachment time on the current row.

### Data versions, not replay positions

Ask notices (including resyncs and replay notices) carry
`asOf: {incarnation, seq}`. A changed or removed entry's numeric `version` is
that observation sequence. Within one incarnation it strictly increases for
successive notices containing the same row. It may skip values: quiet evaluations and
ordinary reads also use the clock. It is not a content hash or a commit count.

`ask.list_pending_for_user` keeps its array response shape: each returned row
carries its own `asOf` in the same namespace as notices. All these reads and
watch evaluations are serialized while observing data and assigning versions,
so a slow older observation cannot receive a newer version. Compare sequences
only within the same `incarnation`; discard old-incarnation versions on resync.
Fleet reads/watches do not use these ask observation stamps; their tokens and
cursors refer to the same held fleet view version.

A client can merge a notice row directly as data, keeping the higher row version
between an ask read and a notice regardless of their delivery order. The ask
array's per-row stamps do not certify the age of absent rows (an empty array has
no stamp), so do not use an ask read's omissions to overwrite newer notice
membership. Resync still requires a full read and resets an old incarnation.
The opaque `cursor` remains solely the store-feed replay position; its `seq`
may stay unchanged during evaluations without commits. Ask observation versions
are allocated above the current feed position, so a later changed or removed row
always has a version above any previously issued cursor in the same incarnation,
even when quiet work commits have advanced the feed. The numbers still have
different meanings: use cursors only for replay, and row versions/`asOf.seq` for
merging data. An observation version is not a valid replacement replay position
and does not certify which commits the observation includes. Room watches retain
their prior cursor/version contract.

## Regeneration

Regenerate the three attachment-lineage samples from the repository root:

```sh
UPDATE_PROJECT_INFORMATION_VECTORS=1 cargo nextest run --locked \
  -p prefrontal-core-module --bin ck-prefrontal \
  -E 'test(/^phone_watch::tests::pending_ask_watch_attachment_lineage_samples_match_list_and_get$/)'
```

Recompute the three JSON checksums in `SHA256SUMS`, then verify without the update
variable.

`ask.watch_pending_for_user/desktop-delivery.json` is captured by
`pending_ask_watch_exposes_desktop_delivery`. The insert-time router selects
`desktop`; the changed row and the `ask.get`/pending-list reads retain that tag.

The `ask.watch_pending_for_user/without-residence.json` and
`fleet.status_watch/pending-ask-without-residence.json` samples are captured by
`pending_ask_watch_keeps_agent_after_residence_ends`. The pending row retains
`askerAgentID` and the fleet row has `residence: null` and `pendingAskCount: 1`.
The agent ID is normalized like other randomly allocated fixture agents.

From the worktree root, on the Linux Rust runner:

```sh
env -u GIT_CONFIG_COUNT -u GIT_CONFIG_KEY_0 -u GIT_CONFIG_VALUE_0 \
  PHONE_WATCH_PRINT_VECTORS=1 cargo nextest run -p prefrontal-core-module \
  --lib --bins -E 'test(/^phone_watch::tests::/)' --success-output immediate
```

For every `PHONE_WATCH_VECTOR <op>/<case> <json>` output line, write `<json>` plus
one newline to `<op>/<case>.json` in this directory. Only update operations whose
wire data intentionally changed. Recompute each listed file's SHA-256 and write
`<lowercase digest>  <relative path>` to `SHA256SUMS`, preserving the listed set.
Run the tests again **without** `PHONE_WATCH_PRINT_VECTORS` to compare captures
with the committed JSON and verify checksums and the notice size bound.

## DND patches

Fleet rows carry optional `dnd_until_ms` and `dnd_layers` when a committed DND
layer applies to a head. The deadline is the maximum active layer deadline,
or is absent if any applicable claim is indefinite. The array lists active
`user_fleet`, `user_agent`, `agent_self` and `move_hold` layers. The `move_hold`
layer also includes `held_by` and omits `until_ms` if any claim is indefinite.
Both fields are absent when no layer applies. A clearing or final-expiry patch
removes them with `null`. A partial expiry changes the array even when the maximum
deadline is unchanged. The `dnd-set`, `dnd-clear`, `dnd-partial-expiry` and
`dnd-full-expiry` samples are captured from the real management-route handler.
No-DND sample bytes are unchanged. DND sample deadlines are normalized to
distinct offsets from 1700000000000.

`fleet.status_watch/dnd-move-hold-set.json` and `dnd-move-hold-clear.json`
are the next two notices on one watch after the earlier DND layers have ended.
The real `dnd.set` handler receives `scope: {kind: "agent_move", agent_id}` and
adds `dnd_layers: [{layer: "move_hold", until_ms, held_by}]` with `dnd_until_ms` on the
head's patch. The next notice follows `dnd.clear` on the same scope and removes
both fields with `null`. A person putting the head to sleep, a terminal operator
holding it for a restart, and Core moving it between computers make separate
claims on the same `move_hold`. See `../agent-dnd-v1/README.md` for the claim
shapes and indefinite-hold samples.

These two samples are captured by
`dnd_phone_user_controls_and_committed_partial_and_full_expiry_wake_the_fleet`.
Use the regeneration command above with
`-E 'test(/^phone_watch::tests::dnd_phone_user_controls_and_committed_partial_and_full_expiry_wake_the_fleet$/)'`
and write only the two `dnd-move-hold-*` captures. Add their entries to
`SHA256SUMS` and verify without `PHONE_WATCH_PRINT_VECTORS` as above.
