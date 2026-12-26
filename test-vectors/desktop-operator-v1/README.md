# Desktop operator v1 vectors

## Stored-name addition

`rooms-post-as-person-stored-name.json` adds a served desktop post after the
synthetic profile sets `captured.user_name` to `Robin Example`. The existing
human member resolves that name on read, without changing its internal
identity. All earlier samples remain byte-identical, including their fallback
`User` name when the preference is unset. `SHA256SUMS` includes the added case.

Requests the desktop app sends to prefrontal-core over an unscoped route with
subc's `alfonso-desktop` `operator_app` stamp, and core's replies. A direct
principal alone does not confer operator authority. Core still admits the
paired phone through Callosum.

Each file is captured by the Rust test
`desktop_operator_vectors::desktop_operator_vectors_match_real_serving_handler`
through core's real serving path: route bind, admission on the management
surface, dispatch and the store. The test compares every file byte for byte and
checks `SHA256SUMS`, which covers every JSON file (not this README).

Room-list rows now include additive `unreadCount` and `mentionCount` fields.
`rooms-list-for-user.json` is regenerated from the serving handler with these
fields; existing room and permission fields retain their meaning.

The ask-list sample's existing `asOf.seq` cursor is now `6` rather than `1`.
The snapshot allocator now starts above the store's change-feed cursor, so the
first snapshot is no longer necessarily sequence `1`. This changes only the
opaque cursor value, not the response shape; no field was added.

The ask-list sample for an agent without a current harness session has `asOf.seq`
`17` rather than `18` after project-free binds removed the unscoped desktop
route's directory. The earlier `rooms.post` no longer refreshes
`room_members.last_route` with that directory, so its separate change-feed
commit is absent. The post still occurs; response shape and ask attribution are unchanged.

That sample's `asOf.seq` is again `17` (it was `18`) now that the
`flow.revoke` sample is gone: Basal owns flow approvals, so core no longer
revokes a flow install here, and that revoke's change-feed commit is absent.
Response shape and ask attribution are unchanged.

## File shape

The `ask-get-without-residence.json` and `ask-list-without-residence.json`
samples carry `askerAgentID` from the saved Entorhinal head registration.
`fleet-status-with-pending-ask-without-residence.json` shows that same head with
`residence: null` and `pendingAskCount: 1`. These additional cases leave the
earlier sample bytes unchanged.

```json
{
  "request": {"method": "...", "params": {}},
  "route": {"principal": "direct", "harness": "ck-desktop", "session": "ckdesk-install", "scope": null},
  "frame": "response | error",
  "reply": {}
}
```

`reply` is the frame body as the client receives it: `{"result": ...}` on a
response frame, `{"code", "message", "detail"?}` on an error frame. `route` records
the daemon-attested identity and scope of the route carrying the request.
Server times that fall within the run are
replaced with `"<served-at>"`; the change-feed incarnation in `asOf` is
replaced with `"<incarnation>"`. Every other value is as served.

## Samples, in the order they are sent

The store starts with four user asks (one with options `Deploy`/`Hold`, three
free-form) and one channel room created by another session.

- `ask-list-pending-for-user.json`: `ask.list_pending_for_user` with `{}`; the
  four pending user asks. `ask-desk-choice` carries a recorded `deliver: "desktop"`
  decision; the other asks retain `deliver: "phone"`.
- `ask-persist-answer-single-choice.json`: `ask.persist_answer` choosing an
  option label. The stored and served `answeredBy` is `operator:local-direct`.
- `ask-persist-answer-typed.json`: `ask.persist_answer` with free text on a
  free-form ask; same attribution.
- `ask-request-clarification.json`: `ask.request_clarification` on a user ask;
  the reply is the ask's thread, with the request filed as `who: "user"`.
  Sending the same `requestText` with the same `atMs` again adds nothing and
  answers with the thread, also when the ask has closed since.
- `ask-resolve-user-ask.json`: `ask.resolve_user_ask` dismissing a user ask;
  `resolution` becomes `dismissed`.
- `rooms-list-for-user.json`: `rooms.list_for_user` with `{}`.
- `rooms-post-as-person.json`: `rooms.post` as the person. The reply is a
  committed receipt, `{roomId, eventId, state: "committed"}`; the read returns its post event with the operator author and the attested
  `operator:local-direct` device.
- `refused-module-principal-rooms-post.json`: the same `rooms.post` sent on a
  route attested as the module principal `reserved:basal`. It is refused by the
  gate with an error frame (`session_scope_required`), not by the op.
- `refused-store-busy.json`: `ask.list_pending_for_user` while all four SQLite
  readers are held. No changes were committed by this request; `store_busy`
  carries integer `detail.retry_after_ms: 2000`, allowing the operator client
  to retry unchanged.

## Shared rooms on two computers

`rooms.list_for_user` returns `{"rooms": [...]}` instead of a bare
array. It includes `pending` only when the caller has unpublished or rejected
creates to show; `rooms.watch_for_user` carries the same optional list. Pending
entries on lists, room reads and their watches include the caller's `sendId`
when one was sent. The optional `invitee` object
appears only on invites. It includes `agentId` when known and `displayName` when
available: the caller's display name if supplied, otherwise the registry name
at the time of the invite. Absent fields are omitted, not set to `null`.

- `rooms-post-shared-sending.json`: A's post reply before hub ordering, with state `sending`.
- `rooms-post-shared-resend-committed.json`: the same send ID after commit returns the same event ID with state `committed`.
- `rooms-read-shared-offline.json`: A's own queued post appears in `pending`
  with `kind: "post"` and `state: "sending"`. It is not in `events` and does not
  advance `servedSeq`.
- `rooms-read-rejected-post.json` shows a refused post with
  `reason: "invalid_request"`: it replies to a message the room doesn't have.
  `rooms-posts-watch-pending.json` is the captured
  phone change notice for that refusal, with the same `pending` item and no new
  events. Pending entries are snapshots, not deltas; in a change notice,
  omitted `pending` means empty. Reads do not clear a rejection. It drops out
  24 hours after rejection or when a matching new write commits.
- `rooms-read-shared-committed-a.json` and `rooms-read-shared-committed-b.json`:
  B's post landed first. Both stores serve the same event IDs and numbers, in
  the same order. The gap belongs to a post that failed the room's checks on
  arrival. It keeps its number but is hidden on both stores. A's post now
  appears once in `events` with the same `eventId` it had in `pending`.
  `author.computer`: the computer on which the author was when it wrote the post,
  as `{id, name?}`. Missing when that isn't known, and on a person's own post.
  `id` is the computer id of `agent.details` and of notifications (`machineId`),
  not the pairing fingerprint of a `fed-computer:` route. `name` can be missing
  here even when `id` is known.
- `rooms-mark-shared-read-offline.json`: A marks through an oversized sequence
  while B has a post A has not seen. A immediately marks through its own head,
  not through B's new post. The phone watch capture in `../phone-watch-v1/`
  shows that B still counts the new post as unread once the mark reaches it.

These captures use both stores' real management handlers and a fake hub. The
hub checks that each publish names the last accepted message on the room's
subject, but it does not filter duplicate message IDs.

## `rooms.dismiss_rejected`

`{roomId, sendId}` removes one of the person's refused room writes (a post,
create, invite or leave) from `pending` on every app. For a refused create,
`roomId` is the ID the create reply returned. The answer is
`{"dismissed": true}` when an entry was removed, and `{"dismissed": false}`
when there was nothing to remove: the entry already went, expired, never
existed, or is still sending or committed. Both are successes, so an app can
safely resend a dismiss it couldn't confirm. Only malformed input is refused
(`invalid_params`). The original write's receipt stays, so resending that
write still returns its refusal.

- `rooms-dismiss-rejected-post.json` and `rooms-dismiss-rejected-create.json`:
  a refused post and a refused create are removed.
- `rooms-dismiss-rejected-gone.json`: the same dismiss again answers
  `dismissed: false`.
- `rooms-dismiss-rejected-invalid-params.json`: a request whose `sendId` is a number.
- `rooms-list-after-dismiss.json`, `rooms-watch-after-dismiss.json` and
  `rooms-posts-watch-after-dismiss.json`: on the other app, the list and both
  watches no longer carry the entry, with no new room event.
- `rooms-read-create-pending.json`: reading a room whose create is still
  pending answers `not_found`; the list's `pending` shows it as being created.

## Regenerating

Locally: `UPDATE_DESKTOP_OPERATOR_VECTORS=1 cargo nextest run -p
prefrontal-core-module --bins -E 'test(desktop_operator_vectors)'` rewrites the
files and `SHA256SUMS`. For remote regeneration, set
`DESKTOP_OPERATOR_VECTOR_OUTPUT` to an untracked output directory and request
the changed files and `SHA256SUMS` back. Alternatively set
`PRINT_DESKTOP_OPERATOR_VECTORS=1` and `--no-capture`, and decode the base64
JSON map it prints (file name to file text).
Set `PHONE_WATCH_PRINT_VECTORS=1` in the same capture to print the matching
phone watch notice. That notice is checked against its fixture on normal runs.
