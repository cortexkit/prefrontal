# Prefrontal `agent-data/v1` samples

`replies.json` contains successful replies for all ten participant operations and a
typed `prepare` refusal. Each record names the destination of the call (`node`),
the `request` (`method` and `params`), and the `reply` (`result` or `error`, with
the transport envelope omitted). The replies come from Prefrontal's participant
handler serving `reserved:entorhinal` with two scratch stores, a fake Engram door,
and a fake receiver. The `2222…` cut is aborted; the `1111…` cut is transferred,
activated, and released. The prepare, export, and import replies for `1111…`
refer to the same stream. `prepare-busy` is captured while the origin is writing
an ask answer, before the cut is prepared.

`describe` declares `prefrontal-agent/3` for new writes, matching the stream
produced by `prepare` and `export`. Readers still accept `/1` and `/2` streams.
A Fonso that `/3` can't describe in full moves in `prefrontal-agent/4` instead: a
C-level Fonso, whose header names `workspace_id` in place of `project_id`, and any
Fonso with one of these:

- a saved purpose, which adds an `agent_purpose` row
- notices that the person muted, which add `user_notice_mute` rows for the Fonso
  itself and for its own flows (`notice-mutes.json`)
- a waiting notice that a meeting in a shared room started or ended, which is an
  `inbox_item` row of the family `room_lifecycle`

The header names exactly one of the two homes. A computer that can't read `/4`
refuses the import with `incompatible_version`.

The header member `rooms_told` (`rooms-told.json`) comes with `/3` and `/4`. For
each shared room, `through` gives the highest hub sequence number up to which
every post was delivered to the head or read by it. `hub_id` names the hub that
gave out those numbers. The stream carries no room posts: the destination tells
the head every later post from its own copy of the room. A computer that doesn't
know the member ignores it. When it is missing, because the source is older, the
head hears only the posts from its takeover on.

The header member `head_scope` comes with `/3` and `/4`, too:
`{"ref": …, "epoch": …}`, the scope that the head's chat runs under on the
source. A runner keeps a chat under the scope that opened it and follows only
later epochs, so the destination publishes the same `ref` at an epoch above
every one that either computer used. When it is missing, the destination uses a
scope of its own.

Prefrontal is a required participant: `describe` omits `optional` because
Prefrontal runs on every computer an agent can move to. If Prefrontal has data
to carry and is missing on the destination, the move aborts. Do not mark
Prefrontal optional. Its participant requires `ref_kind: "agent"` with the
agent ID; `prefrontal-agent` names the store, not a reference kind.

`requests/` holds driver captures from the Entorhinal repository at `e0d0ec8`,
including the release form with `holderBox`. The Rust test decodes the 14
participant requests per file with `cortexkit-role-agent-data` 0.4.0 and checks
that encoding preserves their parameters, including the exact session refs. The
two preceding registry calls in each file are retained for provenance; they are
not participant operations.
The copied requests use `opencode-session` and are decoder checks, not
requests sent to Prefrontal's participant. The handler samples in `replies.json`
use the whole-agent `agent` ref kind.

`agent-data-0.4.0-archive.json` pins the archive declaration, release with a cut
id distinct from the archive id, and archive release idempotency cases from the
contract's `replies.json`, `requests.json`, and `idempotency.json`. The archive
tests substitute Prefrontal's agent ref and exercise those cases through the
participant handler.

From the repository root, check the files with:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/runtime_tests::agent_move::vectors::/)'
```

Set `UPDATE_PREFRONTAL_AGENT_DATA_VECTORS=1` on that command to regenerate
`replies.json` and `SHA256SUMS`. The two stream samples are written by the tests
`shared_rooms::a_moved_head_is_told_every_shared_room_post_once` and
`notice_mutes::mutes_of_a_head_and_its_flows_move_with_it_and_come_back` with the
same variable; run those first, because `SHA256SUMS` covers them. The copied
requests stay untouched. These tests check Prefrontal's served replies and the
request decoder; Entorhinal must separately check the pinned replies against its real driver before
Prefrontal advertises `agent-data/v1`.
