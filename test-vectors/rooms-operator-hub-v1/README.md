# Room hub availability samples (v1)

The room list carries this computer's hub state once per reply or notice. A
room read and its posts watch carry that state only for rooms on the hub.
`hub` contains only `state`; the supported words are `not_set_up`,
`unreachable`, and `moving`. A healthy hub is represented by an absent `hub`,
not by `null` or a `healthy` state. A `sending` entry on this computer carries
`waiting` with the same word during an outage. A healthy send or a rejected
entry has no `waiting` field.

| File (one of each per state) | Source |
| --- | --- |
| `<state>-list.json` | `rooms.list_for_user` reply |
| `<state>-read.json` | `rooms.read_for_user` reply for a hub room |
| `<state>-list-watch.json` | `rooms.watch_for_user` notice after the link alone changes |
| `<state>-read-watch.json` | `rooms.posts_watch` notice after the link alone changes, with no new events |
| `<state>-pending-create.json` | Pending create entry extracted from the list reply |
| `<state>-pending-post.json` | Pending post entry extracted from the read reply |

`healthy-read.json` is a real reply with no `hub`; its pending post is sending
without `waiting`. `unknown-state-fixture.json` is a **handler-independent**
fixture: its made-up word (`fictional`) in `hub.state` and `pending[].waiting`
lets apps pin forward-compatible handling. It does not capture a server reply.

`unknown-state-fixture.json` is hand-built. `cortexkit-bus-client` 0.2.2 maps a
hub reason it doesn't know to `unreachable`, so this build never sends an
unknown state word. Apps should still treat one as "waiting for the hub".

Each watch notice carries the current state, not a patch. A notice that omits
`hub` clears any previous hub state for that watch. The test also checks link
recovery on both watches and that a local room read and posts watch do not
carry the hub state.

The recorder exercises the real operator routes under the in-process daemon
and changes the connection's in-memory state between reads. It normalizes
generated IDs and makes list watch cursor sequence numbers relative to the
sample series after checking the actual cursors advance. `SHA256SUMS` covers
every JSON file.

Regenerate from the repository root with:

```sh
UPDATE_ROOMS_HUB_VECTORS=1 cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(=phone_watch::tests::shared_room_app_reads::hub_state_vectors::room_hub_state_vectors_match_real_replies)'
```

Without `UPDATE_ROOMS_HUB_VECTORS`, the same test compares the captured bytes
and checksums with the committed samples.
