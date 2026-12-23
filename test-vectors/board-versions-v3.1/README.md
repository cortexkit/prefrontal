# Board versions v3.1

The native board fields are unchanged. A full `board.state` also sends
`roomId: ""`, `sessionId`, and `lanes: []` because the phone
app requires those keys. Each successful `board.versions` entry and `board.versions_watch`
entry also sends `session`. Refused entries and unchanged state replies keep
their existing shape.

`sessionId` and `session` use the current live residence session, as shown
by `fleet.status`, or the agent ID if there is no live session. When the
session changes, the phone app fetches the whole board without `ifVersion`, even if
the board version did not change.

- `state.json`: full state for a head with a live session.
- `state-no-session.json`: full state for a head with no live session.
- `versions.json`: successful entries for both heads and a `not_found` entry.
- `watch.json`: the initial notice for the same three agents, with its
  server incarnation replaced by a fixed value.
- `SHA256SUMS`: hashes of the four JSON replies, including trailing newlines.

The test reads the live handler through a phone route. To recapture into a
scratch directory from the worktree root:

```sh
UPDATE_NATIVE_BOARD_SAMPLES="$PWD/target/scratch/board-samples" cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(ckios_448_board_wire_samples_match_live_replies)'
```
