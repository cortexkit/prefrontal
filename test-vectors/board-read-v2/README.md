# board.read paged reply v2

BASAL reads the same byte-bounded page and entry envelopes as in
[board-read-v1](../board-read-v1/README.md): `{boards, next_cursor, page_cap, seq}`
and `{agent_id, name?, board}`, with the existing oversize error entry instead of a
board when one cannot fit. The optional `name` is the agent's registry name.
Single-agent reads still return the unwrapped board.

In `reply.json`, the embedded `board` is the live
[native board.state](../board-agent-v1/state.json) for that `agent_id`. It
carries `agentId` and no `roomId`, `sessionId`, compatibility `lanes` or
chat-cleanup counters under `health.props.cleanup`.
`next_cursor: null` means there is no next page.

`eta-pushback.json` shows an item after two later ETA writes. `eta_pushback_count`
is absent on items with no pushes. `changed_at_ms` includes ETA and follow-up
edits; `content_changed_at_ms` records only state, text or wait changes. For an
item that predates content-time tracking, it starts from the previous
`changed_at_ms`.

`ask-unreadable.json` is a single-agent read (`agent`), so it is the unwrapped
board. Both
items wait on pending asks. The second ask was filed by a session whose asks this
agent's ask tool can't show, so its wait carries `ref_unreadable: true`; the
field is absent everywhere else. `ref_state` stays `pending`: readers that act on
the flag, such as board tidy, treat that wait as ended from its `since_ms`.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Review and copy the changed captures into `test-vectors/`.

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
