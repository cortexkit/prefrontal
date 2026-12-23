# Native board timeline pages

These samples show the `timeline` part of the `agent.details` reply for the
desktop app and the phone app. They replace the pre-cutover timeline cursor examples in
[agent-details-v1](../agent-details-v1/README.md). Timeline event fields are
unchanged; event IDs and cursors now use the agent board's operation sequence
and the event's ordinal within that operation rather than the room sequence.
Native event IDs carry a `b` prefix so they never equal a pre-switch ID, and
an app holding pre-switch pages should drop them when it sees a native ID.
The opaque `nextCursor` has a `board` discriminator. Pass it back unchanged.

- `timeline-first.json`: two item events from the same board operation, with
  the cursor pointing after the second event (ordinal 1).
- `timeline-next.json`: the next page, containing the two older status events.
- `timeline-pre-switch-cursor.json`: sending a valid pre-switch cursor
  restarts at the newest page instead of skipping events.

The live sample test checks the JSON bytes and `SHA256SUMS`:

```sh
cargo nextest run --locked -p prefrontal-core-module --bins -E 'test(native_board_wire_samples_match_live_replies)'
```

To recapture, set `UPDATE_NATIVE_BOARD_SAMPLES` to an absolute output directory
when running that test. Then review and copy the changed captures into
`test-vectors/`.
