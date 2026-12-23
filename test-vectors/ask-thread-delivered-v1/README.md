# Ask clarification delivery, v1

These captures come from the real `ask.get` management handler and
`ask.watch_pending_for_user` stream handler. All identities and content are
synthetic placeholders. The producer is
`phone_watch::tests::ask_thread_delivered_vectors_capture_landing_and_late_receipts`
in `crates/prefrontal-core-module/src/ask_thread_delivered_vectors_tests.rs`.

## Optional field

`deliveredMs` is the epoch-millisecond time at which a person-authored (`who:
"user"`) clarification was confirmed in the asking Alfonso's chat. It belongs to
that entry, not to the full thread or the ask's current revision. It never precedes
the entry's `atMs`. Agent entries never receive it.

An absent field means the entry has not been confirmed in the Alfonso's chat.
It is also absent when the Alfonso was told only that a clarification is waiting.
It stays absent when delivery is unconfirmed or the inbox stops trying to send
the entry without delivering it. If the full entry is confirmed later, the field
appears then.

## Files

Every JSON file contains a real `get` reply and a `watch_pending_for_user` change
frame for the same row. The watch omits reminder bookkeeping, as before.

| File | What the capture shows |
| --- | --- |
| `mixed-thread-not-landed.json` | Neither person entry has landed. Both have the same text and were sent at different times, with an agent entry between them. |
| `watch-change-landed.json` | The watch change frame emitted when the later person entry gains `deliveredMs`. The agent entry beside it still has no `deliveredMs`; the earlier person entry and ask revision are unchanged. |
| `unconfirmed.json` | The earlier person entry has an unconfirmed receipt and still has no `deliveredMs`. An appended agent entry supplies the watch change while the item is unconfirmed. |

The producer checks the exact receipt time and the watch cursor before normalizing
timestamps to `1700000000000`, the watch's process-lifetime identifier to 32
zeroes, and watch/read counters to null. `SHA256SUMS` pins every generated JSON
file.

## Reproduce

From the repository root, verify without any update flags:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib --bins -E 'test(/^phone_watch::tests::ask_thread_delivered_vectors_capture_landing_and_late_receipts$/)'
```

To regenerate writable files, run the same command with
`UPDATE_ASK_THREAD_DELIVERED_VECTORS=1`. On a build server with a read-only
checkout, also set `PREFRONTAL_VECTOR_OUTPUT_DIR="$PWD/vector-output"`, return the
three JSON files and `SHA256SUMS` from `vector-output/ask-thread-delivered-v1/`,
and copy them here. Verify again without either flag.

Verify checksums from this directory with `shasum -a 256 -c SHA256SUMS`.
