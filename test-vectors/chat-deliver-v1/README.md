# `chat.deliver` examples

`chat-deliver.json` records replies from prefrontal's real management handler on
a daemon-verified module route, followed by an inbox list row and the rendered
notice the head receives. The list row keeps the module string in `source`
and projects the message's display metadata in `chat`. The sample normalizes
the generated item id and acceptance timestamp. The over-limit case sends
65,537 `x` bytes, one byte over the 64 KiB text limit. The sample records that
input by repetition count rather than repeating the bytes in the file.

`wake-record.json` records the app transcript notice built from the same chat
facts. Its `refs.source` uses the same display metadata as the list row's `chat`
object. An opaque id that cannot fit the display contract stays in the inbox
item but is not projected into a display record, where shortening it would
change its identity.

Regenerate both files from the repository root:

```sh
CHAT_DELIVER_UPDATE_VECTORS=1 cargo nextest run --locked -p prefrontal-base -p prefrontal-core-module --lib --bins -E 'test(/chat_deliver_real_handler_vectors|chat_message_wake_record/)'
(cd test-vectors/chat-deliver-v1 && shasum -a 256 README.md chat-deliver.json wake-record.json > SHA256SUMS)
```
