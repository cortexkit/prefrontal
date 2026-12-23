# `peer_send` display records, v1

Byte-for-byte copies of the exact display records prefrontal writes to Chat
Views for every `peer_send` call. The desktop and phone apps need `toAgent`
(the recipient's stable agent id) to show the recipient's face and open the
right conversation from this record, including when the replied-to message
has left the context window and a `reply_to_pmid` reply names no agent in
its input.

Each file holds the tool-level `input` for the case and the recorded
`record` body. Every `record` validates against the served `core.peer_send`
revision 1 record schema (`crates/prefrontal-core-module/views/peer_send.json`).

| File | Case | Guaranteed fields |
| --- | --- | --- |
| `direct-send.json` | Send to a registry Alfonso by name | `toAgent`, `messageId`, `state: "sent"`, `outcome: "success"` |
| `reply-to-registry-sender.json` | `reply_to_pmid` reply to a message from a registry Alfonso; the input names no agent | `toAgent` is that Alfonso's id, `messageId` is the reply's pmid, `state: "sent"`, `outcome: "success"` |
| `held-elsewhere.json` | Send whose recipient is held on another computer | `toAgent`, `messageId`, `state: "held"`, `outcome: "success"` |
| `reply-to-outside-session.json` | `reply_to_pmid` reply to a message from an unregistered outside session | `messageId`, `state: "sent"`, `outcome: "success"`; no `toAgent` |
| `refused-unknown-recipient.json` | Send refused (unknown recipient) | `outcome: "error"`, `reason: "refused"`; no `toAgent`, `messageId`, or `state` |

Every file also carries the shared `outcome` fact and a `durationMs` (see
below). No file carries message prose: display records hold ids and codes
only, and the pinning test asserts that.

## The `toAgent` rule

`toAgent` is the stable recipient agent id whenever the recipient resolved
to an Alfonso in the fleet, including replies by `reply_to_pmid`, and it's
absent otherwise. A reply to an Alfonso carries that Alfonso's id even
though the input names no agent; a reply to an unregistered outside session
carries no `toAgent`; a refused send carries no `toAgent` because nothing
was delivered.

## Producer

The pinning test is `peer_send_display_vectors_pin_every_sampled_case` in
`crates/prefrontal-core-module/src/dispatch/peer_tool_tests.rs`.
It drives the real handler path for each case — `peer.enqueue_message`
dispatch inside a `peer_send` display capture, with the tool layer's
refused-error mapping — asserts the live `toAgent`, `messageId`, `state`,
and `outcome` values (including that the reply cases resolve to the right
recipient), then redacts only the volatile fields and compares the bytes.

Two fields are normalized, not recorded raw: random ids become the fixed
synthetic `agent_…` / `pm_…` values in the files (the test checks the live
ids first), the `reply_to_pmid` values under `input` are redacted
placeholders in the same shape, and `durationMs` is normalized to `0`
(production records carry the handler's measured milliseconds).

## Canonical form

`serde_json` pretty output with sorted keys, UTF-8, one trailing newline.
`SHA256SUMS` covers every JSON file; check with:

```sh
cd test-vectors/tool-views-peer-send-v1 && shasum -a 256 -c SHA256SUMS
```

Regenerate from the repository root (writes the JSON files and
`SHA256SUMS`; the test otherwise compares in memory and rejects extra
`.json` files):

```sh
UPDATE_TOOL_VIEWS_PEER_SEND_VECTORS=1 cargo test -p prefrontal-core-module --lib peer_send_display_vectors_pin_every_sampled_case
```
