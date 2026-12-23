# peer.thread v1 — operator app read

These synthetic samples are recorded through core's real management handler,
including route admission, dispatch, SQLite reads and reply serialization. They
contain no live-store messages. `SHA256SUMS` pins the JSON bytes, with paths
relative to this directory.

## Request and reply

`peer.thread` is a query for the same operator-app routes as `agent.details` and
`work.graph`: a Callosum-attested paired app or a local desktop route with
subc's `alfonso-desktop` operator-app stamp. A harness label alone is not admission.
Non-operator routes receive `operator_carrier_required`.

Params are `{agent_a, agent_b, before?, limit?}`. Both agent IDs must be nonempty.
`limit` defaults to 50 and must be 1–200. The read matches stored
`sender_agent_id` and `recipient_agent_id` in either direction, without a project
or session filter. Legacy messages with either agent ID null are excluded;
core never guesses an agent ID from a session or a display name. Messages the
recipient discarded are also excluded. An unknown pair returns an empty list.

The reply is `{messages: [...], next?}`. Each message has `id` (the `pm_` ID),
`fromAgentId`, `toAgentId`, `body`, `sentAt` (Unix milliseconds), and `read`.
`readAt` is present when read, and `replyToId` when the stored message replies
to another message. The read does not mark messages read or delivered.

Messages sort by `sentAt` descending, then ID descending. Pass the opaque `next`
token as `before` to continue; its timestamp and ID tie-breaker prevent equal
timestamps from skipping or repeating messages. The token is versioned and bound
to the unordered agent pair: swapping A and B is allowed, changing the pair is
not. `next` is omitted when no more visible messages remain. Pages are keyset
reads, not snapshots: new messages do not shift a continuation, while discarded
or deleted messages can disappear between requests.

Refusals carry `code` and a plain-text `message`. Apps should branch on `code`
(`invalid_request`, `operator_carrier_required`) and may show `message`.

## Samples

- `two-way.json`: both directions, read and unread messages, and a reply-to ID.
- `first-page.json`: a bounded first page with `next`, splitting equal timestamps.
- `next-page.json`: the continuation from that real handler cursor.
- `empty.json`: no messages between the requested pair.
- `refused-non-operator.json`: a phone-like harness on an unattested route.

## Check compatibility

These are historical examples. The current handler records [v2](../peer-thread-v2/README.md).
To check that it still accepts the v1 cursor, run this from the repository root:

```sh
cargo nextest run --locked -p prefrontal-core-module --features test-support \
  --bins -E 'test(=peer_thread_vectors::peer_thread_validates_limits_and_pair_bound_cursors)'
```

## Performance

Each direction of the pair is one ordered seek on the index
`peer_messages_pair_idx` (`sender_agent_id, recipient_agent_id, created_at DESC,
id DESC`), so a page reads at most `limit + 1` rows per direction, plus the
discarded ones between them, and never sorts the conversation. A store that has
just been created uses the older `peer_messages_thread_idx`, which leaves out
discarded rows, until the new index is built after startup.
