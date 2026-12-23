# peer.thread v2 — open a conversation at a message

These synthetic samples are recorded through core's real management handler,
including route admission, dispatch, SQLite reads and reply serialization. They
contain no live-store messages. `SHA256SUMS` pins the JSON bytes, with paths
relative to this directory. Each file records the `route`, `request`, and `reply`.

## Request and reply

`peer.thread` is a read-only query for attested operator app routes, including
the desktop's direct `ck-desktop` route. A client that imitates a phone app's
harness name without attestation cannot use this query. Non-operator routes
receive `operator_carrier_required`.

Params are `{agent_a, agent_b, around?, before?, after?, limit?}`. Both agent IDs
must be nonempty. `limit` defaults to 50 and must be 1–200. The query matches
stored agent IDs in either direction, without a project or session filter. It
excludes messages that lack either agent ID or that the recipient discarded.
An ordinary read for an unknown pair returns an empty list.

On success, `result` contains `messages` and may include `next` and `newer`
cursors. Each message has:

- `id`: the peer message ID (`pm_…`), which can be passed as `around`.
- `fromAgentId`, `toAgentId`: the stable sender and recipient IDs.
- `body`: the message text.
- `urgency`: `high`, `medium`, or `low`. Old rows without urgency read as `medium`.
- `sentAt`: Unix milliseconds.
- `read`: whether the recipient read the message. `readAt` (Unix milliseconds)
  is present when read.
- `replyToId`: present when the stored message replies to another peer message.

All pages sort newest first by `sentAt`, then by `id` descending for ties. Use
at most one of `around`, `before`, and `after`:

- Omit all three to start at the newest message.
- Pass `around` to include the named message and up to `limit - 1` neighbors.
  Split the remaining slots evenly between older and newer messages, giving
  the extra slot to the older side when `limit` is even. If one side runs out
  of messages, fill its unused slots from the other side.
- Pass `next` unchanged as `before` for the next older page, excluding the
  previous page's oldest message. Ordinary reads and `before` pages may include
  `next` but never `newer`.
- Pass `newer` unchanged as `after` for the next page toward the newest message,
  excluding the previous page's newest message. The page selects the closest
  newer messages, still returned newest first. It may include its own `newer`
  but never `next`.

An `around` page can include both cursors. Each cursor is omitted when there
are no remaining visible messages in its direction. Tokens are opaque and
bound to the unordered agent pair and the direction: swapping the two agent
IDs is allowed, but changing the pair or using the wrong cursor parameter is
not. Legacy tokens with no direction marker are accepted as `before` only.
Cursor-based pages are not snapshots: messages can be discarded or deleted
between requests. Reading a page does not mark any messages read or delivered.

Refusals carry `code` and a plain-text `message`. Branch on `code`: an unknown
`around` ID or a discarded same-pair message gives `not_found`; a message
outside the pair, a wrong-direction token, or supplying more than one of
`around`, `before`, and `after` gives `invalid_request`.

## Samples

- `unknown-agent.json`: a pair that never exchanged a message; the reply is an
  empty thread (`{"messages": []}`), not a refusal.
- `two-way.json`: both directions, all three urgencies, read and unread messages,
  and a reply to an older message.
- `first-page.json`: a bounded page from the newest message, with `next`.
- `next-page.json`: the continuation for `first-page.json`, splitting messages
  with equal timestamps.
- `around-page.json`: opens around the reply, with messages on both sides of
  the anchor and both cursors.
- `around-next-page.json`: continues toward the oldest message with `before`.
- `around-newer-page.json`: continues toward the newest message with `after` and
  carries its own `newer` token.
- `around-newest.json`: opens around the newest message, with `next` but no `newer`.
- `refused-unknown-around.json`: no such peer message.
- `refused-discarded-around.json`: a discarded same-pair message, indistinguishable
  from an unknown ID in the reply.
- `refused-around-outside-pair.json`: an ID for a message not between these agents.
- `refused-around-with-before.json`: `around` supplied alongside a valid `before` token.
- `refused-cursor-direction.json`: a `next` token supplied as `after`.
- `refused-non-operator.json`: a client using a phone app's harness prefix on an
  unattested route.

## Reproduce

```sh
UPDATE_PEER_THREAD_V2_VECTORS=1 cargo nextest run -p prefrontal-core-module \
  --lib --bins -E 'test(=peer_thread_vectors::peer_thread_v2_vectors_match_real_handler)'
```

Without the update variable the same test checks every sample and checksum
byte-for-byte.
