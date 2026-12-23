# Review send samples

These are requests and replies from the real operator handler for `review.round`.
The samples share a review, starting with one existing note, and appear in call
order in `SHA256SUMS`. Run the following to regenerate them:

```sh
UPDATE_REVIEW_VECTORS=1 cargo nextest run -p prefrontal-core-module --bins -E 'test(=review_vectors::review_round_send_vectors_match_real_replies)'
```

Without `UPDATE_REVIEW_VECTORS`, the test compares the served JSON and its
SHA-256 manifest with the committed files. IDs, paths and timestamps that vary
between runs are normalized as in [reviews-v1](../reviews-v1/README.md).

| Sample | What the app sent |
| --- | --- |
| `notes-only.json` | The existing notes-only request and response. |
| `replies-only.json` | A reply without a new round. |
| `states-only.json` | A state change without a new round. |
| `replies-and-states.json` | Both kinds of thread edits without a new round. |
| `mixed.json` | A new note, a reply, and state changes, one with a reason. |
| `repeat.json` | The same `sendId` and body as `mixed.json`, returning the original receipts. |
| `refused-state.json` | An invalid state at index 1 in an otherwise valid mixed send. |
| `refused-reply.json` | A reply to a missing note at index 0 in a mixed send. |

Sends with replies or states return `noteIds`, `replies`, and `states` in the
order submitted, in addition to the current review and the existing
`clientNoteIds` mapping. `round` is `null` when the send creates no new round;
`version` is needed only for a send that creates a round. A refusal of an item
identifies its `part` and zero-based `index` without applying any part of the send.
