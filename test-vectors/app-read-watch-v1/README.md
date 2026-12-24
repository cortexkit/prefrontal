# App read watches, v1

These watches report changes to an existing read so the apps can stop polling. Each one takes the same params as the read it mirrors:

| Watch | Read it mirrors | Evaluated at most every |
| --- | --- | --- |
| `work.graph_watch` | `work.graph` | 3 s |
| `artifact.list_for_user_watch` | `artifact.list_for_user` | 1 s |
| `review.list_for_user_watch` | `review.list_for_user` | 1 s |
| `persona.list_watch` | `persona.list` | 1 s |

## Frames

Every notice is one JSON object with a `frame` member:

- `{"frame": "snapshot", "digest": "<sha256>", "body": <read answer>}` when the encoded frame fits in one notice (196,608 bytes). `body` is byte for byte what the mirrored read returns.
- `{"frame": "hint", "digest": "<sha256>"}` when it doesn't fit. The app calls the mirrored read itself to get the answer.

`digest` is the SHA-256 of the encoded read answer, so a snapshot and a hint for the same answer carry the same digest.

## Rules

- The first notice comes right after the watch opens and holds the current answer. It is a hint when the answer is too large, so a hint can come first.
- After that, a notice comes only when the answer's digest changes. A commit that leaves the answer byte-identical sends nothing.
- Each notice is a snapshot or a hint, decided by size alone. Consecutive notices can switch between the two.
- If the very first read fails, the watch ends with that read's error. A failure after that is retried every 5 s, and nothing is sent until a read succeeds with a changed answer.
- A refusal (for example an unknown id) ends the watch with the read's own refusal.
- The mirrored reads stay as they are.

## Files

Each `*-snapshot.json` file holds the request, the mirrored read's answer (`read`), the first notice (`snapshot`), and the answer and notice after one change (`changedRead`, `changed`). Each `*-hint.json` file holds the request, the read's encoded size (`readBytes`), the first notice (`hint`), and the size and notice after one change (`changedReadBytes`, `changedHint`). `SHA256SUMS` covers every file here except this README.

`persona.list_watch-refused.json` records the error returned to a caller that cannot read the persona list.
