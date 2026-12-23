# Paged import move lists (broca, 14 Nov)

Request and reply bodies from BROCA's serve path (`head_import_serve::a_move_list_too_large_for_one_frame_is_served_in_pages_through_serve`), importing a synthetic OpenCode 1 extract of 100,000 messages. The request source paths use a synthetic `/tmp/broca-tests/` root. Replies are the daemon's own bytes, `result` envelope included.

`session.import` with a file source accepts an optional `moves_from` (zero-based row index into the move list):

- The value isn't part of the import's payload digest. Any repeat with the same `import_id` and payload matches the stored receipt, whatever page it asks for, and is answered from the receipt without importing again.
- With `moves_from`, the reply's `moves` holds the rows from that index, up to 2 MiB of rows, plus `total` (rows in the whole list) and, while rows remain, `next_from` (the `moves_from` of the next page). Every other reply member is the same on every page.
- Without `moves_from`, the reply is today's bytes: the whole list when it fits in the 4 MiB frame, `response_too_large` when it doesn't (`unpaged_too_large`).
- A `moves_from` past the end is refused `invalid_params`. A value equal to `total` returns an empty `rows`.
- While the session runs a run, the import (and so every page) is refused `session_busy`. Page the list right after importing, before the first send.

Files:
- `session.import.paged_first`: the import itself with `moves_from: 0`. Rows 0 to 30116, `next_from: 30117`.
- `session.import.paged_repeat`: a repeat with `moves_from: 30117`, answered from the receipt.
- `session.import.paged_last`: the last page. No `next_from`.
- `session.import.unpaged_too_large`: a repeat without `moves_from`, refused as today.

These captures omit the middle page at offsets 60076 through 90034. They pin
individual page parsing and core's lossless relay, not a complete import.
The operator script's assembly test uses the first reply's shape and members
with a small, complete synthetic row chain to check ordering and total counts.

A head import with 422,872 move rows takes about 15 pages.
