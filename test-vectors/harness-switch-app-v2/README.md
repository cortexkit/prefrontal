# App harness switch samples, v2

Desktop and phone fixtures from Prefrontal's real handlers, for the replies that
a move with sealed history changes and for the `agent.switch_status` replies that
no longer list `code_history`. Each JSON file contains `consumers`, one
`request`, and its `replies`. Every reply not listed here is still the one in
`test-vectors/harness-switch-app-v1`.

A move with sealed history leaves the chat's older messages where they were
written and moves only the messages in use. `agent.switch_targets` says before
the start which kind a move will be (`test-vectors/harness-switch-targets-v2`).

## `agent.switch_status`

The steps of such a move are `seal`, `hold`, `wrap_up`, `export`, `import`,
`check`, `move_memory`, `first_view`, `start` and `leave`.
`seal`, `export` and `leave` are new; there is no `translate`. An app shows a
step it doesn't know as running.

No move lists `code_history` any more. While Prefrontal copies the undo history,
`move_memory` is the current step, or `start` where there is no memory to move.
A file with the name of one in the first set shows the same case without that
step; `status-code-history.json` is the moment of the copy.

- `status-seal-pending.json`: just started.
- `status-seal-running.json`: the old chat's older messages are being prepared.
  `progress: {done, total}` counts messages. The Fonso keeps working and still
  gets messages in this step. `done` can fall when more messages turn up.
- `status-sealed-hold.json`: `seal` is done and carries no progress any more.
  From here on the Fonso waits, as in every move.
- `status-sealed-export-without-summary.json`: the messages in use fit the new
  model, so no summary is needed and `wrap_up` leaves the list.
- `status-sealed-start-without-memory.json`: the chat's old harness ran it
  without a memory module, so there is no memory to move. `move_memory` and
  `first_view` leave the list once `check` is done.
- `status-seal-cancelled.json`: cancelled while preparing. Nothing moved.
- `status-leave.json`: the new chat runs; the old session is being closed.
- `status-sealed-done.json`: finished.

A part of CortexKit can refuse a step, not answer for ten minutes, or give an
answer that this version can't read. `stopped.code` is then `owner_refused`,
`owner_unreachable` or `owner_reply_unreadable`. `stopped.message` names the part
and says what becomes of the Fonso. `stopped.detail.module` is the part's id, in
all three codes, for an app that writes its own sentence. `stopped.detail.message`
has the part's own words, which are often technical: show them only on request.

- `status-aborted-step-refused.json`: refused before anything moved, so the move
  was undone.
- `status-stuck-step-refused.json`: refused after the point of no return.

A chat that is too large for the new model needs a summary first, and a spending limit can keep that
from being written. The move then stops at once with the known code `wrap_up_failed` and the cause
`switch_summary_spend_limit`. Its optional value `resets` is the time when the limit starts anew.

- `status-aborted-spend-limit.json`: stopped by the limit. Nothing moved.

## `agent.switch_harness`

- `start-invalid-params.json`: a harness that doesn't exist. The v1 file of this
  name asks for `pi`, which is a harness now.
- `start-switch-notice-required.json`: a move with sealed history of a chat that
  no earlier move left messages of in place, from an app that didn't show the
  entry's `notice`. An app sends
  `noticeShown: true` only when it showed the `notice` it was served. Entries
  without a `notice` don't need the member.
- `start-harness-unsupported.json`: a move to Pi that would have to copy the
  chat. No runner copies a chat into Pi.

The recorder writes switch rows with the store's APIs, using fixed test ids and
times. Regenerate from the worktree root:

```sh
RECORD_HARNESS_SWITCH_SEALED_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/harness_switch_sealed_real_handler_samples$/)'
```

For remote regeneration, set `RECORD_HARNESS_SWITCH_SEALED_SAMPLES` to the
absolute path of an untracked output directory in the worktree instead of `1`.
Return the JSON files and `SHA256SUMS` to this directory. Run the same filtered
test without the environment variable to compare fresh captures against the
committed files. Verify the manifest with `shasum -a 256 -c SHA256SUMS` from
this directory.
