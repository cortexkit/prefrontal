# App harness switch target samples, v2

Desktop and phone fixtures from Prefrontal's real `agent.switch_targets`
handler. Each JSON file contains `consumers`, one `request`, and its `replies`;
the single reply is the result payload. The entries are those of
`test-vectors/harness-switch-targets-v1` with these additions:

- An offered entry says how the chat's history moves: `history: "copy"` copies
  the whole chat, `history: "sealed"` leaves the older messages where they were
  written and moves only the messages in use, which takes seconds.
- An offered entry carries `notice`, a sentence to show before the person
  starts the move, while no earlier move left messages of the chat in place. A
  young chat that was never summarized moves whole, so it can carry `notice`
  before more than one move.
  `agent.switch_harness` refuses such a start (`switch_notice_required`) unless
  the app says with `noticeShown: true` that it showed the sentence.
- `pi` is listed, between `antigravity` and `broca`, when the Fonso can move to
  Pi or already runs on it. Only a move with sealed history can reach it.
- A move with sealed history starts from every harness, not only from OpenCode 2
  and Claude Code.
- Every request asks the modules anew. A harness is missing from the list while a
  module that decides how the history would move there doesn't answer within
  three seconds. `agent.switch_harness` then answers `move_check_unavailable`,
  which can be retried.
- A chat whose older messages are already in place can't be copied any more. A
  harness it can't reach is refused with one of `sealed_history_source_unsupported`,
  `sealed_history_destination_unsupported`, `sealed_history_parts_unreadable` and
  `sealed_history_compaction_unsupported` (the module that summarizes the chat
  can't follow such a move).
- From Agent Coordination 0.1.25 on, a chat whose program can't pass on its older
  messages right now is refused for every other harness with the same reason:
  `sealed_history_needs_summary` (it works after the chat's history has been
  summarized the next time), `sealed_history_damaged` (older messages are missing
  or can't be read) or `sealed_history_blocked` (any other cause). An app that
  doesn't know a reason shows its general sentence.

The files with the names of the first set hold the same cases, all of them
copies. The others:

- `targets-sealed-first.json`: a Fonso on OpenCode 2 that never moved this way.
- `targets-sealed-again.json`: the same Fonso after such a move. No `notice`.
- `targets-sealed-from-pi.json`, `targets-sealed-from-model-runner.json`: the
  same for a Fonso on Pi and on Model Runner.
- `targets-sealed-parts-unreadable.json`: no other harness can open the parts
  that hold the older messages.
- `targets-sealed-needs-summary.json`, `targets-sealed-damaged.json` and
  `targets-sealed-blocked.json`: the chat itself can't move now, so every other
  harness names the same reason.

The recorder seeds the Fonso with the store's APIs and fixed test ids. The
Fonso's location, the module catalog, the runners' `role.describe` answers and
what they declare about sealed history come from fakes.

Regenerate from the worktree root:

```sh
RECORD_HARNESS_SWITCH_TARGETS_SAMPLES=1 cargo nextest run --locked -p prefrontal-core-module --bin ck-prefrontal -E 'test(/harness_switch_targets_real_handler_samples$/)'
```

For remote regeneration, set `RECORD_HARNESS_SWITCH_TARGETS_SAMPLES` to the
absolute path of an untracked output directory in the worktree instead of `1`.
Return the JSON files and `SHA256SUMS` to this directory. Run the same filtered
test without the environment variable to compare fresh captures against the
committed files. Verify the manifest with `shasum -a 256 -c SHA256SUMS` from
this directory.
