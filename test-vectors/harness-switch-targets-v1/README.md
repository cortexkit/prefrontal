# App harness switch target samples, v1

Desktop and phone fixtures from Prefrontal's real `agent.switch_targets`
handler. Each JSON file contains `consumers`, one `request`, and its `replies`;
the single reply is the result payload.

The reply lists one entry per harness `agent.switch_harness` knows, in a fixed
order: `opencode2`, `claude-code`, `antigravity`, `broca`. Each entry has
`harness`, `runnerModule`, `title` (the name to show) and `offered`. An entry
that is not offered carries `reason`, the refusal code `agent.switch_harness`
returns for that harness, and `detail` when that refusal has one. Models are
not checked: read each harness's models from `route.head_choices`.

A move to a harness Thalamus hosts is offered only when Thalamus's
`role.describe` lists the move from the Fonso's harness in
`harness_move.within`. A Thalamus that declares no `harness_move` moves between
OpenCode 2 and Claude Code only, so Antigravity is refused
`harness_unsupported`.

- `targets-thalamus-opencode2.json`: a Fonso on OpenCode 2, with a Thalamus
  that declares no moves. Claude Code and Model Runner are offered;
  Antigravity is refused `harness_unsupported`; OpenCode 2 is refused
  `same_harness`.
- `targets-antigravity-offered.json`: the same Fonso, with a Thalamus that
  declares the move from OpenCode 2 to Antigravity. Claude Code, Antigravity
  and Model Runner are offered.
- `targets-model-runner.json`: a Fonso on Model Runner. OpenCode 2, Claude
  Code and Antigravity are refused `harness_unsupported`, because a move can
  start only from OpenCode 2 or Claude Code. Model Runner itself is refused
  `same_harness`, which `agent.switch_harness` checks first.
- `targets-agent-moving.json`: a Fonso moving to another computer. Every
  harness is refused `agent_moving`.
- `targets-move-unavailable.json`: a Fonso on OpenCode 2 while Model Runner is
  not running. Model Runner is refused `move_unavailable` with
  `detail: {missing: [{module, operation}], retryable: false}`, the same detail
  as the `agent.switch_harness` refusal.

The recorder seeds the Fonso with the store's APIs and fixed test ids. The
Fonso's location, the module catalog and Thalamus's `role.describe` answer come
from fakes; the list never asks routing for models.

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
