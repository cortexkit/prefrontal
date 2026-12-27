# Pre-change Alfonso plans

These snapshots hold what an earlier planner composed for existing Alfonsos. An
Alfonso that already exists must keep getting these bytes, because a changed
prompt loses its provider's prompt cache. So don't regenerate the files when the
planner changes: a difference means that the planner changed an existing
Alfonso's plan.

What may be refreshed is a tool's own definition, when that tool gains an
optional input and a new version. The persona text, the plan, the tool order and
the program routes stay as they are.

The `board` tool is always part of the plan. A head without a board setting
composes these bytes, and so does a head whose settings still say
`board.enabled: true`.

The tests use the production plan composer and a fixed provider catalog. Each
snapshot records the rendered persona text, the fetch plan (including all
tool-item and system-text params), the direct tools' definitions, and the
program routes. `provider_tools` is recorded from the final `PlanSpec` because
the wire plan sorts the composition's tool lists by name.

- `builtin-base` uses the embedded base Registry document on its own;
  `builtin-swe-head` uses the configured SWE head.
- `catalog-swe-head` and `catalog-cto` use the published packages over
  `@cortexkit/persona-base` 1.3.0. In particular, SWE head's pinned
  `browser_use` is routed to programs but not served directly.
- `catalog-embedded-base` seeds an applied revision with an older `builtin`
  pin and loads its capability tokens through the legacy catalog planner.
- `stored-local-persona.json` contains the exact package bytes and digest
  emitted by the pre-change hire composer. The `stored-local-*` tests install
  those bytes and never recompile the authored input. They cover the default
  recommended inbox (unsaved and explicitly checked), and a saved unchecked
  inbox with an untick on another row, before and after an unrelated save.

`program_routes` lacks five rows that the first capture had: those of
`init_save`, `hire_head` and `available_models`, which were removed, and those
of `meeting` and `meeting_wait`, which became a persona tool group that built-in personas don't select. Every other byte is
unchanged; the test `removed_tools_changed_only_their_program_route_rows` puts
the five rows back and compares the result with the bytes recorded before.

`stored-local-unsaved` gained the rows of Agent Foundational Toolkit, Magic Context and
Automations in `program_routes`. Its plan names those modules without choosing
any of their tools, and the chat then gets their default tools. Programs used to
get none of them. The prompt, the plan and the direct tools are unchanged, so an
existing Fonso's prompt cache isn't affected.
