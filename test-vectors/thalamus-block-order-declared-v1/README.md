# Declared block order (v1)

Each host's `role.describe` declares the `block_order` capability, and each
`session.read` page holds one ordered assistant entry whose display facts
(`part_orders`) list every entry key once in stored part order. The reads opt
in to display facts and are limited to the assistant entry; the prompt and
the host's system instructions are left out. Text and tool call are
scripted (`Ordered reply`, `call_ordered`); the pages contain no account or
conversation from outside the fixture.

Copied verbatim from Thalamus's `thalamus-block-order-declared-v1` sample set
(recorded by the harness-llm-runner conformance probe's pinned daemon,
llm-runner 0.10.28 with conformance kit 0.19.29, against pinned hosts
OpenCode 2.5.1, Pi 1.10.0 and Claude Code 2.1.346; see the shared README for
the exact probe invocation). The shared `SHA256SUMS` file's own sha256 is
`933117e117579291f1d11ac8c276bd28c88890d74d6cbb479e1820c4335ae649` and
`shasum -c` verified clean; all six sample files here are byte-identical to
the shared copies.

- `opencode2-role.describe.json`, `pi-role.describe.json`,
  `claude-code-role.describe.json`: bare `role.describe` result bodies. Each
  declares `block_order` together with its companions (`live_events`,
  `read_display_facts`, `history_display`).
- `opencode2-session.read.json`, `pi-session.read.json`,
  `claude-code-session.read.json`: bare `session.read` result pages with one
  assistant entry (`Ordered reply` plus tool call `call_ordered`) carrying
  `part_orders`, `part_keys` and `part_digests` display facts.
