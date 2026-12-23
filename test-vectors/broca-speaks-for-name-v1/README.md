# Broca named `speaks_for` reader samples

- `named-marks-send.json`: active `session.send` reply for an input carrying
  `notice: true` and `speaks_for: {agent_id: "agent-a", name: "Ada"}`.
- `named-marks-read.json`: `session.read` with display facts, including both marks
  on the system and user input messages.
- `named-marks-run-status.json`: completed `run.status` for the same run. This
  surface does not contain message marks.
- `named-marks-reuse.json` and `named-marks-reuse-2.json`: `send_id_reuse` with
  `detail.field: "speaks_for"` when a retry changes or drops the speaker name.
  The two refusal bodies are byte-identical.

The source `compaction-named-speaker.json` belongs to Magic Context and is
intentionally excluded. Core's compatibility tests are in
`crates/prefrontal-core-module/src/runtime_tests/runner/llm_runner_consumer_broca_contract_named_speaker.rs`.
