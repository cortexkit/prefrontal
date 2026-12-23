# broca tool-outage error samples

These samples exercise a tool call whose provider was restarting. Generated IDs
have same-width synthetic replacements. `broca_tool_outage_samples_tests.rs`
checks the public bytes against `SHA256SUMS`.

The tool error keeps `"message": "tool plane unavailable"` and adds five optional sibling fields: `module`, `code`, `detail`, `nothing_sent` and `retry`. A plain tool error without them stays byte-identical to older broca builds.

| File | What it pins |
| --- | --- |
| `session_read.reply.json` | A full `session.read` reply (`{"result": ...}` envelope): user turn, the `work` tool call with its `tool_calls` attribution, the `tool_result` carrying the extended error with `is_error: true`, and the final answer. |
| `session_history.row.json` | The tool-result row (ordinal 2) from that run on its own, pretty-printed by the producer: `ordinal`, `mid`, `message.content[]` with the extended error, plus `run`, `tags` and `written_at`. Core decodes it with the same row decoder as a `session.read` page. |
| `tool_finished.frame.json` | The live `session.subscribe` control frame: a `tool_result` unit holding the same extended error, plus the nested `tool_finished` lifecycle event (`outcome: "error"`). |
| `tool_finished.event.json` | The bare nested `tool_finished` event from that frame. It has no error body; it pins that the lifecycle event itself is unchanged. |
| `tool_result.record.json` | broca's WAL `tool_result` record for the same call. Core never reads broca's WAL; it is kept so the set matches `SHA256SUMS`. |
