# Broca runaway and tool-loop samples

Each set contains the full `run.status` reply, the `session.subscribe` terminal `run_finished` frame, and the `session.send_status` reply. `output-limit` ends with permanent provider code `output_limit`; `tool-loop` ends with permanent provider code `tool_loop`; `recovered-cut` completes normally after an incomplete tool call.

Verify the nine JSON payloads from this directory with `shasum -a 256 -c SHA256SUMS`.
