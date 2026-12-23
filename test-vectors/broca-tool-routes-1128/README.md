# Broca tool-route replies

These replies show routed and interrupted tool calls, an error returned by
the remote target, and the opt-in blocks view in Broca 0.4.164 for llm-runner
0.10.5 §9.25 (`tool_routes`). Broca's 1 Dec re-recording (`tool-routes-1201`)
uses same-length synthetic `run-sid-` IDs and includes updated timestamps
and call keys in the routed and interrupted cases. Broca's internal records
are not included. From this directory, verify the captures and README with
`shasum -a 256 -c SHA256SUMS`.

- `session_read.reply.json` contains the original model inputs and transcript
  results. `Ran on laptop.` is the last line of the remote tool result; the
  separate assistant answer is `done`. The coded `outcome_unknown` error is a
  federation deadline, not a target-answered error.
- `run_tool_calls.reply.json` shows the sent arguments with `machine` stripped
  on routed calls, plus the dispatch facts and outcomes.
- The `interrupted_` replies distinguish a dispatched call held before
  execution from its unsent successor. Both are `not_executed` in
  `run.tool_calls`; only the held call has dispatch facts.
- The `*_answered_error.reply.json` replies capture a failed call answered by
  the remote target. `session.read` shows the `permission_denied` code, the
  serialized detail, and `Ran on laptop.` as the message's last line;
  `run.tool_calls` records the failed outcome and the sent arguments.
- `session_read_parts.reply.json` captures the opt-in `media: "blocks"` shape
  with `Ran on laptop.` as a separate text part. Prefrontal does not request
  this shape, so its reader tests do not use this capture.
