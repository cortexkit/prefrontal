Thalamus harness_move.freeze answers with the optional `blocker` member (commit 11df2f48a9, branch blocker-1220).
freeze-busy: a run is still active (a send queued behind it), code run_active.
freeze-busy-call: a live tool call on an open run, code tool_call_in_flight, with run_id, call_id and tool.
An idle answer carries no blocker and is unchanged: {"frozen": true, "busy": false}.
