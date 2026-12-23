# thalamus-antigravity-tool-name-v1

Recorded from Thalamus next-1220b (commit after 887485eaf, "Name Antigravity plan calls by
their plan name in tool_times") by the real test
`real_antigravity_serves_each_calls_identity_and_times` on Antigravity 1.6.1 (Linux, offline
stand-in model).

What changed for readers: in `session.read` with display facts, each Antigravity
`tool_times[]` entry for a plan tool now carries `name` (llm-runner 0.10.45, CONTRACT §4.2):
the plan's name (`echo`), the same name live `tool_started`/`tool_finished` frames and display
rows use. The stored message keeps the agent's own name (`mcp_thalamus_echo`). Calls to the
agent's own tools carry no `name`. Nothing else changed.

Files: role-describe.json, session-read.json (two tool_times entries with `"name": "echo"`),
session-history.json, live-tool-frames.json.
