# Thalamus remote-tool-call samples (`tool_routes`, version 1)

Contract: `cortexkit-role-llm-runner` 0.10.4, §9.25. The runner declares
`tool_routes` in `role.describe`, and prefrontal sends `routes` in plan tool
items only when the runner declares it and the remote-tool-calls setting is on
(off by default).

These are byte-for-byte copies of the complete `role.describe` answers, one
`run.tool_calls` read, and one routed call's result from
`shared-thalamus-readers/tool-routes-v1/` (read-only to prefrontal).
`role-describe-{opencode2,pi,claude-code}.json` are the hosts' otherwise
unchanged describes, each now listing `tool_routes` in `capabilities`.
`run-tool-calls.json` is a routed call's read: it carries the `tool_route`
fact (`{"argument": "machine", "value": "workstation"}`), the remote target in
`dispatched_to`, and the stripped args (no `machine` key). `call-result.json`
is that routed call's result, whose content ends with one text part,
`Ran on workstation.`

To record new replies, re-export the same five files from the shared
directory. From this directory, run `shasum -a 256 -c SHA256SUMS` to verify
the pinned files. The fixtures are pinned; future changes must publish a new
version.
