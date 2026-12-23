# AFT worker command-stop vectors

`wire.json` is copied byte-for-byte from AFT's producer fixture at
`crates/aft/tests/fixtures/bash-kill-scope/wire.json` in an AFT checkout newer
than commit `9d3ee66622`. It is not synthetic. AFT's command, management-route
and remote-execution tests consume these same five request/reply cases.

Core consumes the management envelope (`op`, `status`, `data`), not the
agent-facing tool-provider envelope. Support is advertised by the selected shell provider's
catalog entry's `roles` list: a `management_surface` role with a mutating
`bash.kill_scope` operation. There is no separate capability-string flag.
Core selects that entry from the worker's recorded admitting fetch plan:
each tool-item provider whose frozen composition carries `shell.exec/v1`
gets an independent stop obligation. The serving module need not be named
`aft`, and an empty shell-provider set needs no command stop.

The `nothing_running` answer completes a stop, including a scope with no
commands. Core trusts `status: "ok"`, not a nonzero kill count or the remote
cancel diagnostic string. Requests authenticate the management route as
`reserved:prefrontal-core`; the principal is not a caller-supplied parameter.

`management-samples.json` contains real management-route request/reply frames
captured on the Linux build server, supplied from AFT main `81141f313c`.
Its embedded capture provenance names the generating AFT commit `9c036103d8`.
It is pinned byte-for-byte with SHA-256
`3d23efdcc30cd89b9a7cc3e0081c096520016c1d934c4ed09516b8a9eff90942`.
The file documents its machine-specific task/job placeholders. Its captured
`kill_scope_failed` reply drives core's retry tests; no synthetic failure wire
fixture stands in for it. The killed-entry order is not asserted.
