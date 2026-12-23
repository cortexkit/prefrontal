# thalamus-describe-retract-1208

Thalamus's `role.describe` answers with the `retract_own_send` group (llm-runner
contract §9.2; the daemon-attested sender recorded on an owned send may retract
it), as served by its OpenCode 2, Pi and Claude Code sessions. Nothing else
changed: each body is that host's otherwise unchanged describe.

These are byte-for-byte copies of the complete `role.describe` answers in
`shared-readers-describe-retract-1208/` (read-only to prefrontal):
`opencode2.json`, `pi.json` and `claude-code.json`, with the module's version
written as `<v>`. From this directory, run `shasum -a 256 -c SHA256SUMS` to
verify the pinned files. The fixtures are pinned; future changes must publish a
new version.
