# Basal `agent-data` archive refusal sample (v1)

`reinstall-while-archived.json` is a byte-for-byte copy of Basal's real
`agent_archived` op-wire refusal, recorded while the archived agent's own
route reinstalls its flow. Basal published it in its
`basal-agent-data-archive-v1` sample set.

That set's `SHA256SUMS` has sha256
`2dd8e4b2218fb57f0ca3d274e97dd6c7257f48390cbea3f243c43cd6bcbc8105`,
and `shasum -a 256 -c SHA256SUMS` passes there. The copy's own `SHA256SUMS`
covers the file below.

| File | Exchange |
| --- | --- |
| `reinstall-while-archived.json` | `flow.install` of a new version of the archived flow from the agent's own route, refused `agent_archived` with detail `{agent_id, archive_id}`. `archive_id` is 32 lowercase hex. |

Basal returns this refusal for `flow.install`, `flow.instantiate`,
`flow.enable`, `flow.disable`, `flow.uninstall`, `flow.instance.end`,
`flow.instance.ensure` and `flow.instance.remove`, but not for
`package.register`. The flow reconciler test
`basal_archive_sample_agent_archived_keeps_marker_without_error_and_resends_on_return`
feeds this file's `error` body, decoded the way production decodes a daemon
ERROR body, to the reconciler's Basal fake for `flow.instance.ensure`.
