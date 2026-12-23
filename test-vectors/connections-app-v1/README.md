# Connections added-server v1 (Prefrontal pin)

`mcp-access.json` is a byte-for-byte copy of Plexus's
`crates/plexus-module/tests/fixtures/connections-app-v1/mcp-access.json`
(Plexus tag `connections-app-v1.7`). Its SHA256 is pinned in `SHA256SUMS`.

It records the `plugin_access.list` row for an MCP server a person added by
hand in Service Connections: package `@local/plugin-teamdocs`, capability tag
`plugin:local.teamdocs/v1`, title `Team docs` (the person's name for the
server), plus the `plugin_access_changed` notices for a pick that was granted
and then removed.

Prefrontal's replay test decodes the `list` reply through the real
`plugin_access` client decoder and checks the `agent.configuration` plugin-row
mapping, the capability-tag grammar, the granted-tag head-plan path, and that
`@local` picks need no catalog pin and do not travel with a moved Alfonso.
