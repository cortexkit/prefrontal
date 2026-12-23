# Plugin access examples for guide discovery

These examples follow the Service Connections reply format. The test uses a
fictional Fonso and synthetic permission IDs. It grants two plugins after the
first search and checks that the next search finds both guides.

- `plugin-access-list.json`: `plugin_access.list {agent_id}`: both plugins `granted`, tags
  `plugin:cortexkit.linear/v1` and `plugin:cortexkit.notion/v1`.
- `plugin-access-get-linear.json`, `plugin-access-get-notion.json`: `plugin_access.get
  {agent_id, package}`: `granted`.

`tool.catalog` is a tool-provider call, not a management operation, so the operator
connection can't make it (`unknown_method`). A head program's reply comes from
prefrontal's own route; the real-handler sample for that shape is
`plugin-codemode-v2` in Service Connections' fixtures.
