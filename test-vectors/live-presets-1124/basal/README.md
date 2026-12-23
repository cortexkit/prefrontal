# Basal tool.catalog replies per preset

Written by the real `tool.catalog` handler in a test harness. Catalog replies
depend on the preset and tool definitions, not the caller's scope.

- `default`: no preset. Lists `codemode` and `flow`, plus `presets: ["head","worker","reader"]`.
- `head`, `worker`, `reader`: `codemode` only, with no `presets` list.
