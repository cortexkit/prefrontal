# Plexus tool.catalog presets

The compact `*.reply.json` files are Plexus handler-test fixtures. Catalog
replies depend on the advertised tool definitions, preset and params, not on
the caller's scope. The pretty copies under `live-capture-pretty/` match the
compact fixtures after JSON decoding, including `catalog_digest`. Compare
the decoded objects, not the two serializations.

| File | Arguments | Tools |
| --- | --- | --- |
| `no-preset.reply.json` | `{}` | none, plus `presets: ["head","worker","reader","flow"]` |
| `head.reply.json` | `{"preset":"head"}` | `web_search`, `code_search` |
| `worker.reply.json` | `{"preset":"worker"}` | `web_search`, `code_search` |
| `reader.reply.json` | `{"preset":"reader"}` | `code_search` |
| `flow.reply.json` | `{"preset":"flow"}` | `catalog`, `invoke`, `github`, `github_read`, `github_react`, `events_get`, `web_search`, `code_search` |
