# Model Runner's model tools: `role.describe` and `tool.catalog` with parameters

Recorded from the code of Model Runner 0.4.273 with all three tools served (`llm_classify`,
`llm_complete`, `llm_extract`), through the same function that answers a tool-provider route.
Synthetic caller, scope and accounts. Each entry holds `request` and either `answer` or `refusal`.

New since 0.4.272: the three `capabilities` in `role-describe`, the parameters `tools`,
`tools_missing` and `direct`, the `omitted` member, and `call_mode_unsupported` for a call the
model makes itself. `catalog-full` is the answer without parameters. The manifest also lists
`call-modes/v1` in `provides`.

`classify-with-guide.json` is one whole `tool.catalog` answer of Model Runner 0.4.281, the first
version whose model tools carry a guide (`capability_guides`).
