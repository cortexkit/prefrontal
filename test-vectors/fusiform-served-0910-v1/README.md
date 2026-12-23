# Fusiform served payloads, protocol 0.91.0

`cases.json` holds every `catalog.get` and `catalog.status` case in
Fusiform's served golden that carries the new boolean fact
`capability.preserved_reasoning`, its `fact_overrides` disclosure row, or the
key in `served_facts`. They are copied with keys sorted and re-indented from
`crates/fusiform-module/fixtures/served-payloads.json` at fusiform commit
`851e5a93` (full golden SHA-256 `845d8d31…6153`): seven `catalog.get` cases
and three `catalog.status` cases. Prefrontal reads neither the fact nor the
disclosure, and the tests check every row decodes as it would without them.

The evidence sentences in `quote` and `notes` that described checks on a signed-in
account were rewritten as invented examples. No model name, field, price or shape
changed.
