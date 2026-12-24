# Fusiform served payloads, protocol 0.89.0

`cases.json` pins the Fusiform replies prefrontal must still decode after
Fusiform's store-only release, copied from the fusiform repository at commit
`c478bb11`:

- `crates/fusiform-module/fixtures/served-payloads.json` (full golden,
  SHA-256 `5a3891ad…acee`, 150 cases, protocol 0.89.0): the 16 changed cases,
  the added `catalog.status — previous models.dev database archived` case,
  the unchanged base `catalog.status` and `plan.prices — every curated row`
  cases as controls, and the removed
  `catalog.status — normalization findings` case taken from the previous
  golden (`9bff0999`) to prove the old shape still decodes.
- `crates/fusiform-module/fixtures/quality-grades-prefix-v1/local-two-entries.json`
  under the key `quality-grades-prefix-v1/local-two-entries.json`.

`SHA256SUMS` records the file's digest. Keys are sorted and the file is
re-indented. The evidence texts of 16 plan prices are shortened the way Model
Catalog now serves them (its commit `5a9c80c2`), and the `quote` texts of the
Gemini quota pools were rewritten without account observations. The `openai`
`pro_200` plan's `quota_value` holds invented example values rather than recorded
measurements; every other value and key is as recorded.

## What changed upstream

133 of the 150 golden cases are byte-identical to the previous golden.
The rest:

- Tool-written grades and marks on `catalog.get` rows now carry an `overrides`
  disclosure (6 changed `catalog.get` cases).
- `graded_by` / `marked_by` read `user` instead of `operator` (10 changed
  `quality.*` cases, plus the `local-two-entries.json` sample).
- The `catalog.status — normalization findings` case is gone:
  `normalization_findings` is removed from `catalog.status`, and a new
  optional `legacy_store_moved_to` field appears in the added status case.
- `plan.prices` with `at_ms` is answered everywhere instead of `bad_request`
  (no golden case carries `at_ms` arguments; prefrontal sends no
  `plan.prices` requests — routing, which reads prices, moved to Striatum).

## What prefrontal reads

- `catalog.get` rows: `crates/prefrontal-runners/src/fusiform_catalog.rs`
  (`get` decodes the envelope with `payload`, keeps only `catalog_version`,
  `resolved_at_ms` and `models`, and reads each row as an untyped `Value`
  through `entry` / `fact` / `rate` / `vision` / `variants`). The new
  top-level `overrides` array is dropped with the rest of the unkept fields.
- `catalog.status`: the same file reads only `status["catalog_version"]`.
  The removed `normalization_findings` was never read and the new
  `legacy_store_moved_to` is ignored.
- Nothing in this repository reads `normalization_findings`, branches on
  `graded_by == "operator"`, or decodes `quality.*` / `plan.prices` replies:
  `fusiform_call` has exactly one production caller (`fusiform_catalog.rs`),
  and the `plan.prices` reply in
  `crates/prefrontal-core-module/tests/support/routing/daemon_fixtures.rs`
  is re-served verbatim to the external routing module.

The compat test in `fusiform_catalog.rs` feeds every case in `cases.json`
through the real decoders (`get`, `payload`, and the status version read).
