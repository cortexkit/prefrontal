# Internal evidence pipeline

## Purpose

Athena's internal gather builds repository evidence for consults and specification campaigns. The module ingests a typed evidence intermediate representation (Evidence IR) and renders deterministic Markdown with provenance and explicit coverage limits. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`, `crates/prefrontal-core/src/evidence/types.rs`, `crates/prefrontal-core/src/evidence/render.rs`)

The model selects relevant locations and reports gaps, while the module reads snippet bytes, computes hashes and language, stamps the repository head, and renders provenance and extent. (`crates/prefrontal-campaign/src/gather_evidence/snippet.rs`, `stamp_resolved_snippet`; `crates/prefrontal-campaign/src/gather_evidence/runtime.rs`, `ingest_gather_final_output_with`; `crates/prefrontal-core/src/evidence/render.rs`, `render_package`)

## Terms

- **Evidence unit** is an ID plus a flattened typed payload, source tool and arguments, gathered Git head, and optional superseded IDs. (`crates/prefrontal-core/src/evidence/types.rs`)
- **Evidence draft** is model or tool input before the module assigns the ID and mechanically derives head, snippet hash, and language. (`crates/prefrontal-core/src/evidence/types.rs`)
- **Extent** is the renderer's explicit `COMPLETE`, `INCOMPLETE`, or `UNVERIFIED` statement for a snippet range. (`crates/prefrontal-core/src/evidence/render.rs`)
- **Degraded package** is a render where more than half of attempted snippet resolutions failed; it carries a warning and omits the ordinary trust footer. (`crates/prefrontal-core/src/evidence/render.rs`)

## State semantics

| Stage | Meaning |
|---|---|
| Admission | The consult driver skips gather when the executed plan does not request it, when gathering is complete, or when fallback marked it failed. Included files are checked against the panel package ceiling before a gather attempt is prepared. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`) |
| Route | The module selects an explore-class Broca route with workload `sidekick.gather` and consumer `prefrontal-core.athena.gather`. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`) |
| Exploration | The module obtains the evidence read root and the Agent Foundational Toolkit (AFT) read-tool catalog. It refuses an empty catalog rather than launching without repository tools. Spec gathers use their pinned role material. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`) |
| Final decode | The gather reply supplies pointers, not pasted code. Ingestion resolves snippet bytes and publishes accepted Evidence IR with the gather-completion marker. (`crates/prefrontal-campaign/src/gather_prompt.rs`, `crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/gather_evidence.rs`) |
| Render | Superseded units are removed and live units are sorted before rendering provenance, evidence sections, and coverage. (`crates/prefrontal-core/src/evidence/render.rs`, `render_package`) |
| Recovery | Failed or dead gather attempts may receive a rerouted successor while `attempt_n < 3`; otherwise the driver applies attempt fallback. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`) |

### Evidence IR

All unit fields serialize as camelCase and payload variants serialize under a snake-case `kind` tag. (`crates/prefrontal-core/src/evidence/types.rs`)

| Kind | Required meaning and fields |
|---|---|
| `snippet` | Repository path, language, inclusive start and end lines, SHA-256, text, optional total-line count and completeness, mechanical truncation flag, and omitted ranges. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `signature` | Symbol, symbol kind, path, inclusive range, container chain, and signature text. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `relation` | A `calls`, `imports`, `defines`, `reads`, or `writes` edge between path, symbol, and line endpoints plus resolution status. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `git_fact` | `commit`, `blame`, or `diffstat`, a Git ref, optional path and line range, and fact text. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `search_trace` | Query, `semantic`, `lexical`, or `regex` lane, hit count, kept IDs, and lane status. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `omission` | What is absent, one of `budget`, `empty_result`, `skipped_candidate`, or `depth_limit`, and explanatory detail. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `interpretation` | Request as understood plus the resolved scope list. (`crates/prefrontal-core/src/evidence/types.rs`) |


### Budgets

Athena gather defaults to 80 steps. The package ceiling comes from the models that will read it, not a public inline-output setting. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`, `crates/prefrontal-campaign/src/gather_prompt.rs`)

The module subtracts frozen includes, comparison evidence, and named-path evidence from that ceiling before preparing the gatherer. Its registry context retains the head, read root, allowed source tools, and remaining package budget. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`)

### Rendering and extent honesty

The renderer removes superseded IDs, sorts the live units, emits evidence-snapshot provenance, then renders interpretation, code, relations, Git facts, search traces, and a coverage manifest. (`crates/prefrontal-core/src/evidence/render.rs`)

A snippet is `COMPLETE` only when `complete == true`, it was not mechanically cut, it starts at line 1, and its end reaches a known positive total line count. (`crates/prefrontal-core/src/evidence/render.rs`)

A legacy snippet whose `complete` field is absent renders `UNVERIFIED`, while an explicit partial or mechanically cut snippet renders `INCOMPLETE`; known totals and unknown totals use distinct wording. (`crates/prefrontal-core/src/evidence/render.rs`)

Mechanical cuts add visible omitted-range markers, and a complete snippet adds an end-of-file marker rather than relying on a bare line range. (`crates/prefrontal-core/src/evidence/render.rs`)

If failed snippet reads exceed half of attempts, the package names the root and failed count, labels itself incomplete, warns that interpretation must be rechecked, and omits the ordinary footer. (`crates/prefrontal-core/src/evidence/render.rs`)

### Gather prompt

The active gatherer must use repository read tools, prefer `search`, then `outline`, then `zoom` or `read`, then callgraph, and use grep or glob only as fallback. (`crates/prefrontal-campaign/src/gather_prompt.rs`)

The final JSON reply contains `interpretation` and snippet pointers with ids, paths, and line ranges. Language and completeness are optional. Omissions, answers, and unanswered entries default to empty lists. The prompt's reply shape is derived from the decoder. (`crates/prefrontal-ground/src/gather/reply.rs`, `crates/prefrontal-campaign/src/gather_prompt.rs`)

An `empty_result` omission records absent evidence rather than fabricating a snippet. (`crates/prefrontal-core/src/evidence/types.rs`)

## Data model

| Schema or artifact | Purpose, fields, constraints, and custody |
|---|---|
| `EvidenceUnit` | In-memory and JSON IR with ID, payload, source, head, supersession, and optional campaign pack metadata. (`crates/prefrontal-core/src/evidence/types.rs`) |
| `evidence_staging` | Attempt-owned staging before accepted consult evidence is published. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `consult_evidence` | Durable consult sequence with source and gathered-head provenance. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |

## Tool and operation surface

Gather is a consult-driver phase, not an agent-facing gather tool. The model-facing attempt receives the AFT read-tool catalog and a module-derived reply contract. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`, `crates/prefrontal-campaign/src/gather_prompt.rs`)

## Failure behavior

- A pointed snippet outside the gather root, from an undeclared source tool, with the wrong head, or beyond input limits is refused before append. (`crates/prefrontal-campaign/src/gather_evidence/seams.rs`, `crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/gather_evidence.rs`)
- An unmeetable gather budget terminalizes the consult with `package_budget_unmeetable`. Failed or dead attempts follow the bounded successor/fallback path. (`crates/prefrontal-campaign/src/gather_evidence/runtime.rs`)

## Test evidence

- `unit_wire_uses_snake_case_kind_and_camel_case_fields` pins the Evidence IR wire spellings. (`crates/prefrontal-core/src/evidence/types.rs`)
- `consult_gather_final_json_publishes_atomically_and_replays_once` pins accepted Evidence IR publication and replay without a second append. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`)
- `pointed_single_oversize_line_is_truncated_once_with_marker` and `deterministic_snippet_reads_use_token_budget_with_a_hard_line_guard` pin mechanical clipping. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/gather_evidence.rs`)
- `snippet_cut_by_mechanical_limit_renders_marker_and_uncut_snippet_does_not`, `trailing_newline_full_file_snippet_renders_complete_extent`, and `legacy_snippet_without_completeness_renders_unverified_extent` pin extent language. (`crates/prefrontal-core/src/evidence/render.rs`)
- `degraded_render_names_failed_root_and_removes_trust_footer` pins degraded-package honesty. (`crates/prefrontal-core/src/evidence/render.rs`)
- `active_prompt_uses_single_json_contract_without_record_tool` and `consult_gather_prompt_shows_a_shape_the_decoder_accepts` pin the final pointer-object contract. `consult_gather_prompt_states_the_ceiling_it_is_rendered_with` pins the prompt's budget statement. (`crates/prefrontal-campaign/src/gather_prompt.rs`)
- `ingest_gather_final_output_merges_overlapping_snippets_into_one_unit` pins overlapping-range consolidation before render. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/gather_evidence.rs`)

## Operational notes

Consumers should treat `UNVERIFIED`, `INCOMPLETE`, `MIXED SNAPSHOT`, and `DEGRADED EVIDENCE PACKAGE` as explicit limits, not formatting noise. (`crates/prefrontal-core/src/evidence/render.rs`)
