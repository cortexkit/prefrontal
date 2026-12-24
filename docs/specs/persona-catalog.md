# Persona catalog

Status: shipped, except that a persona with `requires` can't be activated.

## Purpose
The persona catalog parses layered `PERSONA.md` bundles, renders module-owned prompt bytes with a typed context, activates immutable agent revisions, and pins role material to a dispatch unit. Material resolution and optional environment composition are module-owned. (`crates/prefrontal-base/src/persona/catalog/loader.rs`, `load_catalog_role`; `crates/prefrontal-base/src/persona/ops.rs`, `crates/prefrontal-ground/src/render/persona/mod.rs`)

## Vocabulary
Bundle: one role directory containing `PERSONA.md`; catalog bundles reject prompt sidecars and load declared fragments or skills into the template closure. (`crates/prefrontal-base/src/persona/catalog/loader.rs`)

Manifest: closed YAML frontmatter delimited by `---`, followed by the template body. Unknown top-level keys, aliases, duplicate keys, tags, and implicit non-string scalars are rejected. (`crates/prefrontal-base/src/persona/manifest.rs`)

Full manifest: the least-specific present layer; it must provide identity, lifecycle, routing, tools, and activation fields. Partial manifest: a higher layer whose omitted fields inherit. (`crates/prefrontal-base/src/persona/manifest.rs`)

Catalog tier: `registry`, `global`, `workspace`, `project`, or `agent`, ordered least to most specific. (`crates/prefrontal-base/src/persona/manifest.rs`, `crates/prefrontal-base/src/persona/catalog/loader.rs`)

Role source: a worker role comes from the installed catalog, or from the `role_base/` files in the program. Files on disk don't override it. (`crates/prefrontal-base/src/persona/role/roots.rs`, `select_role_layers`, `resolve_role_layers`)

Source revision: a SHA-256 identity over canonical source payload including layer digests, composed manifest, extensions, and resolved skill digests. (`crates/prefrontal-base/src/persona/revision/mod.rs`)

Context hash: SHA-256 over the canonical typed persona context. Agent material hash binds source revision, context hash, and rendered bytes; role cache identity additionally binds the derived contract hash. (`crates/prefrontal-base/src/persona/context/mod.rs`, `crates/prefrontal-base/src/persona/revision/mod.rs`, `crates/prefrontal-base/src/persona/ops.rs`)

Activation: one target kind, `agent` or `role`, and a non-empty allowlist of `{model_family, harness}` pairs. Either dimension may use the `any` wildcard. (`crates/prefrontal-base/src/persona/manifest.rs`, `crates/prefrontal-base/src/persona/ops.rs`)

Agent revision: immutable source and render rows selected by a mutable active pointer and recorded in activation history. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `persona_source_revision`, `persona_render_cache`, `persona_active_revision`)

Role pin: rendered bytes frozen for one `session:`, `call:`, `lane:`, or `campaign:` dispatch unit. (`crates/prefrontal-base/src/persona/role/pin/key.rs`, `crates/prefrontal-base/src/persona/ops.rs`)

Last good: a previously served complete role source snapshot that is re-rendered against the current context and contract before fallback serving. (`crates/prefrontal-base/src/persona/role/good/history.rs`)

Contract: module-derived role decoder text injected into persona-context/v2 under the closed `contract` field; callers cannot supply it. (`crates/prefrontal-base/src/persona/context/v2.rs`, `crates/prefrontal-base/src/persona/template/contract_context.rs`)

## Surfaces
- The management surface advertises `persona.render`, `persona.check`, and `persona.active_revision` as queries and `persona.flush` and `persona.rollback` as mutations. (`crates/prefrontal-base/src/persona/wire.rs` `advertised_operations`)
- Dispatch: the exact advertised list also drives `handles`; dispatch has an explicit arm for each operation and rejects unknown methods. (`crates/prefrontal-base/src/persona/wire.rs`)
- Main transport: supported persona management calls are intercepted before generic manager dispatch so the route-derived session becomes the authenticated actor. (`crates/prefrontal-core-module/src/main.rs`)
- Internal material resolution (`persona.material`) is not available on the management wire. Core supplies a context version, target, typed context, and one session/turn or invocation correlation. The resolver returns rendered bytes and their source, context, contract, and material hashes. (`crates/prefrontal-base/src/persona/wire.rs`, `crates/prefrontal-base/src/persona/ops.rs`)
- `persona.render`: accepts staged, source-revision, or activation selection and returns a rendering without moving a pointer. (`crates/prefrontal-base/src/persona/wire.rs`, `crates/prefrontal-base/src/persona/ops.rs`)
- `persona.check`: accepts an optional selector, authorizes it, discovers staged agent and role bundles, and emits per-role diagnostics without activating them. (`crates/prefrontal-base/src/persona/wire.rs`, `crates/prefrontal-base/src/persona/ops.rs`)
- `persona.flush`: accepts a selector, optional exact active fence, and reason; it expands durable targets, renders every declared context, then commits revisions, renders, pointers, and one activation event. (`crates/prefrontal-base/src/persona/wire.rs`, `crates/prefrontal-base/src/persona/ledger/mod.rs`)
- `persona.rollback`: accepts ordered targets, an activation or source revision, an exact active fence, and reason; it creates a new activation event rather than changing old history. (`crates/prefrontal-base/src/persona/wire.rs`, `crates/prefrontal-base/src/persona/ledger/mod.rs`)
- Manifest grammar: accepted top-level keys are `name`, `version`, `display_name`, `lifecycle`, `routing`, `tools`, `model_recommendations`, `skills`, `identity`, `fragments`, `activation`, `requires`, `extends`, `disabled_blocks`, and `release`. (`crates/prefrontal-base/src/persona/manifest.rs`)
- Manifest grammar: `name` matches the directory id, `version` is positive, `lifecycle` is `seat`, `hire` or `both`, and `routing` holds `iq` and `eq` from 0 to 100. (`crates/prefrontal-base/src/persona/manifest.rs`)
- Manifest grammar: identity source is only `registry`; fragment ids and tool ids are closed identifiers; `release` and requirement ranges parse as semver. (`crates/prefrontal-base/src/persona/manifest.rs`)
- Template engine: MiniJinja uses strict undefined behavior, no filesystem loader, a 100,000-step fuel budget, 4 MiB rendered ceiling, include depth 16, and include edge ceiling 32. (`crates/prefrontal-base/src/persona/template/mod.rs`)
- Reference check: static AST validation rejects unknown variable paths in unselected branches before rendering. (`crates/prefrontal-base/src/persona/template/mod.rs`)
- Tool catalog: the host permission response must have a version and unique identifiers with non-empty `effective_tools`; manifest identifiers expand to concrete tools in declared order. (`crates/prefrontal-base/src/persona/catalog/mod.rs`)
- Authorization: operators may use every target; agent-self may use its own agent target and role material; harness runtimes may fetch role material, unregistered-agent material, or the agent they host; ambiguous subjects fail closed. (`crates/prefrontal-base/src/persona/authz/mod.rs`)
- Campaign pin authorization: the caller session must be related to the campaign, except an agent-less internal harness request. (`crates/prefrontal-base/src/persona/authz/mod.rs`)
- Workspace prompt: a workspace with an operator-set root may carry `<root>/.cortexkit/WORKSPACE.md`. When core resolves material internally for an agent whose project belongs to that workspace, it appends the file as a section headed `# Workspace guidance` and wrapped in `<workspace-guidance>`. (`crates/prefrontal-base/src/persona/workspace_prompt.rs`, `crates/prefrontal-base/src/persona/ops.rs` `serve_workspace_prompt`)
- Workspace prompt grammar: the file must open with front matter whose only key is `audience`, a flow or block list drawn from the closed set `head` (agent material), `mason`, `sidekick` (`sidekick.*`), `athena` (`athena.*`), `spec` (`spec.*`, `mint.planner`), and `oneshot` (`comment.reviewer`, `wake.author`). The whole file is capped at 16 KiB. (`crates/prefrontal-base/src/persona/workspace_prompt.rs`)
- Workspace root authority: entorhinal's `resolve` reply field `workspaceRoot` and each enumerated workspace's `root` (string or null; a missing key decodes as null). Core keeps a project-to-root index refreshed from `enumerate` at most once a minute before a material serve, and updated by every `resolve`. A root is never derived from member project paths. (`crates/prefrontal-ground/src/projects_consumer.rs`, `crates/prefrontal-base/src/persona/workspace_prompt.rs` `refresh_index`)

## State
- Agent ledger tables are `persona_source_revision`, `persona_source_content`, `persona_render_cache`, `persona_active_revision`, `persona_activation_event`, `persona_activation_change`, and `persona_served_material`; revisions and renders are immutable content rows while `persona_active_revision` is the current pointer. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `persona_source_revision` stores the canonical payload and names its template bundle in `persona_source_content`; `persona_render_cache` is keyed by `(source_revision_hash, context_hash)`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Source payloads bind each layer's `source_kind` into the revision hash. Historical revisions are readable even if they lack provenance or were built from persona files bundled with Prefrontal. The ledger stores compiled templates and digests, not the original layer frontmatter. (`crates/prefrontal-base/src/persona/revision/mod.rs` `SourceLayerDigest`)
- `persona_served_material` has separate unique session/turn and target/invocation correlation indexes so replay returns the original serve. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `persona_served_material.workspace_digest` records the SHA-256 of the workspace prompt file an agent serve carried; NULL means no workspace section. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- `persona_assembly_record` stores material and suffix hashes with the same two correlation families and uniqueness guarantees. (`crates/prefrontal-core-store/migrations/000_baseline.sql`)
- Campaign role pins persist source, context, contract, digest, rendered bytes, canonical context, and captured source under `(campaign_id, role_id)`. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `campaign_role_pin`)
- Role good history is keyed by role, resolution scope, and source hash; `role_newest_good` identifies the newest served revision. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `role_good_revision`)
- Publication order is a durable autoincrement key so equal timestamps retain a deterministic newest-to-oldest order. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `role_good_revision`)

## Lifecycle
1. Staged filesystem resolution checks the registry, then global, workspace, project, and agent roots. Every present layer contributes to composition in that order. (`crates/prefrontal-base/src/persona/catalog/loader.rs`)
2. Role resolution validates the role id and takes the installed catalog role, or else the one in the program. (`crates/prefrontal-base/src/persona/role/roots.rs`)
3. The loader rejects oversized or forbidden source, parses frontmatter, folds manifests, composes templates, resolves referenced skills, and captures exact source bytes. (`crates/prefrontal-base/src/persona/catalog/loader.rs`)
4. `persona.check` validates static references and strict rendering for declared contexts; a `requires` declaration currently reports deferred preflight. (`crates/prefrontal-core-module/tests/it/persona_catalog_grammar/main.rs`, `crates/prefrontal-base/src/persona/ops.rs`)
5. `persona.flush` expands selected registered targets, skips missing project roots, refuses a catalog with `requires`, renders declared contexts, and commits each successful target set through the ledger transaction. (`crates/prefrontal-base/src/persona/ledger/mod.rs`)
6. Agent material first replays an existing correlation, then reads the revision associated with the applied plan, verifies runtime admissibility, obtains or populates the `(source_revision_hash, context_hash)` render cache, and records the serve. (`crates/prefrontal-base/src/persona/ops.rs` `render_agent_material`)
7. Role material first reuses a dispatch-unit pin. A fresh role resolves and renders the current composition; a failure walks last-good history unless it is an admissibility refusal. (`crates/prefrontal-base/src/persona/ops.rs`)
8. A fresh role response is pinned to session, lane, call, or campaign. A campaign pin is persisted and resumed with the current admissibility context. (`crates/prefrontal-base/src/persona/ops.rs`)
9. Successful fresh role serving publishes a good revision and trims only that role and resolution scope to three revisions; live pins keep their independent snapshots. (`crates/prefrontal-base/src/persona/ops.rs`, `crates/prefrontal-base/src/persona/role/retention.rs`)
10. After agent or role material is resolved, the served project is taken from the route's registered agent, else the worker task's repository project (`projectIdHint`) or its parent agent's project, else the context claim. Its workspace root's `WORKSPACE.md` is pinned by digest to the session (or invocation) at first serve; the section is appended for a listed audience, and the material hash is re-derived over the persona material hash and that digest. An agent serve stamps the digest on its `persona_served_material` row. (`crates/prefrontal-base/src/persona/ops.rs` `serve_workspace_prompt`, `crates/prefrontal-base/src/persona/workspace_prompt.rs` `pinned_document`)
11. When a material request carries delivery environment facts, the module freezes those facts and `context.env` per session, composes the environment suffix, and returns its hash plus a retention-state contract. Refusal and invalidation fence older generations; release removes session state. This state holds no material-byte outage cache. (`crates/prefrontal-ground/src/render/persona/mod.rs`)
12. On process restart, agent active pointers, revisions, renders, serve records, assembly records, campaign pins, and role good history reload from SQLite. Session, call, and lane pins are caller-held memory and are recreated by the owning dispatch lifecycle. Workspace prompt pins are memory too, so a session served after a restart reads the file again. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `crates/prefrontal-base/src/persona/role/pin/store.rs`)
13. Alfonso defaults to `@cortexkit/persona-swe-head` from the installed catalog. A runner applies its plan and selected persona revision together; boot does not activate a persona, and a pending selection does not override the stored applied revision. This also keeps pre-catalog SWE head plans runnable until their replacements apply. (`crates/prefrontal-core-module/src/agent_configuration/plan.rs`, `crates/prefrontal-base/src/persona/ledger/mod.rs` `applied_head_revision`)

## Invariants
- `persona_wake_examples_render_byte_for_byte` pins module-owned delivery composition and state. It covers the Rust composition path, not a host-side outage cache. (`crates/prefrontal-core-module/tests/it/render_persona_wake.rs`)
- Closed grammar rejects each malformed shape and preserves full-versus-partial tier folding. Tests: `six_new_manifest_keys_each_accept_and_reject_with_published_classes`, `legacy_closed_grammar_refusals_and_skill_shape_remain_intact`, and `full_partial_rule_and_five_layer_replace_fold_are_observable`. (`crates/prefrontal-core-module/tests/it/persona_catalog_grammar/main.rs`)
- Static unknown references and strict undefined are different failures. Tests: `static_pass_rejects_unknown_reference_in_unselected_branch` and `strict_undefined_is_distinct_from_static_reference_validation`. (`crates/prefrontal-core-module/tests/it/persona_catalog_grammar/main.rs`)
- The five staged filesystem roots have a fixed resolution order. (`crates/prefrontal-base/src/persona/catalog/loader.rs` `resolve_catalog_layers`)
- Activation `any` matches every model family and harness independently. Test: `any_wildcard_admits_every_family_and_harness_on_the_agent_arm`. (`crates/prefrontal-base/src/persona/ops.rs`)
- The supported wire operations are advertised, handled, and dispatched from one registry. Tests: `persona_ops_are_advertised_on_the_management_surface`, `persona_ops_are_accepted_by_runtime_handling`, and `persona_ops_reach_their_dispatch_arms`. (`crates/prefrontal-core-module/tests/it/persona_wire_contract.rs`, named tests)
- Retained assembly records expire after fourteen days. Test: `persona_assembly_record_expires_in_retention_after_fourteen_days`. (`crates/prefrontal-core-module/tests/it/persona_wire_contract.rs`)
- Dispatch-unit role pins survive source mutation and campaign restart according to ownership. Tests: `mid_spawn_pinning_and_mutation_proof`, `call_unit_pins_are_caller_held_and_store_inspection`, `lane_spawn_pins_caller_held_under_bg_task_id`, and `campaign_pin_retains_bytes_and_survives_eviction_and_restart`. (`crates/prefrontal-core-module/tests/role_pinning/main.rs`)
- The workspace prompt reaches only its named audiences, is absent without a rooted workspace, is refused by name without disturbing material, and is pinned per session. Tests: `workspace_prompt_reaches_only_the_audiences_it_names`, `no_rooted_workspace_means_no_workspace_section`, `refused_workspace_prompts_are_named_and_leave_material_intact`, and `workspace_prompt_is_pinned_per_session_at_first_serve`. (`crates/prefrontal-core-module/tests/role_pinning/workspace_prompt.rs`)
- Last-good history walks complete snapshots, re-renders each candidate, and protects live pins from retention. Tests: `good_rows_keyed_newest_good_pointer_restart_scope_isolation`, `history_walk_exercised_and_mutation`, `retention_bounded_by_module_constant_and_live_pin_protection`, and `stored_good_revision_rerendered_and_discarded_on_failure`. (`crates/prefrontal-core-module/tests/role_last_good/main.rs`)

## Failure modes and recovery
- Parse, reference, strict undefined, render, admissibility, unsupported requirement, unknown revision, and store errors are typed wire failures; the closed codes are defined in one module. (`crates/prefrontal-base/src/persona/wire.rs`)
- Malformed catalog source fails the complete role and does not silently fall through around that layer. (`crates/prefrontal-base/src/persona/catalog/loader.rs`)
- A catalog persona without an applied plan refuses `persona_not_ready`; an applied hash without a revision refuses `persona_unknown_revision`. (`crates/prefrontal-base/src/persona/ops.rs` `render_agent_material`)
- Role resolution falls through newest-to-oldest good revisions and finally embedded base; failure of the base closes with `persona_role_unresolved`. (`crates/prefrontal-base/src/persona/role/good/history.rs`)
- A workspace prompt without front matter, with an unknown key or audience, or over 16 KiB is refused with a `workspace_prompt_*` code, logged once per distinct refusal, and kept in a bounded refusal record; the agent receives its material without the section. A project the authority has not answered for yet (entorhinal down or slow) gets no section, and that absence is pinned like every other first-serve outcome, so a session that started without the section never gains it mid-session; new sessions pick it up once the authority answers. (`crates/prefrontal-base/src/persona/workspace_prompt.rs`)
- Flush pointer publication is atomic inside the store call; a store error reports resolved targets as rolled back. (`crates/prefrontal-base/src/persona/ledger/mod.rs`)

## Limits
- `persona.check` reports `preflight_deferred` for a persona with `requires`, and `persona.flush` refuses it with `persona_requires_unsupported`. (`crates/prefrontal-base/src/persona/ops.rs`, `crates/prefrontal-base/src/persona/ledger/mod.rs`)
- A global flush without a registered agent that uses a catalog persona succeeds and activates nothing. (`crates/prefrontal-base/src/persona/ledger/mod.rs`)
