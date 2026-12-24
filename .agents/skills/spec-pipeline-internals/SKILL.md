---
name: Spec pipeline internals
description: Where each spec campaign phase lives in the prefrontal code (intake, gather, fanout member prompt, aggregator merge prompt, emit_section, owner loop, mint, dispatch) with the builder and decoder names a mason needs before editing prompts or folds.
keywords: spec campaign, spec_aggregator_prompt, spec member prompt, emit_section, fanout, merge, fold, convergence, mint, refire, gather, evidence
---

# Spec pipeline internals

Read this before touching anything under `crates/prefrontal-campaign/src/spec/`.
The lifecycle an owner sees is in `docs/specs/spec-campaigns.md`; this one is the code map.

## Phases and where they live

| Phase | Code |
|---|---|
| Intake (byte cap, section grammar, roster-derived plan, draft snapshot) | `crates/prefrontal-campaign/src/spec/runtime/draft_validation.rs`; `crates/prefrontal-core/src/campaign/spec.rs` (section grammar, reply schemas, fold rules) |
| Gather (the session that collects repository evidence for the panel) | `crates/prefrontal-campaign/src/gather_evidence/runtime.rs`; spec role prompt in `crates/prefrontal-campaign/src/spec/gather/prompt_consts.rs`; the evidence data model and its renderer in `crates/prefrontal-core/src/evidence/` |
| Fanout (panel members review the draft) | seating in `crates/prefrontal-campaign/src/consult/runtime/seating.rs`; member messages in `crates/prefrontal-campaign/src/spec/runtime/rounds.rs`; reply contract in `crates/prefrontal-campaign/src/consult/reply_contracts.rs` |
| Merge (aggregator folds findings into the document) | `crates/prefrontal-campaign/src/spec/runtime/merge.rs`; `emit_section` declared in `crates/prefrontal-runners/src/persona/role/contract/spec.rs`; durable ledger `crates/prefrontal-core-store/src/spec_merge_emission.rs` |
| Convergence and owner loop | `crates/prefrontal-core/src/campaign/convergence.rs` (mechanical triggers); decisions in `crates/prefrontal-core-store/src/spec_decision.rs`; `crates/prefrontal-campaign/src/spec/runtime/owner_loop.rs` |
| Mint (slice plan, fence validation) | `crates/prefrontal-campaign/src/spec/runtime/mint.rs`; fence overlap gate scopes to in-repo citations |
| Dispatch | `crates/prefrontal-campaign/src/spec/runtime/dispatch.rs`; slices cut from the campaign integration ref |
| Refire | `crates/prefrontal-campaign/src/spec/runtime/refire.rs` (imports rulings file and owner answers, closes questions, supersedes the source campaign, one live successor) |

## Behavior to preserve

- The aggregator's messages are built by `spec_aggregator_prompt_messages` in `merge.rs`: a
  stable prefix, then the parts that change each round. Tests pin that order; change it only
  with them.
- Finding categories are the decoder's `SpecFindingCategory` list (six today); prompts
  that enumerate them must be pinned against the enum.
- A finding may carry the model's own `id`; carried findings are addressed by stored
  coordinates `r<round>#<index>`.
- Section ids are canonical `#`/`##` headings; `###` is body text.
- Do not default generation params to `{}` on any spec send.
- Every send freezes its bytes in `llm_attempt.send_payload_json`; re-render against those
  when a brief asks for a before/after (see `store-snapshot-reads`).
