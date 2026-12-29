# Specification campaigns

## Purpose

A specification campaign takes a frozen Markdown draft through deterministic intake, repository evidence gathering, adversarial review rounds, owner decisions, a folded document, work-graph minting, slice dispatch, verification, and close. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-campaign/src/spec/commands.rs`, `crates/prefrontal-campaign/src/spec/runtime.rs`)

The implementation stores the exact admitted draft bytes and digest, so later phases do not reread a mutable source file as campaign authority. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `spec_draft_snapshot`)

## Terms

- **Draft grammar** is the closed top-level Markdown structure parsed into `intent`, `constraints`, `acceptance_sketch`, `non_goals`, and optional `open_questions`. (`crates/prefrontal-core/src/campaign/spec.rs`)
- **Fire** is the admission transaction plus its retained completion inputs; `committed` means the root rows exist but publication is incomplete, while `ready` means all required role pins are published. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `consult`, `crates/prefrontal-core-store/src/consult.rs`)
- **Role pin** is the immutable rendered persona material for `spec.gather`, `spec.member`, or `spec.aggregator`, captured before admission and keyed by campaign plus role. (`crates/prefrontal-campaign/src/campaign/role_pin_map.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `campaign_role_pin`)
- **Spec round** is one selected member panel plus one aggregator fold, findings, accepted sections, validation, and convergence assessment. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `spec_round`)
- **Owner loop** is the durable decision point that accepts `continue N`, `fold and mint as-is`, or `park for chair rulings`. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
- **Refire** creates a successor campaign from a terminal or owner-parked fold; **mint-only refire** regenerates one machine plan without panel rounds before the ordinary mint gates. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
- **Slice plan** is schema 1 with ordered slices carrying `id`, acceptance criteria, dependencies, and file fences, plus an optional declared count and shared serialized paths. (`crates/prefrontal-core/src/campaign/spec.rs`)

## State semantics

The campaign phase vocabulary includes `classify`, `gather`, `clarify`, `spec_rounds_pending`, `fanout`, `merge`, `synthesize`, `mint_pending`, `mint`, `dispatch`, `close`, and terminal `done`, `failed`, or `superseded`. (`crates/prefrontal-core/src/campaign/types.rs`)

| Stage | Durable meaning and next action |
|---|---|
| `classify` | Explicit spec requests receive a mechanically synthesized plan and no classify attempt; promotion validates the frozen draft and records `mechanical_spec_intake`. (`crates/prefrontal-campaign/src/consult/runtime.rs`) |
| `gather` | The spec evidence gatherer builds repository evidence under the frozen head before review seating. (`crates/prefrontal-campaign/src/gather_prompt.rs`, `crates/prefrontal-campaign/src/consult/runtime.rs`) |
| `clarify` | Current intake rejects any live `open_questions`; the phase may still host newly created owner asks or advance mechanically when there are none. (`crates/prefrontal-campaign/src/spec/runtime.rs`, `crates/prefrontal-campaign/src/spec/commands.rs`) |
| `spec_rounds_pending` | Round work waits for a legal next panel round or for an explicit deferral or owner decision. (`crates/prefrontal-campaign/src/spec/commands.rs`, `crates/prefrontal-core/src/campaign/types.rs`) |
| `fanout` | The selected member seats review the same frozen fold and evidence package in parallel. (`crates/prefrontal-campaign/src/consult/runtime.rs`, `crates/prefrontal-campaign/src/spec/commands.rs`) |
| `merge` | One pinned aggregator session emits replacement section bodies through `emit_section` and returns metadata, findings, assessment, and candidate slice plan. (`crates/prefrontal-core-module/src/spec/mod.rs`, `crates/prefrontal-campaign/src/spec/state.rs`) |
| `synthesize` | The module validates the fold and owner-loop assessment, records decisions, and either continues, parks, or prepares mint. (`crates/prefrontal-core/src/campaign/convergence.rs`, `crates/prefrontal-campaign/src/spec/runtime.rs`) |
| `mint_pending` and `mint` | Owner approval and plan presence are separated from the transaction that validates the plan, creates graph rows, and advances the campaign. (`crates/prefrontal-campaign/src/spec/runtime.rs`) |
| `dispatch` | Ready slices are claimed and launched; successful finalized deliveries settle slices and unblock their verification leaves. (`crates/prefrontal-campaign/src/spec/runtime.rs`, `crates/prefrontal-core-store/src/work_graph.rs`) |
| Completion | Verification leaves require explicit owner stamps. The final settlement or stamp closes the epic and its controller together once all campaign-owned leaves are done. See [spec campaign completion](../spec-campaign-completion.md). |

### Mechanical intake and draft gates

The parser treats each `##` heading as a top-level section, rejects duplicate known sections, ignores `###` subheadings as section boundaries, and records unknown top-level sections separately for validation. (`crates/prefrontal-core/src/campaign/spec.rs`)

An authored draft must be at least 400 bytes and at most 128 KiB, while a pipeline-generated refire body has a 96 KiB generated-content budget and still remains under the absolute 128 KiB ceiling. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

The strict fire gate requires all mandatory sections, rejects unknown headings, rejects every live `open_questions` item, checks referenced local paths, and records recommended-section absences as notes rather than inventing content. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

When the first non-blank line of `open_questions` is not a list item and starts with `None` or `N/A`, the section has no open questions. A list after that line is background, such as decisions already made, and the fire gate and refire leave it as written. (`crates/prefrontal-campaign/src/spec/runtime/open_questions.rs`)

### Campaign root

A campaign runs in exactly one root of the caller's project. The draft front matter may name it with `root: /absolute/path`; without the key the campaign runs in the caller's own directory, regardless of where the draft is stored. Pass `work spec` an absolute path to a draft in the caller's directory or any registered folder of the caller's project. Symlinks must resolve within an allowed folder.

A named root passes the same checks as `root` in `work run`: it must belong to the caller's project, be approved if the project requires approval, and still match the registered checkout. The refusal codes are `root_not_in_project`, `root_not_approved`, `project_identity_unavailable`, `root_identity_unverifiable`, and `root_replaced`. A relative or empty `root:` is a `draft_invalid` refusal. The admitted root is recorded as `{"root": ...}` in the consult's `resolved_scope_json`; `caller_directory` stays the caller's home directory. Work visibility, moving the consult between providers, and output files still use the caller's directory, while every repository read and write listed below uses the campaign root. The start reply names that root and the first 12 characters of the pinned evidence commit. (`crates/prefrontal-campaign/src/campaign/scaffolding.rs`, `admit_spec_campaign_root`; `crates/prefrontal-core/src/consult/types.rs`, `consult_repository_root`)

Everything that reads or writes the repository uses the campaign root: the parent-cleanliness check, `integration_ref` resolution at fire and at mint, the pinned evidence commit, the evidence checkout that gathers and aggregator read tools use, drift detection, the fence-citation gate and crate inventory at mint, the check for a new project, and the published folded spec (`.cortexkit/prefrontal/specs/<campaign>.md`, hydrated into each slice worktree). The project's folder can be a subfolder of its repository. Fences, briefs and the plan name files from the top of the checkout, as workers see them, and the folded spec is published there; launches and approvals keep the project's folder. Slice launches keep `directory` = caller directory and add `targetRoot` = campaign root when the two differ, so each slice is admitted again, cut from the root and carries its execution binding. Settlement uses the slice's recorded `repoRoot`, falls back to the campaign root, and refuses `execution_repository_mismatch` when a campaign with a named root has a slice delivered from another repository. A refire writes the source campaign's named root into the assembled draft as `root:` and is admitted again at its fire; the refire draft is still written under the refiring caller's directory. (`crates/prefrontal-campaign/src/spec/runtime.rs`, `crates/prefrontal-core-store/src/work_graph.rs`, `settlement_context_conn`)

### Integration branch

A campaign integrates on exactly one branch. Set `integration_ref: <branch>` in the draft when firing, or set/change it after firing with `work(action="integrate", id="ct_...", integration_ref="<branch>")`. The branch must already exist locally in the campaign root; commit SHAs, tags and revision expressions are refused because the integration point must move as slices land. When unset, the fire resolves the default branch and records it with the campaign: the local branch named by `origin/HEAD`, then `main` or `master`, then the checked-out branch for repositories using another name. It is checked and its tip pins the evidence just as for a named branch, so the panel reviews the code the slices start from; if another branch is checked out, the reply says so, and a spec that names paths only that branch has is refused. A stale default branch refuses nothing: the campaign starts from the local commit and the reply says why. A `validation_only` draft is never cut into slices and keeps reading HEAD.

Every settle must land there: the slice's `merged_ref` must be contained in the integration branch. A refusal names both refs and directs the owner to merge the slice's merged ref into the integration branch, or change the campaign integration branch. Changing the branch validates every already-settled slice and names any missing slices; it neither merges code nor changes the frozen evidence snapshot. Dependent slices are cut from the branch's current tip, with predecessor merged refs checked before dispatch; a missing predecessor is a hard refusal, not an overridable brief-drift warning.

`integrate` changes the existing campaign rather than using `spec` refire, which creates a successor lineage and reruns planning. This lets an owner repair a live graph without losing its settled slices. The next refire after an `integrate` gathers evidence from the integration branch's current tip, instead of keeping the source campaign's pinned commit; a refire with no `integrate` since the pin keeps it.

### A new project's first slice

In a project without source files the first slice lays the project out, so the other slices wait for it. The rule looks at the commit the slices start from, not at the project's folder: it applies while that commit has no source file and no build file anywhere in its tree, and it ends when the campaign's first slice has settled. `work show` names the slice the others wait for. (`crates/prefrontal-ground/src/worktree/new_project.rs`)

### Citations that can't be checked

A round's fold and the mint check every pinned citation. When the project registry doesn't answer, or a Git call runs over its time limit, that is no verdict about the citation: the campaign waits without a strike, a finished reply is kept and checked again instead of going back to its model, and `work show` names what it waits for and since when. (`crates/prefrontal-campaign/src/consult/runtime/citation_wait.rs`)

### Evidence includes

The pinned evidence commit holds only what git tracks. Files the campaign must read that are not committed there (reference copies of sibling repositories under a gitignored `.cortexkit/prefrontal/reference/`, notes, design inputs) are named in the draft front matter:

```yaml
evidence:
  include:
    - docs/README.md
    - docs/specs/spec-campaigns.md
# or, on one line: evidence: { include: [docs/README.md, docs/specs/spec-campaigns.md] }
```

`includes: [...]` is the older spelling of the same list; declaring both refuses. Paths are relative to the campaign root (the `root:` when named, the caller's directory otherwise); directories expand only to files tracked at HEAD, skipping binaries with a recorded `skipped (binary)` note. Explicitly named files may be untracked or ignored, and so may an explicitly named directory: a directory the pinned commit does not track at all (an ignored snapshot of another project, say) freezes every file under it from working-tree bytes, skipping binaries and symlinks with recorded notes and leaving out nested `.git` directories, under the same size limits. A directory the commit does track still expands to its tracked files only. The `evidence.include` setting selects files to freeze as campaign evidence: at fire each file is read, digested and frozen into the consult's include records and include evidence units, and written into the evidence checkout. The fire refuses before anything is recorded, naming the path, when a path does not exist (`evidence_path_unresolved`), climbs out with `..` (`draft_invalid`), resolves outside the root through a symlink (`evidence_include_outside_repo`), explicitly names a binary file (`evidence_include_binary`), when an include freezes no file at all, such as a directory that is empty or whose every file was skipped (`evidence_include_empty`), when the set exceeds 8 MiB (`evidence_include_too_large`, naming the set total and the limit), or when it cannot fit the largest pinned roster's package ceiling (`evidence_include_exceeds_budget`). A size refusal names only the ten largest files with their sizes and counts the rest; every file is listed in `evidence-refused-<digest>.md` in the caller's report directory (`.cortexkit/prefrontal/task-outputs/`), whose path ends the refusal.

When a campaign starts, the reply names up to ten included files skipped because they were binary or too large, with the reason for each and a count of the rest.

The frozen bytes are what every reader sees for the whole campaign: the initial gather and every targeted evidence re-gather read the evidence checkout, the aggregator's read tools are bound to that checkout, and review-panel seats (which have no tools) receive each frozen include in their evidence package. Editing the file on disk after the fire changes none of them. `work show` detail shows `evidence.include: N files, B bytes frozen` followed by the paths, with includeEntries counting raw include entries and includedFiles counting normalized frozen files. Past the first 20 paths, the line naming the hidden count also names `consult-<id>.evidence-manifest.md` in the consult's report directory, which lists every frozen include with its bytes, sha256 and source (`HEAD (pinned commit)`, `working tree`, or `ignored or untracked (working tree)`).

A refire inherits the list its source's fired draft declared (read from the stored draft snapshot) and writes it into the assembled draft, where the refire's fire validates and freezes it again from disk. `evidence:` (or `includes:`) in refire rulings front matter adds its entries to the inherited evidence list: inherited entries keep their frozen bytes, new ones are read from disk, and an entry already on the list is listed once. `evidence: { replace: true, include: [...] }` replaces the inherited list instead, re-reading every listed file that is still on disk, and `replace: true` with `include: []` clears it. The allowed keys are listed below. The ruling text below the front matter is recorded as usual; a rulings file holding only front matter records no ruling. Any other front-matter key in a rulings file refuses the refire.

The refire reply carries `evidenceInForce`, a module-produced line naming the list the new campaign runs on and its source ("evidence: inherited from ct_... (29 evidence.include entries; ...)", "evidence: inherited from ct_... plus rulings front matter (<path>) ..." for an addition, or "evidence: replacement from rulings front matter (<path>) ..." for `replace: true`), plus includeEntries and includedFiles; `work show` for the new campaign shows the same source on its `evidence.include:` line, so an inherited list that no longer fits is visible before any round runs.

A refire of a source that gathered keeps the source's pinned commit and the source's frozen bytes for every inherited include it still names; newly named paths are frozen from disk at the refire. The byte limit and the package-ceiling check run on that combined set. A refire that runs panel rounds does not copy the source's gathered package: its own gather runs in its own evidence checkout, which holds every frozen include, so newly added files are in scope for the first gather. A mint-only refire runs no gather; it copies the source's package only into a refire with no evidence units of its own, so a mint-only refire that carries any include (inherited or new) currently gets only its include units, not the source's gathered package.

An include may select 1-based, inclusive line ranges with a `:start-end` suffix: `"src/large.rs:10-40"` and `"src/large.rs:200-260"`. Ranges on the same file become one attachment, sorted and coalesced when overlapping or adjacent, with original line numbers and omission markers. Endpoints past EOF are clamped with a recorded note; directories cannot have ranges. A whole-file include wins over ranges for that file, with a note. Absolute paths to admitted registered-sibling files support the same syntax. Clean files freeze from HEAD with their blob ID; dirty, ignored or untracked files freeze from working-tree bytes. Records retain the selected ranges, total line count, provenance and excerpt digest. `work show` names the ranges and provenance; panel and gather packages explicitly identify excerpts so unattached lines are not mistaken for absent code. Refires retain frozen ranges; a replacement list that selects different ranges freezes a new excerpt.

Sizing: frozen includes go to every seat, estimated at one token per 3 bytes. For ranged includes, the size and binary checks apply to the excerpt, not the whole file. A seat's package ceiling is `(context window - output tokens - 16,000) / 2`, and the panel's is its smallest seat's; an unknown seat counts as a 128,000-token window with a 32,000-token output, giving 40,000 tokens (about 120 KB of includes). With a pinned roster (`roster`/`roster_by_class`), the fire or refire reply refuses an over-ceiling set. When the panel roster is selected automatically (`n_pick`, the default), the consult is recorded and then refused as `named_files_exceed_panel_context` when its gather starts, against the members routing would seat, before the gatherer or any seat is sent anything. Spec requests select the spec workflow without asking a model to classify the request, so an oversized evidence set is refused before any model call.

#### Pinned sibling citations for slice workers

To give a slice worker a sibling contract at a particular commit, attach the commit to the paths in a draft section (not in a fenced code block or the front-matter include list). A lead-in that ends with a colon pins the paths after it on that line and the list items directly below it:

    Pinned at prefrontal commit <COMMIT>:
    - `docs/contracts/fleet-two-call.md`
    - `test-vectors/fleet-two-call-v3/`

Replace `<COMMIT>` with a real commit ID from the named repository.

Four forms pin a path:

- **Standalone line:** `REPO at FULL_SHA: PATH`, without backticks. Use a full commit ID and a repository-relative path; a trailing `/` includes the directory's files.
- **Lead-in:** `at [REPO] commit COMMIT:` ending in a colon, as above.
- **Right after the path:** "`` `PATH` at [REPO] commit COMMIT ``", "`` `PATH` at COMMIT ``" or "`` `PATH` at REPO@COMMIT ``". Only whitespace may come between the path and `at`, and a Markdown line wrap there is allowed.
- **One span:** `` `REPO@COMMIT:PATH` ``.

Nothing else pins a path. A commit named elsewhere in prose ("as of COMMIT", "the routes at COMMIT:", a hash on its own) pins nothing, and a path that no revision is attached to is not a citation. Except on a standalone line, a path is a backticked span with no spaces that contains `/` or ends in a recognized file extension; a dotted identifier such as `route.select` is not a path. A trailing `/` names a directory; globs and `PATH:START-END` excerpts are also supported. Never use an absolute file path or `..` in a path. A SHA256SUMS digest is not a Git commit ID.

`REPO` is a registered project name, a registered root's basename, or its exact absolute root path; leave it out to mean the campaign's own repository. A word names a repository only if it is the campaign's root or a registered sibling, so prose before `commit` never invents one. A named root must be explicitly registered in the campaign's workspace, and a slice worker must be allowed to read it, the same check a launch applies to any root other than the campaign's own. A subdirectory of that root, an unregistered root, or an ambiguous name refuses with its name in the slice's manifest; core never falls back to the campaign repository for a named sibling. `COMMIT` is a full hexadecimal commit ID or an unambiguous abbreviation (at least seven digits); a branch, `HEAD`, tag name or revision expression is refused as an unpinned ref. Prefer the full commit ID. An unresolved pin rejects the proposed review-round document and asks the aggregator to reword it. If such a pin survives to graph creation, no slices are created; the refusal names the citation and why.

Fire and refire warn about standalone pins in the draft that cannot be frozen. The reviewed sections are checked again before mint; a standalone pin that would exceed the per-slice evidence cap is unresolved rather than partially frozen. Before launch, core reads the cited commit's Git objects, never the sibling working tree, and freezes read-only copies under `.cortexkit/prefrontal/evidence/slice/` in the worker checkout. Its `manifest.json` records `sourceRoot`, the resolved commit in `revision`, the source `path`, and the copy's `sha256`; `contextPath` locates the copy. `unresolved` names refusals and unavailable paths. Workers read these local copies, not a foreign checkout. This slice hydration supplements the campaign's already-frozen `evidence.include` pack; it does not change the front-matter include grammar or retroactively add evidence to panel reviews.

### Owner decision before mint

Set `mint: owner` in a draft or in the first front-matter block of `work(action="spec", id="ct_...", prompt="---\nrounds: 1\nmint: owner\n---\n<rulings>")` to inspect the corrected fold before any slices are minted or dispatched. The closed values are `auto` (the default) and `owner`; an unknown value refuses by name. The campaign persists the policy with its folded document, and later refires inherit it unless their front matter overrides it. `work show` and the refire reply show `mint: owner decides`.

A clean `FOLD_AND_MINT` with `mint: owner` opens the existing owner-loop ask rather than minting. The options remain “continue 1 more rounds”, “fold and mint as-is”, and “park for chair rulings”. Its report contains the corrected fold, the machine candidate plan including every slice's named `file_fence`, and the resolved `integration_ref` with its commit SHA. Only an explicit fold-and-mint answer on this campaign authorizes mint; silence, continuing, an ancestor's answer, and the fire record of a zero-round (`rounds: 0`) refire do not. Zero-round generation, chair-ruling application, recovered Synthesize/MintPending/Mint states, and direct/reconcile store mint calls all obey this policy. Continuing a zero-round candidate starts one real review round with a separate later mint decision.

### Fire chain

1. The module hashes the effective configuration and constructs fire identity from the draft digest, roster, selection mode, panel context, exclusions, available models, subscriptions, evidence controls, prose, panel override, refire mode, and lineage fields. (`crates/prefrontal-campaign/src/campaign/scaffolding.rs`)
2. It captures all three role pins before the database transaction and retains their exact records in `fire_completion_json`. (`crates/prefrontal-campaign/src/campaign/role_pin_map.rs`, `crates/prefrontal-campaign/src/campaign/scaffolding.rs`)
3. `create_consult_fire` uses an immediate transaction, adopts an identical live fire, and rejects a same-draft live row whose fire identity differs. (`crates/prefrontal-core-store/src/consult.rs`)
4. A new fire is persisted as `committed`; publication writes the captured pin records, verifies first-writer identity, and changes the row to `ready` only when all three required pins exist. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `consult`, `crates/prefrontal-campaign/src/campaign/role_pin_map.rs`, `crates/prefrontal-core-store/src/consult.rs`)
5. Boot recovery reads only retained completion JSON to finish publication; unrecoverable completion inputs trigger compensation and a parent correction notice. (`crates/prefrontal-campaign/src/campaign/scaffolding.rs`, `crates/prefrontal-core-store/src/consult.rs`)

`quarantine_incomplete_spec_fire` protects against a running spec fire that was admitted without its three required role pins: it sets the row back to `committed` with `{"legacy_incomplete":true}`, so the campaign can't dispatch. (`crates/prefrontal-core-store/src/consult.rs`)

### Round member and aggregator contracts

The member system role requires an independent, adversarial review of the frozen draft and evidence, and the reply contract is a typed finding set rather than an edited document. (`crates/prefrontal-campaign/src/spec/campaign/prompt_consts.rs`, `crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/spec.rs`)

The aggregator receives the current fold, rulings, member replies, convergence instructions, and a machine slice-plan obligation; the stable role prompt and per-round user material are built separately. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

`emit_section` accepts only an authorized skeleton-selected section name and a non-empty complete body, uses a per-attempt tool budget, rejects duplicate or unauthorized emissions, and requires every authorized section before finalization. (`crates/prefrontal-core-module/src/spec/mod.rs`, `crates/prefrontal-campaign/src/spec/state.rs`)

Emissions are durable by attempt and tool-call ID with a unique sequence, so a process restart can reconstruct the accepted section body set. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `spec_merge_emission`)

Broca currently receives one prompt string for spec merge, so Anthropic merge gets a cache key but no explicit prefix marker until the wire can separate invariant and volatile content blocks. (`crates/prefrontal-campaign/src/consult/runtime.rs`)

### Convergence and owner decisions

The aggregator assessment carries a claimed historical trajectory, novelty rate, optional chair-supplied finding IDs, a `CONTINUE`, `FOLD_AND_MINT`, or `ESCALATE` verdict, optional continuation count, and a prose read. (`crates/prefrontal-core/src/campaign/convergence.rs`)

The durable round ledger, not the model claim, is authoritative for trajectory and chair-supply provenance; invalid lengths, divergent counts, unknown chair-supply IDs, out-of-range novelty, and unsafe fold verdicts cause a reask. (`crates/prefrontal-core/src/campaign/convergence.rs`)

Mechanical escalation has ordered triggers: an aggregator escalation verdict, chair-supplied majority, then two consecutive rises in blocking-cluster trajectory. (`crates/prefrontal-core/src/campaign/convergence.rs`)

Assessments and effective verdicts are append-only `spec_decision` rows, and the store derives a content edition that makes a retried identical decision converge instead of appending a duplicate. (`crates/prefrontal-core-store/src/spec_decision.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`)

At an escalation park the owner can continue the offered number of rounds, fold and mint with unresolved clusters named, or stay parked; an expired veto-window ask is coerced to park rather than silently continuing. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

### Refire, rulings, and mint-only

A refire traverses the predecessor lineage, preserves recorded owner answers and supplied rulings, and rejects a lineage cycle or missing ancestor. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

Supplied ruling files and legacy ruling sections become durable `supplied_ruling` decisions; repeated identical imports are deduplicated, and a newly supplied file is projected after older lineage answers so the newest explicit ruling wins. Pass `prompt_file` an absolute path within the caller's directory or any registered folder of the caller's project. Symlinks are checked at their destination. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

An owner-loop answer equal to an offered option records the decision but no ruling. Only owner-authored text beyond the option label can become ruling text; the park option's owner-fired resumption instructions are not normative authority and are not imported on refire.

Ruling application is fail-closed in both rounds and `mint_only` refires. An application error, missing-section or shrink refusal, emission-postcondition refusal, or fold-budget overflow parks the campaign behind a blocking owner ask **before panel fanout or mint-only generation**. The ask and `owner-loop-round-0.md` name the failed guard/error and the rulings in the failed application; `work show` reports application failure and the parked state. No partial application is committed and no review round is spent on the rejected draft. Resume by supplying corrected rulings and refiring; silence does not release the failed successor.

For recovery asks that direct the owner to refire (rejected or absent slice plans, failed ruling application, exhausted merge, missing finding detail, and integration-ref repair), `work(action="prompt", id="ct_…", prompt="<rulings>")` starts the refire itself with the exact answer as chair rulings and zero review rounds. Its reply names the new campaign and the launch receipt, just like `work spec`. Bare `keep parked` only records that decision. A bare refire option without ruling text is refused with a request for the rulings themselves. If mint-only cannot repair that park (for example missing finding detail requires review), or another successor is already live, the answer is refused with the reason and the ask remains open. Seating and ordinary owner-loop choices still use their existing decision flows; choosing a refire option with ruling text uses the same refire path.

A model's `not applied: <reason>` disposition is accepted as **applied with disposition `unchanged`** only when the owner ruling demands no section change. Its reason is preserved in the application ledger and `ruling-application.md`, and other rulings still apply before review proceeds. Demand is decided from the owner ruling, never the model's explanation: a `replace-section` fence, a backticked section key, or a whole-word section name (case-insensitive, with underscore/space/hyphen spellings) keeps refusal fail-closed. Names include every section in the fold and `intent`, `constraints`, `acceptance_sketch`, `non_goals`, and `open_questions`. Even a passing mention of one of these names fails closed. A process-only ruling such as “One review round checks the five round-1 changes against C1” need not change section text.

Refire rulings front matter accepts `evidence` (or `includes`, with an optional `replace: true`), `mint`, `withdraw`, `integration_ref`, `rounds` (`0` skips review), `read_only` (an empty list clears it), `fence_units`, `model`, `iq` and `eq`. `fence_units` (1-32, default 4) sets how many crates, packages or top-level trees one slice's file fence may span; set it in the draft or a refire when the owner wants fewer, broader slices, for example a move across many crates. Refires keep the stored value unless their front matter sets a new one. To withdraw inherited authority, list the ruling IDs inline in brackets, as in the example below; a withdrawal-only file is valid:

```yaml
---
withdraw: [C3, R17]
---
```

Unknown IDs refuse by name before any successor starts or new rulings are recorded. Withdrawals are append-only owner overrides in the decision ledger, with actor and timestamp; the old ruling remains available for audit. Withdrawn IDs are excluded from this and later ruling projections and application prompts, including when an old file repeats the ID. `work show` displays each withdrawn ID, owner, time, and source campaign. Withdrawal does not reverse edits already present in the fold: supply a new ruling with a new ID to change that text or restore authority.

To edit an existing section without a model pass, use a `replace-section` or `append-section` JSON fence:

````markdown
#### R26. Replace section `constraints` verbatim

```replace-section
{"section":"constraints","text":"The complete replacement body.\nKeep every intended clause here.\n"}
```
````

Both fences take `{section, text}`: `section` is the canonical section key and `text` is a JSON string. `replace-section` resets the whole body; `append-section` adds the decoded text after a blank line (`\n\n`). Fenced edits preserve the inserted text except that directory citations written as `dir/**` become `dir/`. This also applies to the `new` text of a `replace-span` fence; the `old` text still matches the source exactly. The ledger keeps the original ruling. Edits run in ruling order: replacement resets earlier appends, and later appends add to the replacement. These sections are protected from aggregator writes and need no emitted body from it; its missing-or-unchanged body check applies only to ordinary rulings. Replacement bypasses the shrink guard; the fold size ceiling still applies. Mixed mechanical and ordinary rulings commit together only if the ordinary pass succeeds.

Plain rulings starting exactly `Add to <section>:` or `Append to <section>:` do the same append, after an optional ruling ID such as `R27.`. Separate unnumbered append rulings with a blank line. The section must be a canonical key (lowercase letters, digits and underscores). One optional space after `:` is a separator; the remainder is the text. This is a fixed, case-sensitive prefix grammar, not prose interpretation. Every other prose ruling still goes to the aggregator. Unknown or protected append targets refuse as `append_section_target`, naming the section. Malformed fences and over-budget folds also refuse. If the aggregator promises a section change but emits no changed body, the refusal names the section and ruling heading and suggests either mechanical fence.

Plain rulings starting exactly `Replace in <section>:` replace one passage without a model pass: ``Replace in <section>: `old text` with `new text` `` (after an optional ruling ID such as `R28.`; separate unnumbered replacement rulings with a blank line). Core substitutes `new text` for `old text` in the section body itself, in ruling order with the other mechanical edits. The span must occur exactly once in the current body; when it occurs more than once, name which one with ``Replace in <section> (occurrence N): `old text` with `new text` `` (1-based). Zero or ambiguous occurrences refuse as `replace_section_occurrence`, naming the count, as do unknown or protected sections (`replace_section_target`). Replacement bypasses the shrink guard; the fold size ceiling still applies.

To replace the stored sections from an edited draft, use `work(action="spec", id="ct_…", draft="/absolute/path/to/edited.md", prompt="---\nrounds: 0\n---\n")`. The draft may be in the caller's directory or any registered folder of the caller's project. It must include every stored section except the generated chair-rulings projection, as well as the usual required draft sections. Missing sections are refused by name before any successor starts. Every section body, from the end of its heading line to the next section boundary (or end of file), replaces the stored body verbatim, including blank lines, trailing spaces and line endings. These replacements are recorded as mechanical `replace-section` rulings: no model paraphrase or shrink guard applies to them. The existing chair-rulings ledger carries over; optional prompt rulings and front matter still work. Omit `rounds: 0` to run review rounds after replacing the sections. A draft without `id` remains a fresh fire, not a refire.

Only one live successor may refire a source campaign, with a store transaction enforcing the same rule as the command precheck. (`crates/prefrontal-campaign/src/spec/runtime.rs`, `crates/prefrontal-core-store/src/campaign.rs`)

`rounds: 0` regenerates a slice plan without panel review from the stored fold plus the refire's chair rulings. For a failed campaign (including panel exhaustion), the explicit refire is the owner's fold-and-mint decision, authorizing slice planning and minting from that corrected spec: the successor records the source campaign, firing session and durable fire time. No prior owner-loop answer is needed. Settled validation-only campaigns also permit this explicit mint decision; other parked sources still need a compatible owner decision or citation park. The inherited `mint: owner` policy still holds the candidate plan for a separate owner answer before dispatch.

Mint-only requires a nonempty folded document, no pending source attempts, and a frozen aggregator route in the fold lineage; it inherits that route and token ceiling up to 128,000 output tokens. An empty fold refuses as `spec_refire_requires_folded_spec` and names `work(action="spec", draft="<absolute path to the draft>")`: repair or write a structured draft and fire it fresh, without this campaign ID. A missing aggregator route instead names a one-round refire to select one. (`crates/prefrontal-campaign/src/spec/runtime/refire.rs`, `spec_runtime_spec_refire_command_seam`; `crates/prefrontal-campaign/src/spec/runtime/mint.rs`, `spec_mint_only_source_authorized`, `spec_mint_only_source_route`)

### Mint, fences, dispatch, rearm, and settlement

The mint validator rejects a non-schema-1 or empty plan, cap excesses, duplicate or empty IDs, unusable acceptance criteria, unknown or forward dependencies, unsafe fence overlap, arity mismatch, and shared fences without an integration reference. On a campaign with an `integration_ref`, repeated fence strings are admitted when every owner is transitively ordered by explicit dependencies on earlier slices, even without `shared_serialized_paths`. Explicit shared-path declarations remain supported; mint supplies launch dependencies for their overlapping owners. A pin alone does not admit undeclared, unordered siblings. (`crates/prefrontal-core/src/campaign/spec.rs`, `validate_slice_plan_with_execution`; `crates/prefrontal-campaign/src/spec/runtime/mint.rs`, `spec_runtime_spec_drive_mint_seam`)

Normal aggregation, mint-only refires, and missing/rejected-plan re-asks all show the authoritative campaign integration pin, even though folded sections omit draft front matter. Their shared prompt contract requires preserving chair-ruled slice groupings and order: separate commits inside one slice do not replace separate slices. Composition expressed in prose is a planner instruction, not a mechanically parsed composition constraint. (`crates/prefrontal-campaign/src/spec/runtime/refire.rs`, `spec_slice_plan_execution_and_composition_prompt`)

The validator also compares checkable fence prefixes to the frozen document and reports nearby path-like tokens, while mint has an additional repository overlap refusal before graph creation. (`crates/prefrontal-core/src/campaign/spec.rs`, `crates/prefrontal-campaign/src/spec/runtime.rs`)

The draft front-matter key `append_only_files: [mutations.toml, …]` lists repository-relative files every slice may edit only by appending rows (absolute paths, `..` components and globs are refused); when mint creates slice work items, it adds each file to every slice's allowed file list without making slices wait for one another. Each brief says "append rows only; don't reorder or rewrite existing rows," and a repository can avoid even trivial end-of-file conflicts with a `.gitattributes` line `<path> merge=union`.

#### Read-only context

A spec often cites existing code only to name an API the new code calls. Mint's fence-citation guard counts every in-repository citation as a claim some slice should fence, so a plan that fences existing code elsewhere and cites three or more unfenced files is refused with `fence_citation_refused`. A plan that creates a new directory is not refused this way, even if it also edits existing files such as the lockfile. Rulings do not help here, because mint ignores ruling sections when collecting citations. Instead, list the cited code in the draft front matter:

```yaml
---
title: Phone app reads
integration_ref: main
read_only: [crates/prefrontal-core/, docs/contracts/fleet-two-call.md]
---
```

Each entry is a repository-relative file or a directory written with a trailing `/`. Absolute paths, `.` or `..` components, backslashes and glob characters refuse the draft. At fire, each path must exist at the commit `integration_ref` resolves to; without an `integration_ref`, it must exist in the campaign root's working tree. A `dir/` entry must be a directory. At mint, citations under a `read_only` path are set aside like out-of-repository provenance, and a refusal lists them as `read-only context set aside=[...]`. A slice whose `file_fence` overlaps a `read_only` path is refused with `read_only_fence_refused`; this includes a fence on an enclosing directory or a glob above it. Read-only code therefore cannot be edited by any slice. The list is stored with the folded document and carried into every refire. A refire changes it through `read_only:` in the rulings file or in the `work spec` prompt front matter. (`crates/prefrontal-campaign/src/spec/runtime/mint.rs`, `mint_fence_citation_overlap_refusal_with_read_only`, `spec_read_only_paths_missing`)

The same citation scan runs earlier, without a slice plan, so no directory carries a fence yet. A draft fired fresh is refused as `draft_invalid` when it cites a wildcard such as `src/**`, instead of paying for review rounds only to park mint on `fence_citation_refused`. A refire is refused as `spec_refire_rulings_invalid` before its successor is recorded or any model is called when its supplied rulings cite a wildcard, including a ruling that explains the wildcard it stands for: name the replacement file alone. Either way the refusal names the wildcard; drop it from the text or list the directory it stands for in `read_only:` and cite nothing wildcard-shaped. (`crates/prefrontal-campaign/src/spec/runtime/draft_validation.rs`, `spec_fire_citation_refusal`, `spec_refire_rulings_citation_refusal`)

Mint maps slice dependencies to earlier ordinals, serializes shared-path slices with predecessor edges, derives effective rigor, and commits graph creation with the campaign phase fence in one store operation. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

Rearm is limited to campaign slices whose strike-cancelled attempt era can be superseded, preserves old intent rows for forensics, and resets the active ordinal to one. (`crates/prefrontal-core-module/src/dispatch.rs`, `crates/prefrontal-core-store/migrations/000_baseline.sql`, `work_rearm_saga`, `work_dispatch_intent`)

`settle_dispatch_accept` requires a finalized completed task, rejects discarded or rejected evaluations and superseded dispatch eras, marks the implementation slice done, opens its verifier leaf, settles the dispatch intent, and returns the campaign ID for another drive. (`crates/prefrontal-core-store/src/work_graph.rs`, `crates/prefrontal-campaign/src/spec/runtime.rs`)

### Slice model pins

A draft's front matter may set `model` (`provider/model` or `provider/model:variant`) and integer `iq` and `eq` (0–100). They become every implementation slice's routing demand at mint, so slice 1 carries them from its first dispatch. With `model` set, routing admits only that model or refuses, as a pinned `work run` does. An edited refire draft or refire rulings front matter overrides only the fields it sets; the others carry over. The owner can override these fields for a cancelled or failed slice's next dispatch with `work(action="run", id="<slice>", model="<pin>")`; a live slice keeps its model.

## Data model

| Schema object | Purpose, important columns, constraints, indexes, and migration |
|---|---|
| `consult` and `campaign` | The consult owns caller, lifecycle, and evidence identity; the campaign owns spec path and digest, rigor, clarify counters, round cap and count, folded document, slice plan, holding reason, lineage, and integration ref. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `spec_draft_snapshot` | One immutable draft path, 64-character digest, byte blob, and creation time per consult, with cascading deletion. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `campaign_role_pin` | One immutable pin per campaign and role with persona kind, source revision, tier, context and contract hashes, rendered digest, bytes, and timestamp. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `spec_round` | One row per campaign and non-negative round with finding counts, findings, accepted sections, validation, aggregator JSON, and an index on campaign plus round. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `spec_decision` | Ordered append-only assessment, verdict, override, owner-answer, and later supplied-ruling records, with JSON trajectory and chair-supply fields plus latest-kind index. (`crates/prefrontal-core-store/migrations/000_baseline.sql`, `crates/prefrontal-core-store/src/spec_decision.rs`) |
| `spec_merge_emission` | Durable section bodies keyed by attempt and tool-call ID with a unique sequence and an attempt-sequence index. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `work_items`, `work_item_deps`, and `work_item_executions` | Minted epic, implementation slices, verifier leaves, dependency edges, and background execution links; primary, status, parent, dependency, and execution indexes support graph queries. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |
| `work_rearm_saga` | Idempotent record of one rearm response with item, revision, superseded attempt count, cleared failure bit, next ordinal, timestamps, and the restored item IDs. (`crates/prefrontal-core-store/migrations/000_baseline.sql`) |

## Tool and operation surface

`athena.cancel` records cancellation through the spec publication path. (`crates/prefrontal-core-module/src/main.rs`, `crates/prefrontal-campaign/src/spec/runtime.rs`)

### Agent-facing tools

The public work tool fires a draft with `work(action="spec", draft="/absolute/draft.md")` and refires a campaign with `work(action="spec", id="ct_...", prompt="<rulings>")`. Refire prompt front matter `rounds: 0` selects the zero-panel regeneration path. Lifecycle actions expose run, prompt, wait, cancel, show, list, settle, reject, discard, restamp, stamp, and integrate; only the owner re-arms an owner-cancelled, strike-cancelled or infrastructure-failed slice by `id`, optionally overriding `model`, `iq` or `eq`, and a restored cancellation cascade keeps its original dependencies. A cancelled slice completed outside the graph can instead be settled by the owner with `merged_ref` and notes; optional `replaced_by` verifies the named work item's captured delivery, otherwise the record explicitly states owner attestation without a captured delivery. (`crates/prefrontal-core-module/src/work_tool_runtime/review.rs`, `spec`, `settle`; `crates/prefrontal-core-module/src/work_tool_runtime/mod.rs`)

Inspect a spec campaign with `work(action="show", id="ct_...")` and cancel it with `work(action="cancel", id="ct_...")`. The show reply includes phase, round, findings trend, parked ask options, report path, and frozen evidence counts and source. Public Athena and Athena-view calls cover verdict consults and experiments, not spec campaigns.

The module's self-diagnosis operation, `diagnostics.findings`, reports failed consult and spec seats as `seat_failures` and slice launches that wait too long for a slot as `queued_launches`; each finding carries samples and says where to look next. (`crates/prefrontal-base/src/diagnostics_findings.rs`, `seat_failures`, `summary_for`)

## Failure behavior

- Fire identity drift returns `spec_fire_conflict`, and a pin publication mismatch returns a persona-role refusal instead of adopting changed inputs. (`crates/prefrontal-core-store/src/consult.rs`, `crates/prefrontal-campaign/src/campaign/role_pin_map.rs`)
- A committed fire that cannot complete is compensated to failure with its pending attempts and asks canceled plus a correction notice, unless another driver already won readiness. (`crates/prefrontal-core-store/src/consult.rs`)
- Missing or rejected machine plans park the intact fold behind an owner ask rather than relabeling the failure as successful mint. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
- An aggregator that exhausts its tool budget fails with `aggregator_tool_budget_exhausted` while preserving partial emissions, and ordinary failed merge attempts have a three-attempt retry ladder. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
- A launch refusal owns a re-probe cadence and reaches an operator wake after three deterministic refusals, while non-deterministic refusals clear that strike counter. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
- A terminal task with a delivery stays on the evaluation path; only a terminal task with no result enters dispatch-failure reconciliation. (`crates/prefrontal-campaign/src/spec/runtime.rs`)

## Test evidence

- `draft_root_not_in_project_is_refused_at_fire`, `campaign_root_pins_evidence_and_gathers_in_that_root`, `campaign_root_governs_slice_cut_fence_and_settle`, and `spec_refire_inherits_the_source_campaign_root` pin the campaign root: fire admission, evidence and gather, fence, cut and settle, and refire inheritance. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`)
- `draft_evidence_include_freezes_an_ignored_reference_file_for_every_reader`, `draft_evidence_include_refusals_name_the_path_and_record_nothing`, and `spec_refire_inherits_or_replaces_the_evidence_include_list` pin `evidence.include`: frozen bytes for gather, aggregator reads, panel package and consult detail; the refusal cases; and refire inheritance and replacement through the rulings file. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`)
- `refire_inherits_predecessor_plan_facts_without_a_classify_llm_leg` pins deterministic spec refire intake. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`)
- `live_open_question_refuses_at_intake_and_names_the_section_rule` and `closed_question_record_with_ruling_and_answer_passes_intake` pin the no-live-question boundary. (`crates/prefrontal-runtime-tests/tests/runtime_tests/consult_worktree/consult.rs`, `crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/spec.rs`)
- `partial_pin_publication_reuses_exact_original_records` and `boot_recovery_completes_committed_fire` pin publication and restart recovery. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`, named tests)
- `legacy_incomplete_fire_is_not_driven_ready` pins that a fire quarantined for missing role pins doesn't run. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`)
- `spec_merge_emissions_survive_a_fresh_runtime_and_replay_idempotently` and `emit_section_refuses_a_terminal_attempt_with_its_state` pin durable emission ingress and replay. (`crates/prefrontal-runtime-tests/tests/runtime_tests/spec_campaign/campaign_scaffolding.rs`)
- `model_trajectory_diverging_from_the_ledger_reasks_naming_the_index` and the convergence trigger tests pin owner-loop authority to durable round facts. (`crates/prefrontal-core/src/campaign/convergence.rs`)
- `one_live_successor_guard_refuses_second_pre_admitted_refire_naming_winner_mutation_proof` pins the transactional refire winner. (`crates/prefrontal-core-store/tests/it/spec_campaign_s2_store.rs`)
- `settle_dispatch_accept_refuses_rejected_deliveries_and_superseded_eras` pins slice acceptance exclusions. (`crates/prefrontal-core-store/tests/it/work_graph_store.rs`)

## Operational notes

Use `work(action="show")` with the campaign id to see its phase, holding reason, pending ask, slices and failure reason. (`crates/prefrontal-core-module/src/dispatch.rs`, `campaign_view_op`)

With verification leaves in the plan, a graph whose slices are all delivered still waits for the owner's verification stamps, so an idle dispatch campaign is not automatically stuck. The last stamp closes the epic; no separate close is needed. (`crates/prefrontal-campaign/src/spec/runtime.rs`)
