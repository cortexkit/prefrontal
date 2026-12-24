use serde_json::Value;

use super::{
    rows, validate_row, ContractKind, DispatchUnit, InventoryValidationError, MigrationSource,
    MigrationSourceKind, ProducerInput, ProducerInputClass, ReplyConsumer, RoleInventoryRow,
    SymbolPath,
};
use crate::persona::role::contract::derive_contract;
use crate::persona::role::material_from_inventory;
use crate::provider::role_send::{build_role_send_payload, DynamicMessage, RoleSendParameters};

const CONTRACT_RETIRED_ROLES: &[&str] = &[
    "athena.panel_member",
    "athena.synthesizer",
    "sidekick.gather",
    "wake.author",
];

/// Recorded-render fixtures for the roles whose prefix is pinned by equality. Run
/// `cargo test -p prefrontal-base --lib -- record_prefix_fixtures --ignored`
/// after a deliberate base edit to re-record them; a base edit without this step
/// fails `registry_rows_resolve_and_render_their_recorded_fixture`, which is the
/// point (compiled roles have no flush, the re-record is the deliberate act).
const EQUALITY_PINNED_FIXTURES: &[(&str, &str)] = &[
    (
        "mason",
        "tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt",
    ),
    (
        "spec.gather",
        "tests/role_migration_spec/fixtures/spec.gather.prefix.txt",
    ),
    (
        "sidekick.reader",
        "tests/it/role_migration_calls/fixtures/sidekick.reader.prefix.txt",
    ),
    (
        "sidekick.reviewer",
        "tests/it/role_migration_calls/fixtures/sidekick.reviewer.prefix.txt",
    ),
    (
        "sidekick.map",
        "tests/it/role_migration_calls/fixtures/sidekick.map.prefix.txt",
    ),
    (
        "sidekick.explore",
        "tests/it/role_migration_calls/fixtures/sidekick.explore.prefix.txt",
    ),
    (
        "spec.member",
        "tests/role_migration_spec/fixtures/spec.member.prefix.txt",
    ),
    (
        "spec.aggregator",
        "tests/role_migration_spec/fixtures/spec.aggregator.prefix.txt",
    ),
];

#[test]
#[ignore = "fixture recorder: writes the current render over the pinned prefix files"]
fn record_prefix_fixtures() {
    // The fixtures live in the module crate's test tree, where its tests read them.
    let manifest_dir = std::env::var_os("ROLE_PREFIX_FIXTURES_OUTPUT_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../prefrontal-core-module")
        });
    let manifest_dir = manifest_dir.as_path();
    let write = |relative: &str, rendered: &str| {
        let path = manifest_dir.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, rendered.as_bytes())
            .unwrap_or_else(|error| panic!("cannot write {}: {error}", path.display()));
        eprintln!("recorded {} ({} bytes)", relative, rendered.len());
    };
    for row in rows() {
        let Some((_, relative)) = EQUALITY_PINNED_FIXTURES
            .iter()
            .find(|(role_id, _)| *role_id == row.role_id)
        else {
            continue;
        };
        let rendered = render_fixture(row);
        write(relative, &rendered);
    }
    for submit_tool in [false, true] {
        let rendered = render_athena_panel_member_fixture(submit_tool);
        let relative = athena_panel_member_fixture_path(submit_tool);
        write(relative, &rendered);
    }
    for remote_runs in [false, true] {
        for submit_tool in [false, true] {
            let rendered = render_mason_variant(remote_runs, submit_tool);
            let relative = mason_variant_fixture_path(remote_runs, submit_tool);
            write(relative, &rendered);
        }
    }
}

/// The pinned mason prefix for each combination of remote runs and the submit tool. The
/// equality-pinned mason fixture above is the one with neither.
fn mason_variant_fixture_path(remote_runs: bool, submit_tool: bool) -> &'static str {
    match (remote_runs, submit_tool) {
        (false, false) => "tests/it/role_migration_host_prompts/fixtures/mason.prefix.txt",
        (true, false) => {
            "tests/it/role_migration_host_prompts/fixtures/mason.remote_runs.prefix.txt"
        }
        (false, true) => "tests/it/role_migration_host_prompts/fixtures/mason.submit.prefix.txt",
        (true, true) => {
            "tests/it/role_migration_host_prompts/fixtures/mason.remote_runs.submit.prefix.txt"
        }
    }
}

/// The builds section exactly as a worker with remote runs reads it.
const MASON_BUILDS_SECTION: &str = "## Builds and tests\n\
When your task prompt includes the repository's worker guide, it takes precedence here on where builds and tests run. Otherwise, builds, checks, lints and tests run on the build server: pass `runon`, sized as the bash tool describes. Run a command locally only when it needs this machine's operating system or hardware, including when the server target lacks required tools such as Xcode or the iOS simulator, or when it only rewrites tracked files, such as a lockfile update or a formatter that writes. A repository script that starts its own remote jobs, for example through `ck motor run`, can't reach the build service from your session: run the commands it would run through `runon` instead. Remote jobs use a checkout copy and return no changes. The copy leaves out every path git ignores, `target/` included, so a file a remote job must read or run goes in a new untracked folder at the worktree root; delete that folder before you commit.\n\
When the server can run a command but refuses its job because it is full, the job never started: retry after a few minutes, with fewer vCPUs if allowed, and never run it locally instead. If it is still refused after 15 minutes, or refused for any other reason, ask your parent.\n\n";

/// The mason fixture context (a Broca worker) with `harness.capabilities.remote_runs` and
/// `harness.capabilities.submit_tool` set as given.
fn render_mason_variant(remote_runs: bool, submit_tool: bool) -> String {
    let mut row = row("mason");
    let mut context: Value = serde_json::from_str(row.fixture.context_json).unwrap();
    context["harness"]["capabilities"]["remote_runs"] = serde_json::json!(remote_runs);
    context["harness"]["capabilities"]["submit_tool"] = serde_json::json!(submit_tool);
    row.fixture.context_json = Box::leak(context.to_string().into_boxed_str());
    render_fixture(&row)
}

#[test]
fn mason_prefixes_for_remote_runs_and_submit_tool_match_recorded_fixtures() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    // Neither flag renders the same bytes as a context that never names them.
    assert_eq!(
        render_mason_variant(false, false).as_bytes(),
        row("mason").fixture.expected_prefix
    );
    let mut seen = std::collections::BTreeSet::new();
    for remote_runs in [false, true] {
        for submit_tool in [false, true] {
            let rendered = render_mason_variant(remote_runs, submit_tool);
            assert_eq!(
                rendered,
                std::fs::read_to_string(
                    manifest_dir
                        .join("../prefrontal-core-module")
                        .join(mason_variant_fixture_path(remote_runs, submit_tool))
                )
                .unwrap(),
                "remote_runs={remote_runs} submit_tool={submit_tool}"
            );
            assert!(!rendered.contains("{%"), "{rendered}");
            assert_eq!(
                rendered.contains("calling `submit_result` once"),
                submit_tool,
                "{rendered}"
            );
            assert_eq!(
                rendered.contains("wrapped in <alfonso_background_result> tags"),
                !submit_tool,
                "{rendered}"
            );
            assert!(!rendered.contains("artifacts"), "{rendered}");
            seen.insert(rendered);
        }
    }
    assert_eq!(seen.len(), 4, "each combination renders differently");
}

#[test]
fn mason_verification_defaults_to_filtered_tests_and_package_typecheck() {
    for remote_runs in [false, true] {
        for submit_tool in [false, true] {
            let rendered = render_mason_variant(remote_runs, submit_tool);
            for instruction in [
                "run only the filtered tests for the code you touched and the typecheck for the changed package",
                "Do not run mutation proofs, full suites, extra builds or lints, or repeat runs to prove stability unless the brief asks for them",
                "For a bug fix, add a regression test and show once that it fails without the fix",
                "Name the test and the failure in notes. Nothing else needs a mutation run.",
                "rerun only the checks your fixes affect",
            ] {
                assert!(rendered.contains(instruction), "missing: {instruction}");
            }
            let regression_check = if remote_runs {
                "in one remote job, revert only the fix, run that test, and confirm it fails."
            } else {
                "in one command, revert only the fix with git stash or a copy aside, run that test and confirm it fails, then restore the fix and confirm git diff is clean."
            };
            assert!(rendered.contains(regression_check), "{rendered}");
            assert_eq!(rendered.contains("in one remote job"), remote_runs);
            assert_eq!(
                rendered.contains("with git stash or a copy aside"),
                !remote_runs
            );
            for retired in [
                "prove it can fail with a mutation:",
                "NON-VACUITY BREAK",
                "- mutation_evidence:",
                "steps that edit and restore files",
                "say in notes which test would fail without the fix",
                "a mutation run is not required",
            ] {
                assert!(!rendered.contains(retired), "retired: {retired}");
            }
        }
    }
}

#[test]
fn mason_builds_section_is_absent_without_remote_runs() {
    for submit_tool in [false, true] {
        let rendered = render_mason_variant(false, submit_tool);
        assert!(!rendered.contains("## Builds and tests"), "{rendered}");
        assert!(!rendered.contains("runon"), "{rendered}");
        assert!(!rendered.contains("remote job"), "{rendered}");
    }
}

#[test]
fn mason_builds_section_renders_exactly_with_remote_runs() {
    for submit_tool in [false, true] {
        let rendered = render_mason_variant(true, submit_tool);
        assert_eq!(rendered.matches("## Builds and tests").count(), 1);
        // The section sits between Scope and Asking your parent, byte for byte.
        let scope_end = "Wait only when the result decides what you write next.\n\n";
        let expected = format!("{scope_end}{MASON_BUILDS_SECTION}## Asking your parent\n");
        assert!(rendered.contains(&expected), "{rendered}");
    }
}

#[test]
fn mason_build_placement_respects_repository_guides_and_server_capabilities() {
    for submit_tool in [false, true] {
        let rendered = render_mason_variant(true, submit_tool);
        for required in [
            "When your task prompt includes the repository's worker guide, it takes precedence here on where builds and tests run.",
            "including when the server target lacks required tools such as Xcode or the iOS simulator",
            "When the server can run a command but refuses its job because it is full, the job never started: retry after a few minutes, with fewer vCPUs if allowed, and never run it locally instead.",
        ] {
            assert!(
                rendered.contains(required),
                "missing build-placement policy {required:?}: {rendered}"
            );
        }
    }
}

fn athena_panel_member_fixture_path(submit_tool: bool) -> &'static str {
    if submit_tool {
        "tests/it/role_migration_calls/fixtures/athena.panel_member.submit.prefix.txt"
    } else {
        "tests/it/role_migration_calls/fixtures/athena.panel_member.text.prefix.txt"
    }
}

fn render_athena_panel_member_fixture(submit_tool: bool) -> String {
    let mut row = row("athena.panel_member");
    let mut context: Value = serde_json::from_str(row.fixture.context_json).unwrap();
    context["harness"]["id"] = serde_json::json!("broca");
    context["harness"]["capabilities"]["submit_tool"] = serde_json::json!(submit_tool);
    row.fixture.context_json = Box::leak(context.to_string().into_boxed_str());
    render_fixture(&row)
}

#[test]
fn athena_panel_member_negotiated_prefixes_match_recorded_fixtures() {
    for submit_tool in [false, true] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../prefrontal-core-module")
            .join(athena_panel_member_fixture_path(submit_tool));
        assert_eq!(
            render_athena_panel_member_fixture(submit_tool),
            std::fs::read_to_string(path).unwrap()
        );
    }
}

/// `row` rendered with each of `tools` admitted (`true`) or not (`false`).
fn render_with_tools(row: &RoleInventoryRow, tools: &[(&str, bool)]) -> String {
    let mut context: Value = serde_json::from_str(row.fixture.context_json).unwrap();
    for (tool, admitted) in tools {
        context["tools"][*tool] = Value::Bool(*admitted);
    }
    let mut row = *row;
    row.fixture.context_json = Box::leak(context.to_string().into_boxed_str());
    render_fixture(&row)
}

fn row(role: &str) -> RoleInventoryRow {
    *rows().iter().find(|row| row.role_id == role).unwrap()
}

#[test]
fn reader_describes_web_search_only_when_admitted() {
    let reader = row("sidekick.reader");
    for admitted in [false, true] {
        let rendered = render_with_tools(&reader, &[("web_search", admitted)]);
        assert_eq!(
            rendered.contains("read web pages and search the web"),
            admitted,
            "{rendered}"
        );
        assert_eq!(
            rendered.contains("and read web pages by URL"),
            !admitted,
            "{rendered}"
        );
        assert!(!rendered.contains("{%"), "{rendered}");
    }
}

/// No sidekick session is told about time: no seconds, no time budget, no
/// "time is up", whatever tools it is offered.
#[test]
fn no_sidekick_material_mentions_a_time_budget() {
    for role in ["sidekick.reader", "sidekick.reviewer"] {
        for admitted in [false, true] {
            let rendered = render_with_tools(&row(role), &[("web_search", admitted)]);
            let lower = rendered.to_lowercase();
            for banned in [
                "seconds",
                "time is up",
                "time budget",
                "## time",
                "deadline",
            ] {
                assert!(
                    !lower.contains(banned),
                    "{role} mentions {banned:?}: {rendered}"
                );
            }
        }
    }
}

#[test]
fn sidekick_gather_requires_complete_paths_to_prevent_same_name_citations() {
    const INSTRUCTION: &str = "Every file citation must use the complete path as read, relative to your part's root, never a bare basename, because two files can share a name.";
    assert!(render_fixture(&row("sidekick.gather")).contains(INSTRUCTION));
}

fn true_probe() -> bool {
    true
}

fn empty_symbol() -> SymbolPath {
    SymbolPath {
        canonical: "",
        resolves: true_probe,
    }
}

fn valid_symbol() -> SymbolPath {
    SymbolPath {
        canonical: "crate::persona::role::load_role",
        resolves: true_probe,
    }
}

fn validation_row(reply_consumer: ReplyConsumer, contract: ContractKind) -> RoleInventoryRow {
    RoleInventoryRow {
        role_id: "test.role",
        producer_call_site: valid_symbol(),
        reply_consumer,
        dispatch_unit: DispatchUnit::Call,
        contract,
        migration_source: MigrationSource {
            kind: MigrationSourceKind::RustConst,
            symbol: valid_symbol(),
        },
        producer_inputs: &[ProducerInput {
            name: "fixed prefix",
            class: ProducerInputClass::FixedPrefix,
        }],
        fixture: super::RoleFixture {
            persona_md: "",
            context_json: "{}",
            expected_prefix: b"",
        },
    }
}

fn render_fixture(row: &RoleInventoryRow) -> String {
    super::render_fixture_row(row)
}

#[test]
fn every_inventory_role_resolves_through_the_runtime_embedded_base() {
    for row in rows() {
        let embedded =
            crate::persona::role::embedded_base::find(row.role_id).unwrap_or_else(|| {
                panic!(
                    "inventory role `{}` has no runtime embedded base",
                    row.role_id
                )
            });
        assert_eq!(
            embedded, row.fixture.persona_md,
            "runtime base differs for {}",
            row.role_id
        );
    }
}

#[test]
fn registry_rows_resolve_and_render_their_recorded_fixture() {
    for row in rows() {
        validate_row(row).unwrap_or_else(|error| panic!("inventory row is invalid: {error}"));
        assert!(
            !row.fixture.persona_md.is_empty(),
            "role `{}` has no PERSONA.md fixture",
            row.role_id
        );
        assert!(
            !row.fixture.expected_prefix.is_empty(),
            "role `{}` has no byte-identity fixture",
            row.role_id
        );
        let context: Value = serde_json::from_str(row.fixture.context_json)
            .unwrap_or_else(|error| panic!("role `{}` context is invalid: {error}", row.role_id));
        assert_eq!(
            context.pointer("/agent/role").and_then(Value::as_str),
            Some(row.role_id),
            "role fixture context must name its inventory id"
        );

        let rendered = render_fixture(row);
        if CONTRACT_RETIRED_ROLES.contains(&row.role_id) {
            let derived =
                derive_contract(row.role_id).expect("retired waiver role derives a contract");
            assert!(
                rendered.contains(&derived.rendered),
                "role `{}` fixture must render its complete derived contract",
                row.role_id
            );
            assert_ne!(
                rendered.as_bytes(),
                row.fixture.expected_prefix,
                "role `{}` must no longer reproduce its const-era schema prose",
                row.role_id
            );
        } else {
            assert_eq!(
                rendered.as_bytes(),
                row.fixture.expected_prefix,
                "role `{}` fixed prefix changed bytes",
                row.role_id
            );
        }
    }
}

#[test]
fn registry_rows_combine_prefix_identity_with_verbatim_dynamic_delivery() {
    for row in rows() {
        let rendered = render_fixture(row);
        let material = material_from_inventory(
            row.role_id,
            "source-revision",
            "context-hash",
            "contract-hash",
            "material-hash",
            &rendered,
        )
        .expect("inventory role constructs typed material");
        let payload = build_role_send_payload(
            "fixture-session",
            "fixture-send",
            &material,
            DynamicMessage::new("dynamic-message"),
            RoleSendParameters::new("openai", "fixture-model"),
        )
        .expect("role send serializes");
        let payload: Value = serde_json::from_str(&payload).expect("role send payload is JSON");
        assert_eq!(
            (
                payload["system"].as_str().unwrap().as_bytes(),
                payload["prompt"].as_str().unwrap(),
            ),
            (rendered.as_bytes(), "dynamic-message"),
            "role `{}` must preserve fixed-prefix identity and dynamic-message bytes together",
            row.role_id,
        );
    }
}

#[test]
fn reply_consumer_none_is_legal_only_for_frozen_prose() {
    let derived = validation_row(ReplyConsumer::None, ContractKind::Derived);
    assert_eq!(
        validate_row(&derived),
        Err(InventoryValidationError::NoneReplyRequiresFrozenProse(
            "test.role".to_string()
        ))
    );

    let frozen = validation_row(ReplyConsumer::None, ContractKind::FrozenProse);
    assert_eq!(validate_row(&frozen), Ok(()));
}

/// Render the mason role against `tools`, otherwise using the recorded fixture context.
fn render_mason_with_tools(harness: &str, tools: &[&str]) -> String {
    let row = *rows()
        .iter()
        .find(|row| row.role_id == "mason")
        .expect("mason inventory row");
    let mut context: Value = serde_json::from_str(row.fixture.context_json).unwrap();
    context["harness"]["id"] = serde_json::json!(harness);
    context["tools"] = Value::Object(
        tools
            .iter()
            .map(|name| (name.to_string(), Value::Bool(true)))
            .collect(),
    );
    let mut row = row;
    row.fixture.context_json = Box::leak(context.to_string().into_boxed_str());
    render_fixture(&row)
}

/// Broca's blocking sidekick tasks call must not advertise host-only background
/// controls. Hosts that serve those controls retain their existing guidance.
#[test]
fn mason_role_matches_broca_inventory_and_keeps_host_background_guidance() {
    let recorded = rows()
        .iter()
        .find(|row| row.role_id == "mason")
        .unwrap()
        .fixture
        .expected_prefix;
    // The live OpenCode mason context: every tool the mason profile admits
    // (tool_admission.rs `profile_allow("mason")`).
    let live_opencode = [
        "read",
        "grep",
        "glob",
        "edit",
        "write",
        "bash",
        "bash_status",
        "bash_watch",
        "bash_kill",
        "todowrite",
        "ask",
        "notify",
        "knowhow",
        "work",
        "ctx_reduce",
        "sidekick",
        "aft_conflicts",
        "aft_delete",
        "aft_import",
        "aft_inspect",
        "aft_move",
        "aft_callgraph",
        "aft_outline",
        "aft_safety",
        "aft_search",
        "aft_zoom",
        "ast_grep_search",
        "ast_grep_replace",
        "lsp_diagnostics",
    ];
    assert!(render_mason_with_tools("opencode", &live_opencode).contains("background: true"));

    // The Broca mason context: repository tools plus core's worker helpers.
    let broca = [
        "apply_patch",
        "patch",
        "bash",
        "callgraph",
        "edit",
        "glob",
        "grep",
        "outline",
        "read",
        "search",
        "write",
        "zoom",
        "ask",
        "knowhow",
        "sidekick",
    ];
    let rendered = render_mason_with_tools("broca", &broca);
    assert_eq!(rendered.as_bytes(), recorded);
    assert!(rendered.contains("sidekick({tasks})"), "{rendered}");
    assert!(!rendered.contains("work("), "{rendered}");
    assert!(!rendered.contains("background: true"), "{rendered}");
    assert!(rendered.contains("## Read-only research"), "{rendered}");
    assert!(rendered.contains("## Worktree and git"), "{rendered}");
    assert!(
        rendered.contains("Before committing, run a sidekick comment review"),
        "{rendered}"
    );
}

#[test]
fn broca_mason_inventory_and_fetch_plan_agree() {
    use crate::fetch_plan::plan::{
        build_plan, session_spec, worker_role_item, Manifests, RunnerCapabilities, SessionKind,
        CORE_PROVIDER,
    };
    let row = rows().iter().find(|row| row.role_id == "mason").unwrap();
    let context: Value = serde_json::from_str(row.fixture.context_json).unwrap();
    assert_eq!(context["harness"]["id"], "broca");
    let mut inventory: Vec<_> = context["tools"]
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, admitted)| admitted.as_bool() == Some(true))
        .map(|(name, _)| name.as_str())
        .collect();
    inventory.sort_unstable();
    let core = crate::fetch_plan::production::core_manifest(&[], SessionKind::Worker).unwrap();
    let spec = session_spec(
        SessionKind::Worker,
        worker_role_item("mason"),
        &Manifests {
            core,
            aft: None,
            context_provider: None,
            context_provider_compacting: false,
        },
        RunnerCapabilities::default(),
    );
    let plan = build_plan(&spec).unwrap().value;
    let provider = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == CORE_PROVIDER)
        .unwrap();
    let mut actual: Vec<_> = provider["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    actual.sort_unstable();
    assert_eq!(
        actual, inventory,
        "every core helper the mason role advertises must be in its fetched plan, and vice versa"
    );
}

#[test]
fn provisional_or_unresolved_symbol_cells_are_rejected() {
    let mut provisional =
        validation_row(ReplyConsumer::Symbol(valid_symbol()), ContractKind::Derived);
    provisional.producer_call_site = empty_symbol();
    assert!(matches!(
        validate_row(&provisional),
        Err(InventoryValidationError::PlaceholderCell {
            cell: "producer call site",
            ..
        })
    ));

    let mut unresolved =
        validation_row(ReplyConsumer::Symbol(valid_symbol()), ContractKind::Derived);
    unresolved.producer_call_site = SymbolPath {
        canonical: "crate::removed::producer",
        resolves: || false,
    };
    assert!(matches!(
        validate_row(&unresolved),
        Err(InventoryValidationError::UnresolvedSymbol { .. })
    ));
}
