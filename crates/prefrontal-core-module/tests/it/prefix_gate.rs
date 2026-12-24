use std::collections::BTreeSet;
use std::path::PathBuf;

use prefrontal_core::rfc8785::sha256_hex_utf8;
use prefrontal_core_module::persona::context::v2::{inject_contract, PERSONA_CONTEXT_V2};
use prefrontal_core_module::persona::context::{ContextTargetKind, PersonaContext};
use prefrontal_core_module::persona::role::contract::derive_contract;
use prefrontal_core_module::persona::role::{load_role, prepare_role_revision, RoleRootInputs};
use prefrontal_core_module::persona::wire::PersonaKind;
use serde_json::{json, Value};

const GATHER_ROLE: &str = "sidekick.gather";
const TOOL_HEADING: &str = "## Tool inventory\n";
const TOOL_NEXT_HEADING: &str = "\n## Source-class method";
const CONTRACT_HEADING: &str = "## Evidence IR contract\n";
const CONTRACT_NEXT_HEADING: &str = "\n## Rules";

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn prefix_fixture(name: &str) -> Value {
    serde_json::from_slice(
        &std::fs::read(manifest_dir().join("tests/fixtures/prefix").join(name))
            .unwrap_or_else(|error| panic!("cannot read prefix fixture {name}: {error}")),
    )
    .unwrap_or_else(|error| panic!("prefix fixture {name} is invalid JSON: {error}"))
}

fn gather_context() -> Value {
    json!({
        "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": GATHER_ROLE},
        "model": {"provider": "openai", "id": "gpt-5.6-sol", "family": "gpt-5", "variant": "default"},
        "harness": {"id": "broca", "capabilities": {"enqueue_native": false, "steer_native": false}},
        "tools": {"ask": true, "read": true, "search": true, "glob": true},
        "mcp": {},
        "demand": {"iq": 30, "eq": 0},
        "config": {
            "tools": {"mode": "play"},
            "board": {"enabled": false},
            "athena": {"enabled": false},
            "status_line": {"gh": false},
            "substrates": {"default": "broca", "workloads": {}}
        },
        "env": {"os": "darwin", "timezone": "GMT", "locale": "en-US"}
    })
}

fn rendered_gather_prefix() -> String {
    let inputs = RoleRootInputs {
        home: PathBuf::from("/prefix-gate-home-does-not-exist"),
        project_root: None,
        project_id: None,
        workspace_id: None,
    };
    let mut loaded = load_role(&inputs, GATHER_ROLE, None)
        .expect("sidekick.gather base loads")
        .expect("sidekick.gather base exists");
    loaded
        .templates
        .set_target(GATHER_ROLE, PersonaKind::Role, PERSONA_CONTEXT_V2);
    let prepared = prepare_role_revision(&inputs, &loaded).expect("gather role prepares");
    let context = PersonaContext::parse(&gather_context(), ContextTargetKind::Role)
        .expect("gather fixture context parses");
    let contract = derive_contract(GATHER_ROLE).expect("gather contract derives");
    prepared
        .templates
        .render(&inject_contract(&context, Some(&contract.rendered)))
        .expect("gather role renders")
}

fn section<'a>(prefix: &'a str, heading: &str, next_heading: &str) -> &'a str {
    prefix
        .split_once(heading)
        .unwrap_or_else(|| panic!("prefix is missing heading {heading:?}"))
        .1
        .split_once(next_heading)
        .unwrap_or_else(|| panic!("prefix is missing next heading {next_heading:?}"))
        .0
        .trim()
}

fn controlled_blocks(prefix: &str) -> [(&'static str, &str); 2] {
    [
        (
            "toolInventory",
            section(prefix, TOOL_HEADING, TOOL_NEXT_HEADING),
        ),
        (
            "evidenceIrContract",
            section(prefix, CONTRACT_HEADING, CONTRACT_NEXT_HEADING),
        ),
    ]
}

fn digest_pair(prefix: &str) -> (String, String) {
    let blocks = controlled_blocks(prefix);
    (sha256_hex_utf8(blocks[0].1), sha256_hex_utf8(blocks[1].1))
}

fn non_empty_lines(value: &str) -> BTreeSet<String> {
    value
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect()
}

fn fixture_lines(value: &Value, key: &str) -> BTreeSet<String> {
    value
        .as_array()
        .unwrap_or_else(|| panic!("{key} must be an array"))
        .iter()
        .map(|line| {
            line.as_str()
                .unwrap_or_else(|| panic!("{key} entries must be strings"))
                .to_string()
        })
        .collect()
}

#[test]
#[ignore = "fixture recorder: writes current sidekick gather controlled blocks and digests"]
fn record_sidekick_gather_prefix_fixtures() {
    let prefix = rendered_gather_prefix();
    let blocks = controlled_blocks(&prefix);
    let (tool_digest, contract_digest) = digest_pair(&prefix);
    let fixture_dir = manifest_dir().join("tests/fixtures/prefix");
    let write_fixture = |name: &str, value: Value| {
        let mut bytes = serde_json::to_vec_pretty(&value).expect("serialize prefix fixture");
        bytes.push(b'\n');
        std::fs::write(fixture_dir.join(name), bytes).expect("write prefix fixture");
    };

    write_fixture(
        "sidekick_lane_context_blocks.json",
        json!({
            "schema": "sidekick-prefix-block-capture/v1",
            "provenance": {
                "sourcePath": "crates/prefrontal-core-module/role_base/sidekick.gather/PERSONA.md",
                "capturedAt": "2026-09-17",
                "renderContext": {
                    "sources": "repo",
                    "rootCount": 1,
                    "aftRegistered": false
                },
                "note": "Recorded from the producer-path sidekick.gather render by this ignored test."
            },
            "blocks": {
                "toolInventory": blocks[0].1,
                "evidenceIrContract": blocks[1].1
            }
        }),
    );
    write_fixture(
        "sidekick_gather_allowed_deltas.json",
        json!({
            "schema": "sidekick-prefix-allowed-delta/v1",
            "provenance": {
                "baseline": "sidekick_lane_context_blocks.json",
                "targetRole": "sidekick.gather",
                "recordedAt": "2026-09-17"
            },
            "constraints": []
        }),
    );
    write_fixture(
        "sidekick_gather_blocks.json",
        json!({
            "schema": "sidekick-prefix-block-digest/v1",
            "provenance": {
                "sourceRole": "sidekick.gather",
                "baselineCapture": "sidekick_lane_context_blocks.json",
                "allowedDelta": "sidekick_gather_allowed_deltas.json",
                "recordedAt": "2026-09-17",
                "sources": "repo",
                "rootCount": 1,
                "aftRegistered": false,
                "algorithm": "sha256-utf8",
                "note": "Digest input is exactly the rendered Tool inventory and Evidence IR contract section bodies. Method prose and the complete prefix are excluded."
            },
            "blocks": {
                "toolInventorySha256": tool_digest,
                "evidenceIrContractSha256": contract_digest
            }
        }),
    );
}

#[test]
fn served_sidekick_gather_contract_example_decodes_through_the_live_reply_decoder() {
    let prefix = rendered_gather_prefix();
    let contract = section(&prefix, CONTRACT_HEADING, CONTRACT_NEXT_HEADING);
    let draft = prefrontal_core_module::gather::reply::decode_gather_reply(contract)
        .expect("served contract example must decode");
    assert_eq!(draft.snippets.len(), 1);
    assert_eq!(draft.answers.len(), 1);
    assert_eq!(draft.omissions.len(), 1);
    assert_eq!(draft.unanswered.len(), 1);
}

#[test]
fn sidekick_gather_prefix_hashes_only_tool_inventory_and_evidence_ir_contract() {
    let prefix = rendered_gather_prefix();
    let fixture = prefix_fixture("sidekick_gather_blocks.json");
    let (tool_digest, contract_digest) = digest_pair(&prefix);
    assert_eq!(
        tool_digest,
        fixture["blocks"]["toolInventorySha256"]
            .as_str()
            .expect("tool digest fixture")
    );
    assert_eq!(
        contract_digest,
        fixture["blocks"]["evidenceIrContractSha256"]
            .as_str()
            .expect("contract digest fixture")
    );
    assert_eq!(fixture["provenance"]["sources"], "repo");
    assert_eq!(fixture["provenance"]["rootCount"], 1);
    assert_eq!(fixture["provenance"]["aftRegistered"], false);

    let changed_method = prefix.replacen(
        "Read the request twice: first for its literal scope, then for the evidence the caller needs to act.",
        "Method prose changed without changing either controlled block.",
        1,
    );
    assert_ne!(changed_method, prefix, "method mutation must apply");
    assert_eq!(digest_pair(&changed_method), (tool_digest, contract_digest));
}

#[test]
fn every_context_to_gather_block_delta_is_constraint_listed() {
    let baseline = prefix_fixture("sidekick_lane_context_blocks.json");
    let allowed = prefix_fixture("sidekick_gather_allowed_deltas.json");
    let prefix = rendered_gather_prefix();

    for (block_name, target) in controlled_blocks(&prefix) {
        let baseline_block = baseline["blocks"][block_name]
            .as_str()
            .unwrap_or_else(|| panic!("baseline is missing {block_name}"));
        let old = non_empty_lines(baseline_block);
        let new = non_empty_lines(target);
        let removed = old.difference(&new).cloned().collect::<BTreeSet<_>>();
        let added = new.difference(&old).cloned().collect::<BTreeSet<_>>();

        let matching = allowed["constraints"]
            .as_array()
            .expect("constraints array")
            .iter()
            .filter(|constraint| constraint["block"] == block_name)
            .collect::<Vec<_>>();
        if removed.is_empty() && added.is_empty() {
            assert!(
                matching.is_empty(),
                "unchanged block has stale delta constraints"
            );
            continue;
        }
        assert!(!matching.is_empty(), "no allowed delta for {block_name}");
        for constraint in &matching {
            assert!(
                constraint["reason"]
                    .as_str()
                    .is_some_and(|reason| !reason.trim().is_empty()),
                "{block_name} delta has no constraint reason"
            );
        }
        let listed_removed = matching
            .iter()
            .flat_map(|constraint| {
                fixture_lines(&constraint["removedLines"], "removedLines").into_iter()
            })
            .collect::<BTreeSet<_>>();
        let listed_added = matching
            .iter()
            .flat_map(|constraint| {
                fixture_lines(&constraint["addedLines"], "addedLines").into_iter()
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            removed, listed_removed,
            "unlisted removed line in {block_name}"
        );
        assert_eq!(added, listed_added, "unlisted added line in {block_name}");
    }
}

#[test]
fn gather_role_manifest_pins_its_routing_demand() {
    let base = std::fs::read_to_string(manifest_dir().join("role_base/sidekick.gather/PERSONA.md"))
        .expect("gather role base");
    assert!(base.contains("routing:\n  iq: 30\n  eq: 0"));
}

#[test]
fn worker_mutation_tools_have_no_provider_prefix() {
    let mason_names = prefrontal_core_module::manager_runtime::tool_provider::tool_provider_tools()
        .into_iter()
        .map(|tool| tool.name)
        .collect::<Vec<_>>();
    assert!(mason_names.contains(&"edit".to_string()));
    assert!(mason_names.contains(&"bash".to_string()));
    assert!(!mason_names.contains(&"aft_edit".to_string()));
    assert!(!mason_names.contains(&"aft_bash".to_string()));
}

#[test]
fn module_mutation_tools_refuse_paths_outside_the_bound_worktree() {
    use prefrontal_core_module::manager_runtime::tool_provider::resolve_worktree_path;

    let base = prefrontal_test_support::scratch_root()
        .join(format!("prefix-gate-fence-{}", std::process::id()));
    let worktree = base.join("worktree");
    let outside = base.join("outside");
    std::fs::create_dir_all(&worktree).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(worktree.join("inside.txt"), "inside").unwrap();
    std::fs::write(outside.join("outside.txt"), "outside").unwrap();

    assert_eq!(
        resolve_worktree_path(&worktree, "inside.txt").unwrap(),
        std::fs::canonicalize(worktree.join("inside.txt")).unwrap()
    );
    for tool in ["edit", "bash"] {
        let refusal = resolve_worktree_path(&worktree, outside.to_str().unwrap())
            .expect_err("outside path must be refused");
        assert!(
            refusal.contains("escapes the worktree root"),
            "{tool}: {refusal}"
        );
    }
    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn sidekick_tool_reaches_the_module_lanes_engine() {
    let core = manifest_dir().join("../../crates/prefrontal-core-module/src");
    // The module dispatches sidekick through its shared tool handler, which
    // constructs the production engine that runs the caller's tasks.
    let module = std::fs::read_to_string(core.join("main.rs")).unwrap();
    assert!(module.contains("use tool_call_dispatch::{handle_tool_call, log_tool_error};"));
    let dispatch = std::fs::read_to_string(core.join("tool_call_dispatch.rs")).unwrap();
    let dispatch = dispatch.split_whitespace().collect::<String>();
    assert!(dispatch.contains(".serve_sidekick_tool_yielding(call.arguments,caller,ctx.cancelled(),std::future::pending(),keepalive.as_deref(),)"));
    let tool = std::fs::read_to_string(core.join("sidekick_tool.rs")).unwrap();
    let production = tool
        .split("pub async fn serve_sidekick_tool_yielding(")
        .nth(1)
        .unwrap()
        .split("pub async fn serve_sidekick_tool_with_yield(")
        .next()
        .unwrap();
    assert!(production.contains("sidekick_lanes_runtime::LanesEngine::new("));
    assert!(production.contains("self.serve_sidekick_with_keepalive("));
    let runtime = std::fs::read_to_string(core.join("sidekick_lanes_runtime.rs")).unwrap();
    assert!(runtime.contains("impl SidekickEngine for LanesEngine"));
    assert!(runtime.contains("run_lanes(&backend"));
    let engine = std::fs::read_to_string(
        manifest_dir().join("../prefrontal-runners/src/sidekick/lanes/run.rs"),
    )
    .unwrap();
    assert!(engine.contains("pub async fn run_lanes<"));
}
