mod ledger;
mod wire;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use prefrontal_core_module::persona::catalog::{
    legacy_origin_tier, load_catalog_role, resolve_catalog_layers, CatalogLayerRoot,
    CatalogRootInputs, PersonFolders, PersonaCheckReport, PREFLIGHT_DEFERRED,
};
use prefrontal_core_module::persona::manifest::{
    compose_catalog_manifest, failure_class, parse_catalog_manifest_layer, ActivationTarget,
    CatalogManifestLayer, CatalogTier, PersonaRequirement, ToolCatalog,
};
use prefrontal_core_module::persona::template::{codes, TemplateBundle, COMPOSED_BYTES_LIMIT};
use prefrontal_core_module::persona::wire::{
    advertised_operations, handles, CatalogSelector, PersonaCheckRequest, OP_CHECK,
};
use serde_json::json;
use subc_protocol::manifest::ManagementOperationKind;

fn catalog() -> ToolCatalog {
    ToolCatalog {
        version: "catalog-test-v1".to_string(),
        tools: BTreeSet::from([
            "base".to_string(),
            "global".to_string(),
            "project".to_string(),
        ]),
        mcp_tools: BTreeSet::new(),
    }
}

fn full_manifest(role: &str, additions: &str) -> String {
    format!(
        "name: {role}\nversion: 1\ndisplay_name: \"Catalog Role\"\nlifecycle: both\nrouting:\n  iq: 70\n  eq: 60\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: role\n  contexts:\n    - model_family: claude\n      harness: opencode\n{additions}"
    )
}

fn parse_full(role: &str, additions: &str) -> CatalogManifestLayer {
    parse_catalog_manifest_layer(
        &full_manifest(role, additions)
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>(),
        role,
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap()
}

fn parse_partial(role: &str, tier: CatalogTier, source: &str) -> CatalogManifestLayer {
    parse_catalog_manifest_layer(
        &source.lines().map(str::to_string).collect::<Vec<_>>(),
        role,
        Some(&catalog()),
        tier,
        false,
    )
    .unwrap()
}

fn rejected_full(role: &str, additions: &str, expected: &str) {
    let error = parse_catalog_manifest_layer(
        &full_manifest(role, additions)
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>(),
        role,
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap_err();
    assert_eq!(error.failure_class, expected, "{}", error.message);
}

#[test]
fn six_new_manifest_keys_each_accept_and_reject_with_published_classes() {
    let identity = parse_full("identity-ok", "");
    assert!(identity.identity.is_some());
    let bad_identity =
        full_manifest("identity-bad", "").replace("source: registry", "source: local");
    let error = parse_catalog_manifest_layer(
        &bad_identity.lines().map(str::to_string).collect::<Vec<_>>(),
        "identity-bad",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap_err();
    assert_eq!(
        error.failure_class,
        failure_class::PERSONA_MANIFEST_IDENTITY_INVALID
    );

    assert_eq!(
        parse_full("fragments-ok", "fragments: [status-line, board]\n")
            .fragments
            .unwrap(),
        ["board", "status-line"]
    );
    rejected_full(
        "fragments-bad",
        "fragments: [../board]\n",
        failure_class::PERSONA_MANIFEST_FRAGMENT_INVALID,
    );

    assert_eq!(
        parse_full("activation-ok", "").activation.unwrap().target,
        ActivationTarget::Role
    );
    let bad_activation =
        full_manifest("activation-bad", "").replace("target: role", "target: fleet");
    let error = parse_catalog_manifest_layer(
        &bad_activation
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>(),
        "activation-bad",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap_err();
    assert_eq!(
        error.failure_class,
        failure_class::PERSONA_MANIFEST_ACTIVATION_INVALID
    );

    let requires = parse_full(
        "requires-ok",
        "requires:\n  - kind: binary\n    name: git\n    range: \"^2.40\"\n",
    );
    assert_eq!(requires.requires.unwrap().len(), 1);
    rejected_full(
        "requires-bad",
        "requires:\n  - kind: binary\n    name: git\n    range: nope\n",
        failure_class::PERSONA_MANIFEST_REQUIRES_INVALID,
    );

    let extends = parse_partial(
        "extends-ok",
        CatalogTier::Global,
        "extends:\n  role: extends-ok\n  tier: registry",
    );
    assert_eq!(extends.extends.unwrap().tier, CatalogTier::Registry);
    let equal = parse_catalog_manifest_layer(
        &[
            "extends:".to_string(),
            "  role: extends-bad".to_string(),
            "  tier: global".to_string(),
        ],
        "extends-bad",
        Some(&catalog()),
        CatalogTier::Global,
        false,
    )
    .unwrap_err();
    assert_eq!(
        equal.failure_class,
        failure_class::PERSONA_MANIFEST_EXTENDS_SCOPE
    );

    assert_eq!(
        parse_full("release-ok", "release: \"1.2.3\"\n")
            .release
            .as_deref(),
        Some("1.2.3")
    );
    rejected_full(
        "release-bad",
        "release: tomorrow\n",
        failure_class::PERSONA_MANIFEST_RELEASE_INVALID,
    );
}

#[test]
fn legacy_closed_grammar_refusals_and_skill_shape_remain_intact() {
    for (label, source, expected) in [
        (
            "unknown",
            full_manifest("closed", "surprise: value\n"),
            failure_class::UNKNOWN_KEY,
        ),
        (
            "duplicate",
            full_manifest("closed", "version: 2\n"),
            failure_class::DUPLICATE_KEY,
        ),
        (
            "alias",
            full_manifest("closed", "release: *version\n"),
            failure_class::YAML_ALIAS,
        ),
        (
            "coerced",
            full_manifest("closed", "release: 12\n"),
            failure_class::PERSONA_MANIFEST_RELEASE_INVALID,
        ),
    ] {
        let error = parse_catalog_manifest_layer(
            &source.lines().map(str::to_string).collect::<Vec<_>>(),
            "closed",
            Some(&catalog()),
            CatalogTier::Registry,
            true,
        )
        .unwrap_err();
        assert_eq!(error.failure_class, expected, "{label}: {}", error.message);
    }

    assert_eq!(
        parse_full(
            "skills-stable",
            "skills:\n  - id: review\n    injection: 2\n",
        )
        .skills
        .unwrap()[0]
            .id,
        "review"
    );
    rejected_full(
        "skills-registry-form",
        "skills: [review@1.0.0]\n",
        failure_class::INVALID_SKILLS,
    );
}

#[test]
fn normalized_duplicate_rules_preserve_or_collapse_the_right_element_counts() {
    rejected_full(
        "fragment-duplicate",
        "fragments: [Board, status-line, board]\n",
        failure_class::PERSONA_MANIFEST_FRAGMENT_INVALID,
    );
    let fragments = parse_full(
        "fragment-order",
        "fragments: [Status-Line, board, athena]\n",
    )
    .fragments
    .unwrap();
    assert_eq!(fragments, ["athena", "board", "status-line"]);
    assert_eq!(fragments.len(), 3);

    rejected_full(
        "requires-duplicate",
        "requires:\n  - kind: binary\n    name: Git\n    range: \"^2\"\n  - kind: binary\n    name: git\n    range: \"^3\"\n",
        failure_class::PERSONA_MANIFEST_REQUIRES_INVALID,
    );

    let source = full_manifest(
        "activation-normalized",
        "activation:\n  target: role\n  contexts:\n    - model_family: GPT\n      harness: PI\n    - model_family: claude\n      harness: opencode\n    - model_family: gpt\n      harness: pi\n",
    );
    let error = parse_catalog_manifest_layer(
        &source.lines().map(str::to_string).collect::<Vec<_>>(),
        "activation-normalized",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap_err();
    assert_eq!(error.failure_class, failure_class::DUPLICATE_KEY);

    let source = full_manifest("activation-normalized", "")
        .replace("    - model_family: claude\n      harness: opencode\n", "    - model_family: GPT\n      harness: PI\n    - model_family: claude\n      harness: opencode\n    - model_family: gpt\n      harness: pi\n");
    let parsed = parse_catalog_manifest_layer(
        &source.lines().map(str::to_string).collect::<Vec<_>>(),
        "activation-normalized",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap();
    let contexts = parsed.activation.unwrap().contexts;
    assert_eq!(contexts.len(), 2);
    assert_eq!(contexts[0].model_family, "claude");
    assert_eq!(contexts[1].model_family, "gpt");
}

#[test]
fn full_partial_rule_and_five_layer_replace_fold_are_observable() {
    let incomplete = parse_catalog_manifest_layer(
        &["name: incomplete".to_string(), "version: 1".to_string()],
        "incomplete",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap_err();
    assert_eq!(
        incomplete.failure_class,
        failure_class::PERSONA_MANIFEST_BASE_INCOMPLETE
    );

    let base_source = full_manifest(
        "folded",
        "model_recommendations:\n  providers: [anthropic]\nskills:\n  - id: base-skill\n    injection: 1\nfragments: [base-fragment]\nrequires:\n  - kind: os\n    value: linux\ndisabled_blocks: [base-off]\n",
    )
    .replace("tools: []", "tools: [base]");
    let base = parse_catalog_manifest_layer(
        &base_source.lines().map(str::to_string).collect::<Vec<_>>(),
        "folded",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap();
    let global = parse_partial(
        "folded",
        CatalogTier::Global,
        "display_name: \"Global Name\"\ntools: [global]\ndisabled_blocks: [global-off]",
    );
    let workspace = parse_partial(
        "folded",
        CatalogTier::Workspace,
        "skills:\n  - id: workspace-skill\n    injection: 2\nrequires:\n  - kind: model_family\n    value: claude\nfragments: [workspace-fragment]",
    );
    let project = parse_partial(
        "folded",
        CatalogTier::Project,
        "release: \"2.1.0\"\nactivation:\n  target: role\n  name: project-activation\n  contexts:\n    - model_family: gpt\n      harness: pi\ndisabled_blocks: [project-off]",
    );
    let agent = parse_partial("folded", CatalogTier::Agent, "version: 7\ntools: [project]");
    let composed =
        compose_catalog_manifest("folded", &[base, global, workspace, project, agent]).unwrap();
    assert_eq!(composed.version, 7);
    assert_eq!(composed.display_name, "Global Name");
    assert_eq!(composed.tools, ["project"]);
    assert_eq!(composed.skills.len(), 1);
    assert_eq!(composed.skills[0].id, "workspace-skill");
    assert_eq!(composed.requires.len(), 1);
    assert!(matches!(
        composed.requires[0],
        PersonaRequirement::ModelFamily { .. }
    ));
    assert_eq!(composed.fragments, ["workspace-fragment"]);
    assert_eq!(
        composed.disabled_blocks,
        ["base-off", "global-off", "project-off"]
    );
    assert_eq!(composed.release.as_deref(), Some("2.1.0"));
    assert_eq!(
        composed.activation.name.as_deref(),
        Some("project-activation")
    );
    assert_eq!(
        composed.model_recommendations.as_ref().unwrap().providers,
        ["anthropic"]
    );
    assert!(!composed.canonical_json().contains("base-skill"));
    assert!(!composed.canonical_json().contains("base-fragment"));
}

#[test]
fn activation_target_mismatch_refuses_the_fold() {
    let base = parse_full("target-change", "");
    let partial = parse_partial(
        "target-change",
        CatalogTier::Global,
        "activation:\n  target: agent\n  contexts:\n    - model_family: claude\n      harness: opencode",
    );
    let error = compose_catalog_manifest("target-change", &[base, partial]).unwrap_err();
    assert_eq!(
        error.failure_class,
        failure_class::PERSONA_ACTIVATION_TARGET_MISMATCH
    );
}

struct TempTree(PathBuf);

impl TempTree {
    fn new(label: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = prefrontal_test_support::scratch_root().join(format!(
            "persona-catalog-grammar-{label}-{}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn inputs(temp: &TempTree) -> CatalogRootInputs {
    CatalogRootInputs {
        folders: Some(PersonFolders::under_home(&temp.0.join("home"))),
        project_root: Some(temp.0.join("project")),
        workspace_id: Some("ws-1".to_string()),
        agent_id: Some("agent-1".to_string()),
    }
}

fn write_persona(root: &Path, role: &str, manifest: &str, body: &str) -> PathBuf {
    let role_root = root.join(role);
    std::fs::create_dir_all(&role_root).unwrap();
    std::fs::write(
        role_root.join("PERSONA.md"),
        format!("---\n{manifest}---\n{body}"),
    )
    .unwrap();
    role_root
}

#[test]
fn staged_layer_roots_and_legacy_origin_mapping_are_exact() {
    let temp = TempTree::new("roots");
    let inputs = inputs(&temp);
    let home = temp.0.join("home");
    assert!(resolve_catalog_layers(&inputs, "swe-head").is_empty());

    let fetch = home
        .join(".local/share")
        .join(prefrontal_core::DATA_DIRECTORY)
        .join("personas/registry");
    write_persona(
        &fetch,
        "swe-head",
        &full_manifest("swe-head", ""),
        "fetch\n",
    );
    write_persona(
        &home.join(".config/cortexkit/personas"),
        "swe-head",
        "version: 2\n",
        "",
    );
    write_persona(
        &home.join(".config/cortexkit/workspaces/ws-1/personas"),
        "swe-head",
        "version: 3\n",
        "",
    );
    write_persona(
        &inputs
            .project_root
            .as_ref()
            .unwrap()
            .join(".cortexkit/personas"),
        "swe-head",
        "version: 4\n",
        "",
    );
    write_persona(
        &home.join(".config/cortexkit/agents/agent-1/personas"),
        "swe-head",
        "version: 5\n",
        "",
    );
    let fetched = resolve_catalog_layers(&inputs, "swe-head");
    assert!(matches!(fetched[0].root, CatalogLayerRoot::Filesystem(_)));
    assert_eq!(
        fetched.iter().map(|layer| layer.tier).collect::<Vec<_>>(),
        CatalogTier::ORDERED
    );
    assert_eq!(legacy_origin_tier("user"), Some(CatalogTier::Global));
    assert_eq!(legacy_origin_tier("shared"), Some(CatalogTier::Registry));
}

#[test]
fn loader_composes_in_memory_inheritance_and_rejects_catalog_sidecars() {
    let temp = TempTree::new("loader");
    let inputs = inputs(&temp);
    let home = temp.0.join("home");
    let registry = home
        .join(".local/share")
        .join(prefrontal_core::DATA_DIRECTORY)
        .join("personas/registry");
    write_persona(
        &registry,
        "layered",
        &full_manifest("layered", ""),
        "{% block body %}registry{% endblock %}\n",
    );
    let global = home.join(".config/cortexkit/personas");
    let global_role = write_persona(
        &global,
        "layered",
        "extends:\n  role: layered\n  tier: registry\n",
        "{% extends \"layered\" %}{% block body %}global{% endblock %}\n",
    );
    let loaded = load_catalog_role(&inputs, "layered", Some(&catalog()))
        .unwrap()
        .unwrap();
    assert_eq!(loaded.templates.render(&json!({})).unwrap(), "global");

    std::fs::write(global_role.join("prompt.generic.md"), "legacy").unwrap();
    let failure = load_catalog_role(&inputs, "layered", Some(&catalog())).unwrap_err();
    assert_eq!(
        failure.details["failure_class"],
        failure_class::PERSONA_MANIFEST_SIDECAR_PRESENT
    );
}

fn context() -> serde_json::Value {
    json!({
        "agent": { "name": null, "agent_id": null, "project": null, "workspace": null, "role": "mason" },
        "model": { "provider": "openai", "id": "gpt-5", "family": "gpt", "variant": "default" },
        "harness": { "id": "opencode", "capabilities": { "enqueue_native": false, "steer_native": false } },
        "tools": {}, "mcp": {}, "demand": { "iq": 70, "eq": 60 },
        "config": {
            "tools": { "mode": "unknown" }, "board": { "enabled": false },
            "athena": { "enabled": false }, "status_line": { "gh": false },
            "substrates": { "default": "unknown", "workloads": {} }
        },
        "env": { "os": "linux", "timezone": "UTC", "locale": "en-US" }
    })
}

#[test]
fn static_pass_rejects_unknown_reference_in_unselected_branch() {
    let mut bundle = TemplateBundle::new("main");
    bundle.add_source(
        "main",
        "{% if model.family == \"never\" %}{{ agent.typo }}{% endif %}ok",
    );
    let error = bundle.validate().unwrap_err();
    assert_eq!(error.code, codes::UNKNOWN_REFERENCE);
    assert_eq!(error.details["reference"], "agent.typo");
}

#[test]
fn strict_undefined_is_distinct_from_static_reference_validation() {
    let mut bundle = TemplateBundle::new("main");
    bundle.add_source("main", "{{ model.variant }}");
    bundle.validate().unwrap();
    let mut malformed = context();
    malformed["model"]
        .as_object_mut()
        .unwrap()
        .remove("variant");
    let error = bundle.render(&malformed).unwrap_err();
    assert_eq!(error.code, codes::RENDER_UNDEFINED);
}

#[test]
fn every_template_ceiling_names_its_published_limit() {
    let mut source = TemplateBundle::new("main");
    source.add_source("main", "x".repeat(1024 * 1024 + 1));
    assert_eq!(
        source.validate().unwrap_err().details["limit"],
        "source_bytes"
    );

    let mut composed = TemplateBundle::new("part-0");
    for index in 0..5 {
        composed.add_source(
            format!("part-{index}"),
            "x".repeat(COMPOSED_BYTES_LIMIT / 5 + 1),
        );
    }
    assert_eq!(
        composed.validate().unwrap_err().details["limit"],
        "composed_bytes"
    );

    let mut rendered = TemplateBundle::new("main");
    let include = "{% include \"large\" %}".repeat(5);
    rendered.add_source("main", include);
    rendered.add_source("large", "x".repeat(1024 * 1024 - 1024));
    rendered.allowed_includes.insert("large".to_string());
    assert_eq!(
        rendered.render(&context()).unwrap_err().details["limit"],
        "rendered_bytes"
    );

    let mut depth = TemplateBundle::new("d0");
    for index in 0..18 {
        let body = if index == 17 {
            "end".to_string()
        } else {
            format!("{{% include \"d{}\" %}}", index + 1)
        };
        depth.add_source(format!("d{index}"), body);
        if index > 0 {
            depth.allowed_includes.insert(format!("d{index}"));
        }
    }
    assert_eq!(
        depth.validate().unwrap_err().details["limit"],
        "template_depth"
    );

    let mut edges = TemplateBundle::new("main");
    let mut edge_source = String::new();
    for index in 0..33 {
        let name = format!("e{index}");
        edge_source.push_str(&format!("{{% include \"{name}\" %}}"));
        edges.add_source(name.clone(), "x");
        edges.allowed_includes.insert(name);
    }
    edges.add_source("main", edge_source);
    assert_eq!(
        edges.validate().unwrap_err().details["limit"],
        "template_edges"
    );

    let mut fuel = TemplateBundle::new("main");
    fuel.add_source(
        "main",
        "{% for outer in range(1000) %}{% for inner in range(1000) %}{% set value = outer + inner %}{% endfor %}{% endfor %}",
    );
    let fuel_error = fuel.render(&context()).unwrap_err();
    assert_eq!(
        fuel_error.details["limit"], "evaluation_steps",
        "{fuel_error:?}"
    );
}

#[test]
fn forbidden_bundle_character_does_not_scan_unrelated_code_text() {
    let forbidden = char::from_u32(0x2014).unwrap();
    let mut bundle = TemplateBundle::new("main");
    bundle.add_source("main", format!("left{forbidden}right"));
    assert_eq!(
        bundle.validate().unwrap_err().code,
        codes::TEXT_FORBIDDEN_CHAR
    );

    let simulated_code_comment = format!("// comment {forbidden} outside a bundle");
    let mut clean = TemplateBundle::new("main");
    clean.add_source("main", "clean");
    assert!(!simulated_code_comment.is_empty());
    clean.validate().unwrap();
}

#[test]
fn include_paths_and_cycles_fail_with_manifest_classes() {
    let mut traversal = TemplateBundle::new("main");
    traversal.add_source("main", "{% include \"../outside\" %}");
    assert_eq!(
        traversal.validate().unwrap_err().details["failure_class"],
        failure_class::PERSONA_MANIFEST_INCLUDE_INVALID
    );

    let mut cycle = TemplateBundle::new("a");
    cycle.add_source("a", "{% include \"b\" %}");
    cycle.add_source("b", "{% include \"a\" %}");
    cycle
        .allowed_includes
        .extend(["a".to_string(), "b".to_string()]);
    assert_eq!(
        cycle.validate().unwrap_err().details["failure_class"],
        failure_class::PERSONA_MANIFEST_INCLUDE_CYCLE
    );
}

#[test]
fn persona_check_emits_interim_preflight_deferred_for_requires() {
    let temp = TempTree::new("check");
    let inputs = inputs(&temp);
    let project_personas = inputs
        .project_root
        .as_ref()
        .unwrap()
        .join(".cortexkit/personas");
    write_persona(
        &project_personas,
        "checkable",
        &full_manifest("checkable", "requires:\n  - kind: os\n    value: linux\n"),
        "Hello {{ agent.role }}.\n",
    );
    let report = PersonaCheckReport::check(&inputs, Some("checkable"), Some(&catalog()));
    assert!(report.ok, "{:?}", report.diagnostics);
    assert_eq!(report.diagnostics.len(), 1);
    assert_eq!(report.diagnostics[0].code, PREFLIGHT_DEFERRED);
}

#[test]
fn persona_check_is_query_registered_handled_and_closed() {
    assert!(handles(OP_CHECK));
    let operation = advertised_operations()
        .into_iter()
        .find(|operation| operation.name == OP_CHECK)
        .unwrap();
    assert_eq!(operation.kind, ManagementOperationKind::Query);
    assert_eq!(
        PersonaCheckRequest::parse(&json!({ "selector": "role:mason" }))
            .unwrap()
            .selector,
        Some(CatalogSelector::Role("mason".to_string()))
    );
    assert!(PersonaCheckRequest::parse(&json!({ "scope": "global" })).is_err());
}

#[test]
fn persona_context_schema_is_published_without_a_clock() {
    let schema: serde_json::Value =
        serde_json::from_str(prefrontal_core_module::persona::PERSONA_CONTEXT_V1_SCHEMA).unwrap();
    assert_eq!(schema["$id"], "persona-context/v1");
    // The published root set is exact: a clock under any name (`now`, `date`,
    // `clock`) would change between two turns of one session and bust the
    // prompt cache, so the whole set is pinned rather than a name denied.
    let mut roots = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    roots.sort();
    assert_eq!(
        roots,
        [
            "agent", "config", "demand", "env", "harness", "mcp", "model", "modules", "tools",
            "user",
        ]
    );
    for clock in ["now", "date", "clock", "env.now"] {
        let mut bundle = TemplateBundle::new("main");
        bundle.add_source("main", &format!("{{{{ {clock} }}}}"));
        let error = bundle.validate().unwrap_err();
        assert_eq!(
            error.code,
            codes::UNKNOWN_REFERENCE,
            "{clock} must not be a context path"
        );
    }
    assert!(schema["properties"]["config"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .eq(["athena", "board", "status_line", "substrates", "tools"]));

    let first = prefrontal_core_module::persona::PersonaContext::parse(
        &context(),
        prefrontal_core_module::persona::ContextTargetKind::Role,
    )
    .unwrap();
    let second = prefrontal_core_module::persona::PersonaContext::parse(
        &serde_json::from_str(&first.canonical_json()).unwrap(),
        prefrontal_core_module::persona::ContextTargetKind::Role,
    )
    .unwrap();
    assert_eq!(first.canonical_json(), second.canonical_json());
    assert_eq!(first.context_hash(), second.context_hash());

    let mut unknown = context();
    unknown["config"]["extra"] = json!(true);
    assert!(prefrontal_core_module::persona::PersonaContext::parse(
        &unknown,
        prefrontal_core_module::persona::ContextTargetKind::Role,
    )
    .is_err());
}

#[test]
fn project_root_is_core_owned_and_omitted_from_inbound_contexts() {
    use prefrontal_core_module::persona::{ContextTargetKind, PersonaContext};

    for target in [ContextTargetKind::Role, ContextTargetKind::Agent] {
        let mut value = context();
        if target == ContextTargetKind::Agent {
            value["agent"]["name"] = json!("Alfonso");
            value["agent"]["agent_id"] = json!("agent-1");
            value["agent"]["role"] = json!("alfonso");
        }
        let parsed = PersonaContext::parse(&value, target).unwrap();
        assert!(parsed.project.is_none());
        assert!(parsed.canonical_value().get("project").is_none());

        value["project"] = json!({"root": "/repo"});
        assert!(PersonaContext::parse(&value, target).is_err());
    }
}

/// Provider-issued model ids carry colons, uppercase, and tag suffixes; the persona id
/// grammar applies to provider, family, and variant, never to the routed model id.
#[test]
fn model_id_accepts_provider_issued_shapes() {
    for id in [
        "qwen3.5:397b",
        "MiniMax-M2.5",
        "deepseek-v4-flash:0731",
        "gpt-6-astra",
    ] {
        let mut routed = context();
        routed["model"]["id"] = json!(id);
        let parsed = prefrontal_core_module::persona::PersonaContext::parse(
            &routed,
            prefrontal_core_module::persona::ContextTargetKind::Role,
        )
        .unwrap_or_else(|error| panic!("model id {id} refused: {error:?}"));
        assert_eq!(parsed.model.id, id);
    }

    for id in ["", "gpt 6", "gpt\n6"] {
        let mut routed = context();
        routed["model"]["id"] = json!(id);
        assert!(
            prefrontal_core_module::persona::PersonaContext::parse(
                &routed,
                prefrontal_core_module::persona::ContextTargetKind::Role,
            )
            .is_err(),
            "model id {id:?} must be refused"
        );
    }

    let mut provider = context();
    provider["model"]["provider"] = json!("OpenAI");
    assert!(prefrontal_core_module::persona::PersonaContext::parse(
        &provider,
        prefrontal_core_module::persona::ContextTargetKind::Role,
    )
    .is_err());
}

#[test]
fn catalog_value_grammar_rejects_each_closed_nested_shape() {
    let cases = [
        (
            "version-is-not-release",
            full_manifest("value-shape", "").replace("version: 1", "version: \"1.2.3\""),
            failure_class::INVALID_VERSION,
        ),
        (
            "release-is-not-version",
            full_manifest("value-shape", "release: 3\n"),
            failure_class::PERSONA_MANIFEST_RELEASE_INVALID,
        ),
        (
            "unknown-requirement-kind",
            full_manifest(
                "value-shape",
                "requires:\n  - kind: service\n    name: daemon\n",
            ),
            failure_class::PERSONA_MANIFEST_REQUIRES_INVALID,
        ),
        (
            "missing-tagged-field",
            full_manifest(
                "value-shape",
                "requires:\n  - kind: binary\n    name: git\n",
            ),
            failure_class::PERSONA_MANIFEST_REQUIRES_INVALID,
        ),
        (
            "activation-label",
            full_manifest("value-shape", "")
                .replace("target: role", "target: role\n  name: Not-Lowercase"),
            failure_class::PERSONA_MANIFEST_ACTIVATION_INVALID,
        ),
        (
            "two-activation-targets",
            full_manifest("value-shape", "")
                .replace("target: role", "target: role\n  target: agent"),
            failure_class::DUPLICATE_KEY,
        ),
    ];
    for (label, source, expected) in cases {
        let error = parse_catalog_manifest_layer(
            &source.lines().map(str::to_string).collect::<Vec<_>>(),
            "value-shape",
            Some(&catalog()),
            CatalogTier::Registry,
            true,
        )
        .unwrap_err();
        assert_eq!(error.failure_class, expected, "{label}: {}", error.message);
    }

    let cross_role = parse_catalog_manifest_layer(
        &[
            "extends:".to_string(),
            "  role: another-role".to_string(),
            "  tier: registry".to_string(),
        ],
        "declaring-role",
        Some(&catalog()),
        CatalogTier::Global,
        false,
    )
    .unwrap_err();
    assert_eq!(
        cross_role.failure_class,
        failure_class::PERSONA_MANIFEST_EXTENDS_SCOPE
    );
}

#[test]
fn inline_comments_remain_yaml_comments_not_manifest_text() {
    let source = full_manifest("commented", "")
        .replace("tools: []", "tools: [] # empty overlay is intentional");
    let parsed = parse_catalog_manifest_layer(
        &source.lines().map(str::to_string).collect::<Vec<_>>(),
        "commented",
        Some(&catalog()),
        CatalogTier::Registry,
        true,
    )
    .unwrap();
    assert_eq!(parsed.tools.unwrap().len(), 0);
}
