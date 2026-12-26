//! Contract fixtures for the persona loader, manifest parser, and prompt
//! selectors.
//!
//! Covers layering and reload, schema validation, the variant matrix, and typed
//! selectors and recommendations.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use prefrontal_core_module::persona::{
    failure_class, load_personas, parse_prompt_filename, select_prompt, Lifecycle, PersonaLayer,
    PersonaLoadReport, PromptSelector, SeatedModelIdentity, ToolCatalog,
};

// ---------------------------------------------------------------------------
// Fixture helpers
// ---------------------------------------------------------------------------

struct TempLayers {
    root: PathBuf,
}

impl TempLayers {
    fn new(label: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-contract-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    fn layer_dir(&self, origin: &str) -> PathBuf {
        self.root.join(origin)
    }

    /// Layers in precedence order: project > user > shared.
    fn layers(&self) -> Vec<PersonaLayer> {
        ["project", "user", "shared"]
            .into_iter()
            .map(|origin| PersonaLayer {
                directory: self.layer_dir(origin),
                origin: origin.to_string(),
            })
            .collect()
    }
}

impl Drop for TempLayers {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn catalog() -> ToolCatalog {
    ToolCatalog {
        version: "test-1".to_string(),
        tools: BTreeSet::from(["edit".to_string(), "read".to_string(), "room".to_string()]),
        mcp_tools: BTreeSet::new(),
    }
}

fn valid_manifest(id: &str) -> String {
    format!(
        "---\nname: {id}\nversion: 1\ndisplay_name: \"Test Persona\"\nlifecycle: seat\nrouting:\n  iq: 50\n  eq: 40\ntools: [edit]\n---\nBase prompt body.\n"
    )
}

fn write_bundle(layer_dir: &Path, id: &str, persona_md: &str) -> PathBuf {
    let bundle = layer_dir.join(id);
    std::fs::create_dir_all(&bundle).unwrap();
    std::fs::write(bundle.join("PERSONA.md"), persona_md).unwrap();
    bundle
}

fn write_sidecar(bundle: &Path, name: &str, content: &str) {
    std::fs::write(bundle.join(name), content).unwrap();
}

fn load(fixture: &TempLayers) -> PersonaLoadReport {
    load_personas(&fixture.layers(), Some(&catalog()))
}

// ---------------------------------------------------------------------------
// Layering and reload
// ---------------------------------------------------------------------------

#[test]
fn layer_precedence_is_project_over_user_over_shared() {
    // Table: which layers hold the id -> which layer must win.
    let cases: &[(&[&str], &str)] = &[
        (&["project", "user", "shared"], "project"),
        (&["user", "shared"], "user"),
        (&["shared"], "shared"),
        (&["project", "shared"], "project"),
    ];
    for (populated, expected_winner) in cases {
        let fixture = TempLayers::new("precedence");
        for origin in *populated {
            let manifest = valid_manifest("helper");
            let bundle = write_bundle(&fixture.layer_dir(origin), "helper", &manifest);
            // Distinct body marker per layer so the winner is provable.
            std::fs::write(
                bundle.join("PERSONA.md"),
                manifest.replace("Base prompt body.", &format!("Body from {origin}.")),
            )
            .unwrap();
        }
        let report = load(&fixture);
        let bundle = report.persona("helper").unwrap_or_else(|| {
            panic!(
                "helper missing for populated={populated:?}: {:?}",
                report.errors
            )
        });
        assert_eq!(bundle.layer, *expected_winner, "populated={populated:?}");
        assert!(
            bundle
                .base_prompt
                .contains(&format!("Body from {expected_winner}.")),
            "winning content must come from {expected_winner}"
        );
        assert!(report.errors.is_empty());
    }
}

#[test]
fn bundle_added_after_a_load_is_visible_on_the_next_load() {
    let fixture = TempLayers::new("reload");
    write_bundle(
        &fixture.layer_dir("project"),
        "first",
        &valid_manifest("first"),
    );

    let before = load(&fixture);
    assert!(before.persona("first").is_some());
    assert!(before.persona("second").is_none());

    // No restart, no cache invalidation call: the next load must see it.
    write_bundle(
        &fixture.layer_dir("user"),
        "second",
        &valid_manifest("second"),
    );
    let after = load(&fixture);
    assert!(after.persona("first").is_some());
    assert!(after.persona("second").is_some());
}

#[test]
fn malformed_winner_is_reported_and_never_falls_back_to_a_lower_layer() {
    let fixture = TempLayers::new("no-fallback");
    // Project copy is malformed (unknown key); user copy is fully valid.
    let malformed =
        valid_manifest("guru").replace("tools: [edit]", "tools: [edit]\nsurprise: value");
    let winner_path = write_bundle(&fixture.layer_dir("project"), "guru", &malformed);
    write_bundle(&fixture.layer_dir("user"), "guru", &valid_manifest("guru"));

    let report = load(&fixture);
    // The id is excluded entirely: the valid user copy must NOT be exposed.
    assert!(report.persona("guru").is_none());
    let error = report.error_for("guru").expect("named error for guru");
    assert_eq!(error.persona_id, "guru");
    assert_eq!(error.failure_class, failure_class::UNKNOWN_KEY);
    assert_eq!(error.source_path, winner_path);
    assert_eq!(error.layer, "project");
}

// ---------------------------------------------------------------------------
// Schema validation: each failure class, each excluding only its id
// ---------------------------------------------------------------------------

#[test]
fn schema_violations_are_rejected_with_named_classes_and_isolated() {
    // (label, bundle dir id, PERSONA.md content, expected failure class)
    let cases: &[(&str, &str, String, &str)] = &[
        (
            "name mismatch",
            "alpha",
            valid_manifest("other-name"),
            failure_class::NAME_MISMATCH,
        ),
        (
            "array lifecycle",
            "alpha",
            valid_manifest("alpha").replace("lifecycle: seat", "lifecycle: [seat]"),
            failure_class::INVALID_LIFECYCLE,
        ),
        (
            "invalid lifecycle string",
            "alpha",
            valid_manifest("alpha").replace("lifecycle: seat", "lifecycle: permanent"),
            failure_class::INVALID_LIFECYCLE,
        ),
        (
            "routing iq out of range",
            "alpha",
            valid_manifest("alpha").replace("iq: 50", "iq: 101"),
            failure_class::INVALID_ROUTING,
        ),
        (
            "routing eq negative",
            "alpha",
            valid_manifest("alpha").replace("eq: 4", "eq: -1"),
            failure_class::INVALID_ROUTING,
        ),
        (
            "routing missing eq",
            "alpha",
            valid_manifest("alpha").replace("\n  eq: 4", ""),
            failure_class::INVALID_ROUTING,
        ),
        (
            "routing unknown nested key",
            "alpha",
            valid_manifest("alpha").replace("eq: 4", "eq: 4\n  speed: 3"),
            failure_class::UNKNOWN_KEY,
        ),
        (
            "unknown top-level key",
            "alpha",
            valid_manifest("alpha").replace("tools: [edit]", "tools: [edit]\ncolor: blue"),
            failure_class::UNKNOWN_KEY,
        ),
        (
            "duplicate mapping key",
            "alpha",
            valid_manifest("alpha").replace("version: 1", "version: 1\nversion: 2"),
            failure_class::DUPLICATE_KEY,
        ),
        (
            "yaml alias",
            "alpha",
            valid_manifest("alpha")
                .replace("display_name: \"Test Persona\"", "display_name: *anchor"),
            failure_class::YAML_ALIAS,
        ),
        (
            "missing required field",
            "alpha",
            valid_manifest("alpha").replace("display_name: \"Test Persona\"\n", ""),
            failure_class::MISSING_REQUIRED_FIELD,
        ),
        (
            "implicit scalar coercion",
            "alpha",
            valid_manifest("alpha").replace("display_name: \"Test Persona\"", "display_name: true"),
            failure_class::SCALAR_COERCION,
        ),
        (
            "version zero",
            "alpha",
            valid_manifest("alpha").replace("version: 1", "version: 0"),
            failure_class::INVALID_VERSION,
        ),
        (
            "version quoted",
            "alpha",
            valid_manifest("alpha").replace("version: 1", "version: \"1\""),
            failure_class::INVALID_VERSION,
        ),
        (
            "unknown tool",
            "alpha",
            valid_manifest("alpha").replace("tools: [edit]", "tools: [edit, teleport]"),
            failure_class::UNKNOWN_TOOL,
        ),
        (
            "duplicate normalized tool",
            "alpha",
            valid_manifest("alpha").replace("tools: [edit]", "tools: [edit, \"Edit\"]"),
            failure_class::DUPLICATE_TOOL,
        ),
        (
            "tools not a list",
            "alpha",
            valid_manifest("alpha").replace("tools: [edit]", "tools: edit"),
            failure_class::INVALID_TOOLS,
        ),
        (
            "duplicate skills",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nskills:\n  - id: helper\n    injection: 1\n  - id: helper\n    injection: 2",
            ),
            failure_class::DUPLICATE_SKILL,
        ),
        (
            "invalid injection level",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nskills:\n  - id: helper\n    injection: 3",
            ),
            failure_class::INVALID_INJECTION,
        ),
        (
            "skills entry unknown key",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nskills:\n  - id: helper\n    injection: 1\n    color: red",
            ),
            failure_class::UNKNOWN_KEY,
        ),
        (
            "recommendations unknown key",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nmodel_recommendations:\n  models: [openai/gpt-5]\n  price: low",
            ),
            failure_class::UNKNOWN_KEY,
        ),
        (
            "duplicate normalized recommendation",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nmodel_recommendations:\n  providers: [openai, \"OpenAI\"]",
            ),
            failure_class::DUPLICATE_RECOMMENDATION,
        ),
        (
            "model recommendation without provider",
            "alpha",
            valid_manifest("alpha").replace(
                "tools: [edit]",
                "tools: [edit]\nmodel_recommendations:\n  models: [gpt-5]",
            ),
            failure_class::INVALID_RECOMMENDATION,
        ),
        (
            "empty prompt body",
            "alpha",
            valid_manifest("alpha").replace("Base prompt body.\n", "   \n"),
            failure_class::EMPTY_PROMPT,
        ),
        (
            "invalid persona id",
            "Bad_Upper",
            valid_manifest("Bad_Upper"),
            failure_class::PERSONA_ID_INVALID,
        ),
        (
            "untyped prompt sidecar name",
            "alpha",
            valid_manifest("alpha"),
            failure_class::UNTYPED_PROMPT_SIDECAR,
        ),
    ];

    for (label, dir_id, manifest, expected_class) in cases {
        let fixture = TempLayers::new("schema");
        let bundle = write_bundle(&fixture.layer_dir("project"), dir_id, manifest);
        if *label == "untyped prompt sidecar name" {
            write_sidecar(&bundle, "prompt.gpt.md", "Untyped variant.\n");
        }
        // A valid sibling proves the failure is isolated to the affected id.
        write_bundle(
            &fixture.layer_dir("project"),
            "bystander",
            &valid_manifest("bystander"),
        );

        let report = load(&fixture);
        assert!(
            report.persona(dir_id).is_none(),
            "case `{label}` must exclude `{dir_id}`"
        );
        let error = report
            .error_for(dir_id)
            .unwrap_or_else(|| panic!("case `{label}` must report an error for `{dir_id}`"));
        assert_eq!(
            error.failure_class, *expected_class,
            "case `{label}`: unexpected failure class ({})",
            error.message
        );
        assert!(
            report.persona("bystander").is_some(),
            "case `{label}` must not exclude the valid bystander persona"
        );
    }
}

#[test]
fn tool_catalog_unavailability_is_reported_without_guessing() {
    let fixture = TempLayers::new("catalog");
    write_bundle(
        &fixture.layer_dir("project"),
        "needs-tools",
        &valid_manifest("needs-tools"),
    );
    let report = load_personas(&fixture.layers(), None);
    assert!(report.persona("needs-tools").is_none());
    let error = report.error_for("needs-tools").unwrap();
    assert_eq!(error.failure_class, failure_class::TOOL_CATALOG_UNAVAILABLE);
}

#[test]
fn valid_manifest_round_trips_with_declared_order_preserved() {
    let fixture = TempLayers::new("roundtrip");
    let manifest = concat!(
        "---\n",
        "name: full\n",
        "version: 3\n",
        "display_name: \"Full Persona\"\n",
        "lifecycle: both\n",
        "routing:\n",
        "  iq: 90\n",
        "  eq: 10\n",
        "tools:\n",
        "  - room\n",
        "  - edit\n",
        "  - read\n",
        "model_recommendations:\n",
        "  models: [openai/gpt-5, anthropic/claude-opus-4]\n",
        "  providers: [anthropic]\n",
        "  families: [claude, gpt]\n",
        "skills:\n",
        "  - id: zebra-skill\n",
        "    injection: 2\n",
        "  - id: apple-skill\n",
        "    injection: 0\n",
        "---\n",
        "Full body.\n",
    );
    write_bundle(&fixture.layer_dir("project"), "full", manifest);

    let report = load(&fixture);
    let bundle = report
        .persona("full")
        .unwrap_or_else(|| panic!("full persona must load: {:?}", report.errors));
    let m = &bundle.manifest;
    assert_eq!(m.name, "full");
    assert_eq!(m.version, 3);
    assert_eq!(m.display_name, "Full Persona");
    assert_eq!(m.lifecycle, Lifecycle::Both);
    assert_eq!((m.routing.iq, m.routing.eq), (90, 10));
    // Declared order is preserved everywhere: tools, recommendations, skills.
    assert_eq!(m.tools, vec!["room", "edit", "read"]);
    let recs = m.model_recommendations.as_ref().unwrap();
    assert_eq!(recs.models, vec!["openai/gpt-5", "anthropic/claude-opus-4"]);
    assert_eq!(recs.providers, vec!["anthropic"]);
    assert_eq!(recs.families, vec!["claude", "gpt"]);
    assert_eq!(
        m.skills
            .iter()
            .map(|s| (s.id.as_str(), s.injection))
            .collect::<Vec<_>>(),
        vec![("zebra-skill", 2), ("apple-skill", 0)]
    );
}

// ---------------------------------------------------------------------------
// Variant matrix: exact > provider > family > generic sidecar > base
// ---------------------------------------------------------------------------

fn variant_bundle(fixture: &TempLayers, with_generic: bool) -> PathBuf {
    let bundle = write_bundle(
        &fixture.layer_dir("project"),
        "matrix",
        &valid_manifest("matrix"),
    );
    write_sidecar(&bundle, "prompt.model.openai--gpt-5.md", "MODEL PROMPT\n");
    write_sidecar(&bundle, "prompt.provider.openai.md", "PROVIDER PROMPT\n");
    write_sidecar(&bundle, "prompt.family.gpt.md", "FAMILY PROMPT\n");
    if with_generic {
        write_sidecar(&bundle, "prompt.generic.md", "GENERIC PROMPT\n");
    }
    bundle
}

fn seated(provider: &str, model: &str, family: Option<&str>) -> SeatedModelIdentity {
    SeatedModelIdentity {
        provider_id: provider.to_string(),
        model_id: model.to_string(),
        grand_family_id: family.map(str::to_string),
    }
}

#[test]
fn variant_resolution_prefers_exact_model_then_provider_then_family_then_generic() {
    let fixture = TempLayers::new("matrix");
    variant_bundle(&fixture, true);
    let report = load(&fixture);
    let bundle = report.persona("matrix").unwrap();

    let cases = [
        (
            seated("openai", "gpt-5", Some("gpt")),
            "model:openai/gpt-5",
            "MODEL PROMPT\n",
        ),
        (
            seated("openai", "gpt-4", Some("gpt")),
            "provider:openai",
            "PROVIDER PROMPT\n",
        ),
        (
            seated("azure", "gpt-4", Some("gpt")),
            "family:gpt",
            "FAMILY PROMPT\n",
        ),
        (
            seated("anthropic", "claude-4", Some("claude")),
            "generic",
            "GENERIC PROMPT\n",
        ),
        // Unknown family facts never satisfy a family selector.
        (
            seated("azure", "gpt-4", None),
            "generic",
            "GENERIC PROMPT\n",
        ),
    ];
    for (identity, expected_variant, expected_content) in cases {
        let selected = select_prompt(&bundle.prompt_variants, &bundle.base_prompt, &identity);
        assert_eq!(selected.variant, expected_variant, "identity {identity:?}");
        assert_eq!(selected.content, expected_content, "identity {identity:?}");
    }
}

#[test]
fn variant_resolution_falls_back_to_base_body_without_a_generic_sidecar() {
    let fixture = TempLayers::new("matrix-base");
    variant_bundle(&fixture, false);
    let report = load(&fixture);
    let bundle = report.persona("matrix").unwrap();

    let selected = select_prompt(
        &bundle.prompt_variants,
        &bundle.base_prompt,
        &seated("anthropic", "claude-4", Some("claude")),
    );
    assert_eq!(selected.variant, "base");
    assert!(selected.content.contains("Base prompt body."));
}

#[test]
fn variant_matching_normalizes_case_on_both_sides() {
    let fixture = TempLayers::new("normalize");
    let bundle_dir = write_bundle(
        &fixture.layer_dir("project"),
        "normal",
        &valid_manifest("normal"),
    );
    // Mixed-case filename must normalize to the same typed selector.
    write_sidecar(
        &bundle_dir,
        "Prompt.Provider.OpenAI.md",
        "PROVIDER PROMPT\n",
    );
    let report = load(&fixture);
    let bundle = report
        .persona("normal")
        .unwrap_or_else(|| panic!("normal persona must load: {:?}", report.errors));
    assert_eq!(
        bundle.prompt_variants[0].0,
        PromptSelector::Provider("openai".to_string())
    );

    // Mixed-case seated identity must still match after normalization.
    let selected = select_prompt(
        &bundle.prompt_variants,
        &bundle.base_prompt,
        &seated("OpenAI", "GPT-5", None),
    );
    assert_eq!(selected.variant, "provider:openai");
}

#[test]
fn duplicate_normalized_selectors_invalidate_the_bundle() {
    // Filenames differing only in case normalize to the same selector. On a
    // case-insensitive filesystem the second write lands on the same file, so
    // this test proves the rule through the loader where possible and through
    // selector normalization equality otherwise.
    let fixture = TempLayers::new("dup-variant");
    let bundle_dir = write_bundle(&fixture.layer_dir("project"), "dup", &valid_manifest("dup"));
    write_sidecar(&bundle_dir, "prompt.provider.anthropic.md", "ONE\n");
    write_sidecar(&bundle_dir, "prompt.provider.ANTHROPIC.md", "TWO\n");
    let distinct_files = std::fs::read_dir(&bundle_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .to_lowercase()
                .starts_with("prompt.")
        })
        .count();

    if distinct_files == 2 {
        let report = load(&fixture);
        assert!(report.persona("dup").is_none());
        let error = report.error_for("dup").unwrap();
        assert_eq!(error.failure_class, failure_class::DUPLICATE_PROMPT_VARIANT);
    } else {
        // Case-insensitive filesystem: prove both names normalize to the same
        // selector, which is exactly what the loader's duplicate check keys on.
        let a = parse_prompt_filename("prompt.provider.anthropic.md")
            .unwrap()
            .unwrap();
        let b = parse_prompt_filename("prompt.provider.ANTHROPIC.md")
            .unwrap()
            .unwrap();
        assert_eq!(a, b);
    }
}

// ---------------------------------------------------------------------------
// Typed selectors and recommendations
// ---------------------------------------------------------------------------

#[test]
fn typed_selectors_with_the_same_token_never_collide_across_axes() {
    // The same token on every axis (model zeta/zeta, provider zeta, family
    // zeta) plus generic and base: five distinct prompts that must coexist
    // and each remain individually selectable.
    let fixture = TempLayers::new("axes");
    let bundle_dir = write_bundle(
        &fixture.layer_dir("project"),
        "axes",
        &valid_manifest("axes"),
    );
    write_sidecar(&bundle_dir, "prompt.model.zeta--zeta.md", "MODEL\n");
    write_sidecar(&bundle_dir, "prompt.provider.zeta.md", "PROVIDER\n");
    write_sidecar(&bundle_dir, "prompt.family.zeta.md", "FAMILY\n");
    write_sidecar(&bundle_dir, "prompt.generic.md", "GENERIC\n");

    let report = load(&fixture);
    let bundle = report
        .persona("axes")
        .unwrap_or_else(|| panic!("axes persona must load: {:?}", report.errors));
    assert_eq!(bundle.prompt_variants.len(), 4, "all axes coexist");

    let cases = [
        (seated("zeta", "zeta", Some("zeta")), "MODEL\n"),
        (seated("zeta", "other", Some("zeta")), "PROVIDER\n"),
        (seated("other", "other", Some("zeta")), "FAMILY\n"),
        (seated("other", "other", Some("other")), "GENERIC\n"),
    ];
    for (identity, expected) in cases {
        let selected = select_prompt(&bundle.prompt_variants, &bundle.base_prompt, &identity);
        assert_eq!(selected.content, expected, "identity {identity:?}");
    }
}

#[test]
fn untyped_sidecars_are_rejected_with_a_named_failure_class() {
    for name in [
        "prompt.gpt.md",
        "prompt.md",
        "prompt.notes.txt",
        "prompt.model..md",
    ] {
        let fixture = TempLayers::new("untyped");
        let bundle_dir = write_bundle(
            &fixture.layer_dir("project"),
            "untyped",
            &valid_manifest("untyped"),
        );
        write_sidecar(&bundle_dir, name, "content\n");
        let report = load(&fixture);
        assert!(
            report.persona("untyped").is_none(),
            "`{name}` must invalidate the bundle"
        );
        let error = report.error_for("untyped").unwrap();
        assert_eq!(
            error.failure_class,
            failure_class::UNTYPED_PROMPT_SIDECAR,
            "`{name}`: {}",
            error.message
        );
    }
}

#[test]
fn non_prompt_files_and_reference_dirs_are_not_sidecars() {
    let fixture = TempLayers::new("ignore");
    let bundle_dir = write_bundle(
        &fixture.layer_dir("project"),
        "quiet",
        &valid_manifest("quiet"),
    );
    write_sidecar(&bundle_dir, "README.md", "notes\n");
    std::fs::create_dir_all(bundle_dir.join("references")).unwrap();
    std::fs::write(bundle_dir.join("references/guide.md"), "ref\n").unwrap();

    let report = load(&fixture);
    let bundle = report
        .persona("quiet")
        .unwrap_or_else(|| panic!("quiet persona must load: {:?}", report.errors));
    assert!(bundle.prompt_variants.is_empty());
}

#[test]
fn model_selector_filenames_decode_the_provider_separator() {
    let parsed = parse_prompt_filename("prompt.model.anthropic--claude-opus-4.md")
        .unwrap()
        .unwrap();
    assert_eq!(
        parsed,
        PromptSelector::Model("anthropic/claude-opus-4".to_string())
    );
}

#[path = "persona_contract/coherence.rs"]
mod coherence;
