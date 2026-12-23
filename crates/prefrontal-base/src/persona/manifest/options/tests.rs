use super::super::{
    compose_catalog_manifest, fold_catalog_manifest, parse_catalog_manifest_layer, CatalogManifest,
    CatalogManifestLayer, CatalogTier,
};
use super::*;

const BASE: &str = "name: example\nversion: 1\ndisplay_name: Example\nlifecycle: both\nrouting: {iq: 70, eq: 60}\ntools: []\nidentity: {source: registry}\nactivation:\n  target: role\n  contexts:\n    - {model_family: gpt, harness: opencode}\n";
const REPLY_STYLE: &str = concat!(
    "options:\n  - id: reply_style\n    title: Replies\n    values:\n",
    "      - {id: while_working, title: While working, message_tool: say}\n",
    "      - {id: end_of_turn, title: End of turn, message_tool: notify}\n",
    "    default: while_working\n",
);
const OVERRIDE: &str = "options:\n  - {id: reply_style, default: end_of_turn}\n";

fn parse_layer(tier: CatalogTier, entries: &str) -> Result<CatalogManifestLayer, ManifestFailure> {
    let full = tier == CatalogTier::Registry;
    let source = format!("{}{entries}", if full { BASE } else { "name: example\n" });
    parse_catalog_manifest_layer(
        &source.lines().map(str::to_owned).collect::<Vec<_>>(),
        "example",
        None,
        tier,
        full,
    )
}

fn compose(entries: &str, child: &str) -> Result<CatalogManifest, ManifestFailure> {
    let base = parse_layer(CatalogTier::Registry, entries).unwrap();
    let child = parse_layer(CatalogTier::Workspace, child).unwrap();
    compose_catalog_manifest("example", &[base, child])
}

fn assert_options_failure(error: ManifestFailure, diagnostic: &str) {
    assert_eq!(
        error.failure_class,
        failure_class::PERSONA_MANIFEST_OPTIONS_INVALID
    );
    assert!(error.message.contains(diagnostic), "{}", error.message);
}

#[test]
fn full_declaration_and_default_only_override_compose() {
    let base = compose(REPLY_STYLE, "options: []").unwrap();
    assert_eq!(base.default_message_tool(), Some("say"));
    let mut expected = base.options;
    expected[0].default = "end_of_turn".into();

    let composed = compose(REPLY_STYLE, OVERRIDE).unwrap();
    assert_eq!(composed.options, expected);
    assert_eq!(composed.default_message_tool(), Some("notify"));
    let canonical = composed.canonical_value();
    assert_eq!(canonical["options"][0]["values"][0]["message_tool"], "say");
    assert!(canonical.get("message_tool").is_none());
}

#[test]
fn full_inline_declaration_parses() {
    let source = "options:\n  - {id: reply_style, title: Replies, values: [{id: while_working, title: While working, message_tool: say}], default: while_working}\n";
    let composed = compose(source, "").unwrap();
    assert_eq!(composed.default_message_tool(), Some("say"));
}

#[test]
fn duplicate_option_id_in_one_layer_is_refused_when_parsed() {
    let layer = "options: [{id: reply_style, default: end_of_turn}, {id: reply_style, default: while_working}]";
    let failure = parse_layer(CatalogTier::Workspace, layer).unwrap_err();
    assert_options_failure(failure, "duplicate option id `reply_style`");
}

#[test]
fn inherited_option_cannot_redeclare_title_and_values() {
    let child = "options:\n  - {id: reply_style, title: Different title, values: [{id: while_working, title: Other, message_tool: notify}], default: while_working}";
    let failure = compose(REPLY_STYLE, child).unwrap_err();
    assert_options_failure(
        failure,
        "inherited option `reply_style` may only override `default`",
    );
}

#[test]
fn override_without_a_lower_declaration_is_refused_when_composed() {
    let failure = compose("", OVERRIDE).unwrap_err();
    assert_options_failure(failure, "cannot override undeclared option `reply_style`");
}

#[test]
fn default_not_in_the_declared_values_is_refused_when_composed() {
    let failure =
        compose(REPLY_STYLE, "options: [{id: reply_style, default: silent}]").unwrap_err();
    assert_options_failure(failure, "defaults to undeclared value `silent`");
}

#[test]
fn only_the_final_composed_default_needs_to_exist_in_the_values() {
    let base = REPLY_STYLE.replace("default: while_working", "default: silent");
    let composed = compose(&base, OVERRIDE).unwrap();
    assert_eq!(composed.options[0].default, "end_of_turn");
}

#[test]
fn two_options_with_message_tools_are_refused_even_when_one_defaults_to_no_tool() {
    let child = "options:\n  - id: second\n    title: Other option\n    values:\n      - {id: off_mode, title: Off mode}\n      - {id: on_mode, title: On mode, message_tool: say}\n    default: off_mode\n";
    let failure = compose(REPLY_STYLE, child).unwrap_err();
    assert_options_failure(
        failure,
        "both options `reply_style` and `second` declare `message_tool`",
    );
}

#[test]
fn top_level_message_tool_is_refused_in_full_and_partial_layers() {
    for tier in [CatalogTier::Registry, CatalogTier::Workspace] {
        let failure = parse_layer(tier, "message_tool: say").unwrap_err();
        assert_eq!(failure.failure_class, failure_class::UNKNOWN_KEY);
        assert!(
            failure.message.contains("message_tool"),
            "{}",
            failure.message
        );
    }
}

#[test]
fn runtime_tier_order_stays_strict_but_registry_ancestry_can_fold() {
    let base = parse_layer(CatalogTier::Registry, REPLY_STYLE).unwrap();
    let child = parse_layer(CatalogTier::Registry, OVERRIDE).unwrap();
    let layers = [base, child];
    let failure = compose_catalog_manifest("example", &layers).unwrap_err();
    assert_eq!(failure.failure_class, failure_class::FRONTMATTER_MALFORMED);
    assert!(
        failure.message.contains("strictly ordered"),
        "{}",
        failure.message
    );
    let composed = fold_catalog_manifest("example", &layers).unwrap();
    assert_eq!(composed.options[0].default, "end_of_turn");
}
