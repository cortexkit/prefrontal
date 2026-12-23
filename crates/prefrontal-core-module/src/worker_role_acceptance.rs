use prefrontal_base::persona::{
    context::{v2::PERSONA_CONTEXT_V2, PERSONA_CONTEXT_V1},
    role::{
        contract::{derive_contract, sections::ContractSection},
        embedded_base,
        inventory::{render_fixture_row, rows},
    },
};
use serde_json::json;

use crate::catalog_blob::digest;

pub(crate) mod catalog;
pub(crate) mod provider;

const MARKER: &str = "Catalog acceptance marker.";
const CONTEXT_FIELDS: &[&str] = &[
    "agent.name",
    "agent.agent_id",
    "agent.project",
    "agent.workspace",
    "agent.role",
    "user.name",
    "user.address_as",
    "user.pronouns",
    "user.computer_savviness",
    "user.verbosity",
    "user.time_zone",
    "user.effective_expertise.text",
    "user.effective_expertise.from.kind",
    "user.effective_expertise.from.id",
    "model.provider",
    "model.id",
    "model.family",
    "model.variant",
    "harness.id",
    "tools",
    "mcp",
    "modules",
    "demand.iq",
    "demand.eq",
    "config.tools.mode",
    "config.board.enabled",
    "config.athena.enabled",
    "config.status_line.gh",
    "config.substrates.default",
    "env.os",
    "env.timezone",
    "env.locale",
    "contract.submit_tool",
];

pub(crate) fn parity_template(contract: &str) -> String {
    let mut fields = CONTEXT_FIELDS.to_vec();
    let mut source = MARKER.to_owned();
    // Both spaces after the last branch are intentional: joining must not trim the role text.
    source.push_str(" {% if tools.acceptance_extra %}Extra tool. {% endif %}");
    source.push_str("{% if not (tools.nonexistent or mcp.nonexistent or modules.nonexistent) %}Absent grants. {% endif %}");
    if contract == catalog::MASON {
        fields.push("harness.capabilities.remote_runs");
        source.push_str("`status` ");
    }
    if contract == catalog::READER {
        fields.push("lane");
        source.push_str("Lane={{ lane }}. ");
    }
    source.push_str("{% if ");
    source.push_str(
        &fields
            .iter()
            .map(|field| format!("{field} is defined"))
            .collect::<Vec<_>>()
            .join(" and "),
    );
    source.push_str(" %}Context complete. {% endif %}Harness={{ harness.id }}. ");
    source.push_str("{% if contract.submit_tool %}Tool result.{% else %}Text result.{% endif %}  ");
    source
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Mode {
    Text,
    Submit,
    SubmitResult,
    Structured,
}

pub(crate) fn assert_material(system: &str, role: &str, harness: &str, mode: Mode) {
    let (lane, separator, section_start) = match role {
        "mason" => (None, "\n\n", "## Final result contract"),
        "sidekick.explore" => (Some("explore"), "\n\n", "## Answer\n"),
        "sidekick.reader" => (
            Some("reader"),
            "\n\n",
            "Reply in the form the question asks for;",
        ),
        "sidekick.map" => (Some("map"), "\n\n", "## Mapping\n"),
        "sidekick.reviewer" => (Some("review"), "\n\n", "## Reply\n"),
        "athena.panel_member" => (
            None,
            "\n\n\n",
            "Use exactly the key names the contract below gives.",
        ),
        _ => panic!("no acceptance oracle for {role}"),
    };
    let mason_literal = if role == "mason" { "`status` " } else { "" };
    let lane_label = lane
        .map(|lane| format!("Lane={lane}. "))
        .unwrap_or_default();
    let result = if matches!(mode, Mode::Text) {
        "Text"
    } else {
        "Tool"
    };
    let body = format!("{MARKER} Extra tool. Absent grants. {mason_literal}{lane_label}Context complete. Harness={harness}. {result} result.  {separator}");
    let section = system
        .strip_prefix(&body)
        .unwrap_or_else(|| panic!("{role} ({mode:?}) did not render {body:?}: {system:?}"));
    assert!(section.starts_with(section_start), "{role}: {section}");
    let builtin_suffix = ContractSection::for_role(role)
        .unwrap()
        .render_joined(
            String::new(),
            if role == "athena.panel_member" {
                PERSONA_CONTEXT_V2
            } else {
                PERSONA_CONTEXT_V1
            },
            &json!({
                "contract": {"submit_tool": !matches!(mode, Mode::Text),
                    "text": derive_contract(role).map(|contract| contract.rendered)},
                "tools": {"submit": matches!(mode, Mode::Submit),
                    "submit_result": matches!(mode, Mode::SubmitResult)},
            }),
        )
        .unwrap();
    assert_eq!(
        section,
        builtin_suffix.strip_prefix(separator).unwrap(),
        "{role} ({mode:?})"
    );
    for (needle, count) in [(MARKER, 1), (section_start, 1)] {
        assert_eq!(system.matches(needle).count(), count, "{role}: {needle:?}");
    }
    if matches!(lane, Some("explore" | "map")) {
        assert_eq!(section.matches("## Submit").count(), 1, "{role}");
        assert_eq!(section.matches("Finish by calling").count(), 1, "{role}");
        let finish = match mode {
            Mode::Submit => "Finish by calling `submit` once",
            Mode::SubmitResult => "Finish by calling `submit_result` once",
            _ => panic!("invalid mode for {role}: {mode:?}"),
        };
        assert!(section.contains(finish), "{role} ({mode:?})");
    }
    let channel = match (role, mode) {
        ("mason", Mode::SubmitResult) => Some((
            "Finish by calling `submit_result` once",
            "<alfonso_background_result>",
        )),
        ("mason", Mode::Text) => Some((
            "<alfonso_background_result>",
            "Finish by calling `submit_result` once",
        )),
        ("athena.panel_member", Mode::Structured) => Some((
            "Finish with exactly one submit_result call",
            "Reply with exactly this JSON object",
        )),
        ("athena.panel_member", Mode::Text) => Some((
            "Reply with exactly this JSON object",
            "Finish with exactly one submit_result call",
        )),
        _ => None,
    };
    if let Some((required, forbidden)) = channel {
        assert_eq!(section.matches(required).count(), 1, "{role}");
        assert!(!section.contains(forbidden), "{role} ({mode:?})");
    }
}

pub(crate) fn assert_tools<'a>(names: impl IntoIterator<Item = &'a str>, role: &str, mode: Mode) {
    let mut expected = vec![
        "acceptance_extra",
        "acceptance_read",
        "ask",
        "knowhow",
        "notify",
        "status",
    ];
    if role == "mason" {
        expected.extend(["acceptance_edit", "sidekick"]);
    }
    match mode {
        Mode::Submit => expected.push("submit"),
        Mode::SubmitResult => expected.push("submit_result"),
        Mode::Structured => expected.push("record_claim"),
        Mode::Text => {}
    }
    expected.sort_unstable();
    let mut actual = names.into_iter().collect::<Vec<_>>();
    actual.sort_unstable();
    assert_eq!(actual, expected, "{role} ({mode:?})");
}

#[test]
fn builtin_prefixes_without_catalog_roles_match_the_recorded_baseline() {
    // These four fixtures preserve the old, hand-written schemas. Pin the live
    // derived-contract bytes separately so neither baseline has to be rewritten.
    let derived = [
        (
            "athena.panel_member",
            "9cb24c07e4e995a0d83238416a859c49941305e47fbb8ce6bb284c0962aaa7e0",
        ),
        (
            "athena.synthesizer",
            "87b7e0ae6fdd9d25b4d87468a7b354cebd6c2a34c888588e3aac3b8e7e5bebd4",
        ),
        (
            "sidekick.gather",
            "2e55563b6efae8f23ccf8504ba01f5c18a26c6f10c78b89f64f77cad7a8ad733",
        ),
        (
            "wake.author",
            "f4c3fe768ba0a177918d816c6aeb7a0865e8dbc40b24f2168d3464c9058e4224",
        ),
    ];
    let mut mismatches = Vec::new();
    for row in rows() {
        assert_eq!(
            embedded_base::find(row.role_id),
            Some(row.fixture.persona_md),
            "{}",
            row.role_id
        );
        let rendered = render_fixture_row(row);
        if let Some((_, expected)) = derived.iter().find(|(role, _)| *role == row.role_id) {
            assert_ne!(
                rendered.as_bytes(),
                row.fixture.expected_prefix,
                "{}",
                row.role_id
            );
            let actual = digest(rendered.as_bytes());
            if actual != *expected {
                mismatches.push((row.role_id, actual));
            }
        } else {
            assert_eq!(
                rendered,
                std::str::from_utf8(row.fixture.expected_prefix).unwrap(),
                "{}",
                row.role_id
            );
        }
    }
    assert!(
        mismatches.is_empty(),
        "built-in prefix digests changed: {mismatches:?}"
    );
}
