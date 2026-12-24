//! Code-owned result instructions for roles whose prompt can be replaced.

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::persona::revision::sha256_hex_bytes;
use crate::persona::role::check::{
    check_dynamic_material, walk_template_ast, CheckContext, TemplateSourceOrigin,
};
use crate::persona::role::roots::RoleTier;
use crate::persona::role::waiver::find_tool_literal_waiver;
use crate::persona::template::{TemplateBundle, TemplateFailure, RENDERED_BYTES_LIMIT};
use crate::persona::wire::PersonaKind;

const ENTRY: &str = "CONTRACT.md";
pub const ROLE_TEMPLATE_INVALID: &str = "role_template_invalid";
pub const ROLE_MATERIAL_TOO_LARGE: &str = "role_material_too_large";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContractSection {
    role: &'static str,
    source: &'static str,
    separator: &'static str,
}

impl ContractSection {
    pub fn for_role(role: &str) -> Option<Self> {
        // These exact bytes go between the two rendered sources.
        let (role, source, separator) = match role {
            "mason" => ("mason", include_str!("sections/mason.md"), "\n\n"),
            "sidekick.explore" => (
                "sidekick.explore",
                include_str!("sections/sidekick.explore.md"),
                "\n\n",
            ),
            "sidekick.reader" => (
                "sidekick.reader",
                include_str!("sections/sidekick.reader.md"),
                "\n\n",
            ),
            "sidekick.map" => (
                "sidekick.map",
                include_str!("sections/sidekick.map.md"),
                "\n\n",
            ),
            "sidekick.reviewer" => (
                "sidekick.reviewer",
                include_str!("sections/sidekick.reviewer.md"),
                "\n\n",
            ),
            "athena.panel_member" => (
                "athena.panel_member",
                include_str!("sections/athena.panel_member.md"),
                "\n\n\n",
            ),
            _ => return None,
        };
        Some(Self {
            role,
            source,
            separator,
        })
    }

    /// Hash the template source, which is the same in every delivery mode.
    pub fn source_hash(self) -> String {
        sha256_hex_bytes(self.source.as_bytes())
    }

    fn bundle(self, context_version: &str) -> TemplateBundle {
        let mut bundle = TemplateBundle::new(ENTRY);
        bundle.set_target(self.role, PersonaKind::Role, context_version);
        bundle.add_source(ENTRY, self.source);
        bundle
    }

    pub fn check(self, context_version: &str) -> Result<(), TemplateFailure> {
        let bundle = self.bundle(context_version);
        bundle.validate()?;
        check_dynamic_material(self.role, ENTRY, self.source)?;
        let waived_tools = find_tool_literal_waiver(self.role)
            .into_iter()
            .flat_map(|waiver| waiver.allowed_tools.iter().copied())
            .map(str::to_owned)
            .collect();
        // A tool granted by a catalog role cannot change how the built-in prose is checked.
        let check =
            CheckContext::new(self.role, None, waived_tools).with_source_origins(BTreeMap::from([
                (
                    ENTRY.to_string(),
                    TemplateSourceOrigin::new(RoleTier::Base, ENTRY),
                ),
            ]));
        walk_template_ast(ENTRY, &bundle.sources, &check)
    }

    pub fn render_joined(
        self,
        mut role_text: String,
        context_version: &str,
        built_in_context: &Value,
    ) -> Result<String, TemplateFailure> {
        let section = self.bundle(context_version).render(built_in_context)?;
        if role_text.len() + self.separator.len() + section.len() > RENDERED_BYTES_LIMIT {
            return Err(material_too_large());
        }
        role_text.push_str(self.separator);
        role_text.push_str(&section);
        Ok(role_text)
    }
}

pub(in crate::persona::role) fn material_too_large() -> TemplateFailure {
    TemplateFailure {
        code: ROLE_TEMPLATE_INVALID,
        message: "The role's prompt and its contract section together are larger than the 4 MiB limit. Shorten the role's prompt.".to_string(),
        details: json!({"check": ROLE_MATERIAL_TOO_LARGE}),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persona::context::v2::PERSONA_CONTEXT_V2;
    use crate::persona::context::PERSONA_CONTEXT_V1;
    use crate::persona::manifest::ToolCatalog;
    use crate::persona::role::check::check_role;
    use crate::persona::role::embedded_base::{find, with_test_embedded_role};
    use crate::persona::role::good::ComposedSourceSnapshot;
    use crate::persona::role::{
        capture_role_sources, compose_role, inventory, load_role, RoleRootInputs,
    };
    use crate::persona::template::codes;

    fn test_inputs(home: &tempfile::TempDir) -> RoleRootInputs {
        RoleRootInputs {
            home: home.path().to_path_buf(),
            project_root: None,
            project_id: None,
            workspace_id: None,
        }
    }

    #[test]
    fn panel_section_requires_contract_during_check_and_render() {
        let panel = ContractSection {
            source:
                "{% if contract.submit_tool %}Structured verdict{% else %}Text verdict{% endif %}",
            ..ContractSection::for_role("athena.panel_member").unwrap()
        };
        assert_eq!(
            panel.check(PERSONA_CONTEXT_V2).unwrap_err().code,
            codes::CONTRACT_MISSING
        );
        assert_eq!(
            panel
                .render_joined("Body".into(), PERSONA_CONTEXT_V2, &json!({}))
                .unwrap_err()
                .code,
            codes::CONTRACT_MISSING
        );
    }

    #[test]
    fn split_roles_check_their_base_section_without_live_tool_names() {
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let inputs = test_inputs(&home);
        for role in [
            "mason",
            "sidekick.explore",
            "sidekick.reader",
            "sidekick.map",
            "sidekick.reviewer",
            "athena.panel_member",
        ] {
            check_role(&inputs, role, None)
                .unwrap_or_else(|error| panic!("{role} failed its check: {error:?}"));
        }

        // The Mason section has a quoted "hunk_or_symbol" key, not a tool invocation.
        let catalog = ToolCatalog::new("test", ["hunk_or_symbol".to_string()].into());
        check_role(&inputs, "mason", Some(&catalog)).unwrap();
    }

    #[test]
    fn marked_and_pre_split_snapshots_each_render_the_section_once() {
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let role = "sidekick.reader";
        let fixture = inventory::find(role).unwrap().fixture;
        let context = serde_json::from_str(fixture.context_json).unwrap();
        let capture = capture_role_sources(&test_inputs(&home), role)
            .unwrap()
            .unwrap();
        let section = ContractSection::for_role(role).unwrap();
        let marked = ComposedSourceSnapshot::from_capture(&capture).to_json();
        let mut legacy = ComposedSourceSnapshot::from_capture(&capture);
        legacy.section_source_hash = None;
        legacy.layers[0].persona_md_bytes.push(b'\n');
        legacy.layers[0]
            .persona_md_bytes
            .extend_from_slice(section.source.as_bytes());

        for (encoded, expected_hash) in [
            (marked, Some(section.source_hash())),
            (legacy.to_json(), None),
        ] {
            let snapshot = ComposedSourceSnapshot::from_json(&encoded).unwrap();
            assert_eq!(snapshot.section_source_hash, expected_hash);
            let mut loaded = compose_role(snapshot.to_captured_source_set(), None).unwrap();
            loaded
                .templates
                .set_target(role, PersonaKind::Role, PERSONA_CONTEXT_V1);
            assert_eq!(
                loaded.render_material(&context).unwrap().as_bytes(),
                fixture.expected_prefix
            );
        }
    }

    #[test]
    fn joined_limit_counts_separator_and_section_bytes_without_trimming() {
        let section = ContractSection {
            source: "é",
            ..ContractSection::for_role("sidekick.reader").unwrap()
        };
        let context = json!({});
        let role_text = " ".repeat(RENDERED_BYTES_LIMIT - 4);
        let material = section
            .render_joined(role_text.clone(), PERSONA_CONTEXT_V1, &context)
            .unwrap();
        assert_eq!(material.len(), RENDERED_BYTES_LIMIT);
        assert!(material.ends_with(" \n\né"));

        let failure = section
            .render_joined(role_text + " ", PERSONA_CONTEXT_V1, &context)
            .unwrap_err();
        assert_eq!(failure.code, ROLE_TEMPLATE_INVALID);
        assert_eq!(failure.details["check"], ROLE_MATERIAL_TOO_LARGE);
    }

    #[test]
    fn role_check_and_render_refuse_body_that_only_exceeds_limit_with_section() {
        let home = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let inputs = test_inputs(&home);
        let role = "sidekick.reader";
        let (header, _) = find(role).unwrap().split_once("\n---\n").unwrap();
        let chunk = "x".repeat(RENDERED_BYTES_LIMIT / 8 - 1);
        let source = format!("{header}\n---\n{{% for _ in range(8) %}}{chunk}{{% endfor %}}\n");

        with_test_embedded_role(role, Box::leak(source.into_boxed_str()), || {
            let check_failure = check_role(&inputs, role, None).unwrap_err();
            assert_eq!(check_failure.code, ROLE_TEMPLATE_INVALID);
            assert_eq!(check_failure.details["check"], ROLE_MATERIAL_TOO_LARGE);

            let mut loaded = load_role(&inputs, role, None).unwrap().unwrap();
            loaded
                .templates
                .set_target(role, PersonaKind::Role, PERSONA_CONTEXT_V1);
            let context = json!({});
            assert_eq!(
                loaded.templates.render(&context).unwrap().len(),
                RENDERED_BYTES_LIMIT - 8
            );
            let render_failure = loaded.render_material(&context).unwrap_err();
            assert_eq!(render_failure.code, ROLE_TEMPLATE_INVALID);
            assert_eq!(render_failure.details["check"], ROLE_MATERIAL_TOO_LARGE);
        });
    }
}
