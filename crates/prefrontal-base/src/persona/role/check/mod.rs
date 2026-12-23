//! Comprehensive check obligations for catalog roles.
//!
//! Enforces:
//! - Pre-render AST walk checking truthy tool guards across top-level, includes, and block overrides.
//! - Truthiness, not membership (`{% if "aft_zoom" in tools %}` refused).
//! - Negative branches and wrong-guard checks.
//! - Disjoint `tools` vs `mcp` maps.
//! - Pinned harness-core constant and union with frozen tool registry.
//! - Rejection of round-varying or retry-varying dynamic material (`role_dynamic_material`).
//! - Contract presence for non-waived derived roles (`persona_contract_missing`).
//! - Layer-specific waiver enforcement: `TOOL_LITERAL` waived tools are allowed ONLY on the base layer.
//! - Rejection of edits that grow either waiver list (shrink-only).

pub mod ast_walk;
pub mod dynamic_material;

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::{json, Value};

use super::capture::capture_role_sources;
use super::contract::is_frozen_prose_role;
use super::resolve::{compose_role, LoadedRole};
use super::roots::{RoleRootInputs, RoleTier};
use super::waiver::entries::all_entries;
use super::waiver::find_tool_literal_waiver;
use super::waiver::shrink_only::validate_shrink_only;
use crate::persona::context::v2::{inject_contract, PERSONA_CONTEXT_V2};
use crate::persona::context::{ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1};
use crate::persona::manifest::{split_frontmatter, ActivationContext, ToolCatalog};
use crate::persona::template::codes as template_codes;
use crate::persona::wire::codes;
use crate::persona::wire::PersonaKind;

use ast_walk::reachable_template_sources;
pub use ast_walk::{walk_template_ast, CheckContext, GuardScope, TemplateSourceOrigin};
pub use dynamic_material::check_dynamic_material;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoleCheckSuccess {
    pub role: String,
    pub persona_kind: &'static str,
    pub status: &'static str,
    pub layers: Vec<String>,
    pub diagnostics: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RoleCheckFailure {
    pub role: String,
    pub persona_kind: &'static str,
    pub status: &'static str,
    pub code: String,
    pub message: String,
    pub details: Value,
}

/// A typed role-policy failure produced from an already captured and composed role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedRoleValidationFailure {
    pub code: &'static str,
    pub message: String,
    pub details: Value,
}

impl CapturedRoleValidationFailure {
    fn from_template(failure: crate::persona::template::TemplateFailure) -> Self {
        Self {
            code: failure.code,
            message: failure.message,
            details: failure.details,
        }
    }

    fn into_check_failure(self, role_id: &str) -> RoleCheckFailure {
        RoleCheckFailure {
            role: role_id.to_string(),
            persona_kind: "role",
            status: "invalid",
            code: self.code.to_string(),
            message: self.message,
            details: self.details,
        }
    }
}

/// Validate role policy against the exact captured source set retained by `loaded`.
///
/// Callers must compose `loaded` from their one resolution capture. This operation
/// never reads the filesystem, so checking, revision preparation, and rendering all
/// consume the same bytes.
pub fn validate_captured_role(
    loaded: &mut LoadedRole,
    context_version: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<(), CapturedRoleValidationFailure> {
    let role_id = loaded.role.as_str();

    validate_shrink_only(&all_entries()).map_err(|waiver_err| CapturedRoleValidationFailure {
        code: codes::PERSONA_INVALID,
        message: format!("waiver registry violation: {waiver_err}"),
        details: json!({ "role": role_id }),
    })?;

    let base_waived_set: BTreeSet<String> = find_tool_literal_waiver(role_id)
        .map(|waiver| {
            waiver
                .allowed_tools
                .iter()
                .map(|tool| tool.to_string())
                .collect()
        })
        .unwrap_or_default();

    for layer in &loaded.capture.layers {
        let raw = std::str::from_utf8(&layer.persona_md_bytes).map_err(|error| {
            CapturedRoleValidationFailure {
                code: template_codes::PARSE_FAILURE,
                message: format!("{} PERSONA.md is not valid UTF-8: {error}", layer.origin),
                details: json!({}),
            }
        })?;
        let (_, body) =
            split_frontmatter(raw).map_err(|failure| CapturedRoleValidationFailure {
                code: template_codes::PARSE_FAILURE,
                message: failure.message,
                details: json!({ "failure_class": failure.failure_class }),
            })?;

        check_dynamic_material(role_id, &layer.origin, &body)
            .map_err(CapturedRoleValidationFailure::from_template)?;

        // Authored layers never inherit a tool-literal waiver from the embedded base.
        let layer_waived_tools = if layer.tier == RoleTier::Base {
            base_waived_set.clone()
        } else {
            BTreeSet::new()
        };
        let layer_context = CheckContext::new(role_id, tool_catalog, layer_waived_tools)
            .with_source_origins(BTreeMap::from([(
                "PERSONA.md".to_string(),
                TemplateSourceOrigin::new(layer.tier, format!("{}/PERSONA.md", layer.origin)),
            )]));
        let single_layer_sources = BTreeMap::from([("PERSONA.md".to_string(), body)]);
        walk_template_ast("PERSONA.md", &single_layer_sources, &layer_context)
            .map_err(CapturedRoleValidationFailure::from_template)?;
    }

    loaded
        .templates
        .set_target(role_id, PersonaKind::Role, context_version);
    loaded
        .templates
        .validate()
        .map_err(CapturedRoleValidationFailure::from_template)?;
    if let Some(section) = loaded.contract_section() {
        section
            .check(context_version)
            .map_err(CapturedRoleValidationFailure::from_template)?;
    }

    let source_origins = composed_source_origins(loaded);
    let mut reached_sources = BTreeSet::new();
    for source_name in std::iter::once(&loaded.templates.entry).chain(
        loaded
            .templates
            .sources
            .keys()
            .filter(|source_name| source_name.starts_with("_layer:")),
    ) {
        reached_sources.extend(
            reachable_template_sources(source_name, &loaded.templates.sources)
                .map_err(CapturedRoleValidationFailure::from_template)?,
        );
    }
    for source_name in reached_sources
        .iter()
        .filter(|source_name| !source_name.starts_with("_layer:"))
    {
        let source = loaded
            .templates
            .sources
            .get(source_name)
            .expect("reachable source belongs to the captured template bundle");
        let origin = source_origins
            .get(source_name)
            .map_or(source_name.as_str(), |origin| origin.file.as_str());
        check_dynamic_material(role_id, origin, source)
            .map_err(CapturedRoleValidationFailure::from_template)?;
    }

    let composed_context = CheckContext::new(role_id, tool_catalog, base_waived_set)
        .with_source_origins(source_origins);
    walk_template_ast(
        &loaded.templates.entry,
        &loaded.templates.sources,
        &composed_context,
    )
    .map_err(CapturedRoleValidationFailure::from_template)
}

fn composed_source_origins(loaded: &LoadedRole) -> BTreeMap<String, TemplateSourceOrigin> {
    let mut origins = BTreeMap::new();

    for layer in &loaded.capture.layers {
        let source_name = format!("_layer:{}", layer.tier.as_str());
        if loaded.templates.sources.contains_key(&source_name) {
            origins.insert(
                source_name,
                TemplateSourceOrigin::new(layer.tier, format!("{}/PERSONA.md", layer.origin)),
            );
        }
    }

    for source_name in loaded
        .templates
        .sources
        .keys()
        .filter(|source_name| !source_name.starts_with("_layer:"))
    {
        if let Some(layer) = loaded
            .capture
            .layers
            .iter()
            .rev()
            .find(|layer| layer.fragments.contains_key(source_name))
        {
            origins.insert(
                source_name.clone(),
                TemplateSourceOrigin::new(
                    layer.tier,
                    format!("{}/fragments/{source_name}.md", layer.origin),
                ),
            );
        }
    }

    origins
}

fn declared_role_context(
    loaded: &LoadedRole,
    inputs: &RoleRootInputs,
    declared: &ActivationContext,
) -> PersonaContext {
    let tools = loaded
        .manifest
        .tools
        .iter()
        .map(|tool| (tool.clone(), Value::Bool(true)))
        .collect::<serde_json::Map<_, _>>();
    let value = json!({
        "agent": {
            "name": null,
            "agent_id": null,
            "project": inputs.project_id,
            "workspace": inputs.workspace_id,
            "role": loaded.role,
        },
        "model": {
            "provider": "unknown",
            "id": "unknown",
            "family": declared.model_family,
            "variant": "unknown",
        },
        "harness": {
            "id": declared.harness,
            "capabilities": { "enqueue_native": false, "steer_native": false },
        },
        "tools": tools,
        "mcp": {},
        "demand": { "iq": loaded.manifest.routing.iq, "eq": loaded.manifest.routing.eq },
        "config": {
            "tools": { "mode": "unknown" },
            "board": { "enabled": false },
            "athena": { "enabled": false },
            "status_line": { "gh": false },
            "substrates": { "default": "unknown", "workloads": {} },
        },
        "env": { "os": "unknown", "timezone": "UTC", "locale": "en-US" },
    });
    PersonaContext::parse(&value, ContextTargetKind::Role)
        .expect("declared role context follows the published schema")
}

pub fn check_role(
    inputs: &RoleRootInputs,
    role_id: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<RoleCheckSuccess, RoleCheckFailure> {
    let capture = match capture_role_sources(inputs, role_id) {
        Ok(Some(capture)) => capture,
        Ok(None) => {
            return Err(RoleCheckFailure {
                role: role_id.to_string(),
                persona_kind: "role",
                status: "not_found",
                code: codes::PERSONA_UNKNOWN_ROLE.to_string(),
                message: format!("catalog role `{role_id}` was not found"),
                details: json!({}),
            });
        }
        Err(error) => {
            return Err(RoleCheckFailure {
                role: role_id.to_string(),
                persona_kind: "role",
                status: "invalid",
                code: error.code.to_string(),
                message: error.message,
                details: error.details,
            });
        }
    };

    let mut loaded = compose_role(capture, tool_catalog).map_err(|error| RoleCheckFailure {
        role: role_id.to_string(),
        persona_kind: "role",
        status: "invalid",
        code: error.code.to_string(),
        message: error.message,
        details: error.details,
    })?;
    let context_version = if is_frozen_prose_role(role_id) {
        PERSONA_CONTEXT_V1
    } else {
        PERSONA_CONTEXT_V2
    };
    validate_captured_role(&mut loaded, context_version, tool_catalog)
        .map_err(|failure| failure.into_check_failure(role_id))?;

    let derived_contract = super::contract::derive_contract(role_id);
    let contract_text = derived_contract
        .as_ref()
        .map(|contract| contract.rendered.as_str());
    for declared in &loaded.manifest.activation.contexts {
        let context = declared_role_context(&loaded, inputs, declared);
        let context_value = if context_version == PERSONA_CONTEXT_V2 || role_id == "mason" {
            inject_contract(&context, contract_text)
        } else {
            context.canonical_value()
        };
        loaded
            .render_material(&context_value)
            .map_err(CapturedRoleValidationFailure::from_template)
            .map_err(|failure| failure.into_check_failure(role_id))?;
    }

    Ok(RoleCheckSuccess {
        role: role_id.to_string(),
        persona_kind: "role",
        status: "valid",
        layers: loaded.layer_origins,
        diagnostics: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persona::role::embedded_base::TestRoleRevisions;

    #[test]
    fn membership_test_on_a_grant_map_is_refused_where_the_attribute_guard_passes() {
        let revisions = TestRoleRevisions::default();
        let front_matter = r#"---
name: mason
version: 1
display_name: Review
lifecycle: both
routing:
  iq: 100
  eq: 90
tools: []
identity:
  source: registry
activation:
  target: role
  contexts:
    - model_family: any
      harness: any
fragments: []
---
"#;
        let inputs = RoleRootInputs::from_environment(None);
        revisions.set(
            "mason",
            &format!(
                "{front_matter}{{% if \"work\" in tools %}}Call work({{}}) now.{{% endif %}}\n"
            ),
        );
        let error = check_role(&inputs, "mason", None).unwrap_err();
        assert_eq!(error.code, codes::ROLE_GRANT_PRESENCE_TEST);
        assert_eq!(error.details["map"], "tools");

        revisions.set(
            "mason",
            &format!("{front_matter}{{% if tools.work %}}Call work({{}}) now.{{% endif %}}\n"),
        );
        check_role(&inputs, "mason", None).expect("the attribute guard is the accepted form");
    }
}
