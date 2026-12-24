//! Catalog worker prompt policy, separate from the built-in contract section.

use serde_json::{json, Value};

use super::sections::{material_too_large, ContractSection};
use super::workers::{BuiltinRole, ResultChannel, WorkerContract, WORKER_CONTRACTS};
use super::{derive_contract, is_frozen_prose_role};
use crate::persona::context::{v2::PERSONA_CONTEXT_V2, PERSONA_CONTEXT_V1};
use crate::persona::manifest::{parse_manifest, split_frontmatter};
use crate::persona::role::check::{check_dynamic_material, walk_template_ast, CheckContext};
use crate::persona::role::embedded_base;
use crate::persona::template::{codes, TemplateBundle, TemplateFailure};
use crate::persona::wire::PersonaKind;

#[cfg(test)]
mod tests;

const ENTRY: &str = "body.prompt";
pub(crate) const ROLE_FRONTMATTER_PRESENT: &str = "role_frontmatter_present";
pub(crate) const ROLE_TEMPLATE_IMPORT: &str = "role_template_import";

/// Project the host's available facts onto the fixed catalog schema. Extra host
/// fields never reach the template; missing fields use the same defaults as at
/// install. The host supplies the actual grant maps and selected result channel.
pub fn catalog_context(role: &BuiltinRole, channel: ResultChannel, facts: &Value) -> Value {
    fn fill(value: &mut Value, facts: &Value) {
        if let Some(fields) = value.as_object_mut() {
            for (key, value) in fields {
                fill(value, &facts[key]);
            }
        } else if (value.is_null()
            && (facts.is_string() || facts.is_number() || facts.is_boolean()))
            || (value.is_string() && facts.is_string())
            || (value.is_number() && facts.is_number())
            || (value.is_boolean() && facts.is_boolean())
        {
            *value = facts.clone();
        }
    }

    let mut value = json!({
        "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": role.id},
        "user": {
            "name": null, "address_as": null, "pronouns": null, "computer_savviness": null,
            "verbosity": null, "time_zone": null,
            "effective_expertise": {"text": null, "from": {"kind": null, "id": null}},
        },
        "model": {"provider": "unknown", "id": "unknown", "family": "unknown", "variant": "unknown"},
        "harness": {"id": "unknown"},
        "demand": {"iq": 0, "eq": 0},
        "config": {
            "tools": {"mode": "unknown"}, "board": {"enabled": false}, "athena": {"enabled": false},
            "status_line": {"gh": false}, "substrates": {"default": "unknown"},
        },
        "env": {"os": "unknown", "timezone": "UTC", "locale": "en-US"},
    });
    if role.id == "mason" {
        value["harness"]["capabilities"] = json!({"remote_runs": false});
    }
    fill(&mut value, facts);
    for grant in ["tools", "mcp", "modules"] {
        let entries = facts[grant]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(_, value)| value.is_boolean())
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        value[grant] = Value::Object(entries);
    }
    value["contract"] = json!({"submit_tool": channel != ResultChannel::Text});
    if let Some(lane) = role.lane {
        value["lane"] = json!(lane);
    }
    value
}

fn bundle(role: &'static BuiltinRole, source: &str) -> TemplateBundle {
    let mut bundle = TemplateBundle::new(ENTRY);
    let version = if is_frozen_prose_role(role.id) {
        PERSONA_CONTEXT_V1
    } else {
        PERSONA_CONTEXT_V2
    };
    bundle.set_target(role.id, PersonaKind::Role, version);
    bundle.catalog_worker = Some(role);
    bundle.add_source(ENTRY, source);
    bundle
}

/// Render a catalog worker's prompt and code-owned section. Tool-literal checks
/// are install policy: live tag tools affect the context, not that vocabulary.
pub fn render_catalog_prompt(
    role: &'static BuiltinRole,
    channel: ResultChannel,
    source: &str,
    facts: &Value,
) -> Result<String, TemplateFailure> {
    render(role, channel, &bundle(role, source), facts)
}

fn render(
    role: &BuiltinRole,
    channel: ResultChannel,
    bundle: &TemplateBundle,
    facts: &Value,
) -> Result<String, TemplateFailure> {
    let context = catalog_context(role, channel, facts);
    let body = bundle.render(&context).map_err(|error| {
        if error.code == codes::TEMPLATE_LIMIT && error.details["limit"] == "rendered_bytes" {
            material_too_large()
        } else {
            error
        }
    })?;

    // The section has the built-in role's reference policy and gets its result
    // channel from dispatch, never from a tool contributed by a catalog tag.
    let mut section_context = Value::Object(facts.as_object().cloned().unwrap_or_default());
    section_context["tools"] = context["tools"].clone();
    section_context["tools"]["submit"] = json!(channel == ResultChannel::Tool("submit"));
    section_context["tools"]["submit_result"] =
        json!(channel == ResultChannel::Tool("submit_result"));
    section_context["contract"] = context["contract"].clone();
    if let Some(derived) = derive_contract(role.id) {
        section_context["contract"]["text"] = json!(derived.rendered);
    }
    ContractSection::for_role(role.id)
        .expect("each replaceable role has a code-owned section")
        .render_joined(body, &bundle.context_version, &section_context)
}

pub(crate) fn check_catalog_prompt(
    contract: &WorkerContract,
    source: &str,
) -> Result<(), TemplateFailure> {
    for role in contract.builtin_roles {
        let bundle = bundle(role, source);
        bundle.validate()?;
        check_dynamic_material(role.id, ENTRY, source)?;
        let check = CheckContext::for_catalog_literals(role.id, contract_tool_names());
        walk_template_ast(ENTRY, &bundle.sources, &check)?;
        ContractSection::for_role(role.id)
            .expect("each replaceable role has a code-owned section")
            .check(&bundle.context_version)?;

        let embedded =
            embedded_base::find(role.id).expect("each replaceable role has an embedded base");
        let (header, _) = split_frontmatter(embedded)
            .map_err(|failure| TemplateFailure::new(codes::PARSE_FAILURE, failure.message))?;
        let manifest = parse_manifest(&header, role.id, None)
            .map_err(|failure| TemplateFailure::new(codes::PARSE_FAILURE, failure.message))?;
        let activation = manifest.activation.ok_or_else(|| {
            TemplateFailure::new(codes::PARSE_FAILURE, "built-in role has no activation")
        })?;
        for declared in activation.contexts {
            for &channel in role.result_channels {
                let tools: serde_json::Map<_, _> = contract
                    .tools_for(channel)
                    .map(|name| (name.to_owned(), json!(true)))
                    .collect();
                let facts = json!({
                    "model": {"family": declared.model_family},
                    "harness": {"id": declared.harness},
                    "tools": tools,
                    "demand": {"iq": manifest.routing.iq, "eq": manifest.routing.eq},
                });
                render(role, channel, &bundle, &facts)?;
            }
        }
    }
    Ok(())
}

fn contract_tool_names() -> impl Iterator<Item = &'static str> {
    WORKER_CONTRACTS.iter().flat_map(|contract| {
        contract.builtin_roles.iter().flat_map(|role| {
            role.result_channels
                .iter()
                .flat_map(|&channel| contract.tools_for(channel))
        })
    })
}
