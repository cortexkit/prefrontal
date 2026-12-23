use std::collections::{BTreeMap, BTreeSet};

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::persona::manifest::{revision_options, PersonaOption};
use prefrontal_base::persona::private::{
    self, embedded_package_name, AuthoredLayer, OptionProvenance,
};
use prefrontal_base::persona::revision::{PreparedSourceRevision, SourceLayerKind};
use prefrontal_base::persona::template::{vocabulary, TemplateKind};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::local_persona::LocalPersona;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

use super::{checked_package, invalid, layer, missing, only_fields, refusal, store_error, string};
use crate::manager_runtime::ManagerRuntime;

mod context;

pub(super) fn preview(
    manager: &ManagerRuntime,
    installed: &InstalledPackages,
    cache: &BlobCache,
    params: Value,
) -> Result<Value, ErrorBody> {
    let mut params = match params {
        Value::Object(object) => object,
        _ => return Err(invalid("params")),
    };
    let (target, kind) = match params.remove("target").as_ref().map(Value::as_str) {
        None | Some(Some("head")) => ("head", TemplateKind::Head),
        Some(Some("quick_session")) => ("quick_session", TemplateKind::QuickSession),
        _ => return Err(invalid("target")),
    };
    let agent = params.remove("agent_id");
    let sample = params.remove("context");
    let requested = params.remove("option_values");
    let agent = match agent.as_ref() {
        Some(_) if kind == TemplateKind::QuickSession || sample.is_some() => {
            return Err(invalid_message(
                "Send either a sample context or a head's agent_id.",
            ));
        }
        Some(id) => {
            let id = id
                .as_str()
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| invalid("agent_id"))?;
            if manager
                .store
                .agent_hire_in_progress(id)
                .map_err(store_error)?
            {
                return Err(ErrorBody::new(
                    "hire_in_progress",
                    "This Fonso's hire is still finishing. Try again in a moment.",
                ));
            }
            Some(
                manager
                    .store
                    .get_agent_row(id)
                    .map_err(store_error)?
                    .filter(|agent| {
                        agent.terminal.is_none()
                            && matches!(
                                agent.role,
                                AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
                            )
                    })
                    .ok_or_else(|| {
                        ErrorBody::new(
                            "agent_not_head",
                            "That agent isn't a Fonso, so it has no persona to preview.",
                        )
                    })?,
            )
        }
        None => None,
    };

    let (revision, prompt, option_provenance) =
        resolve(&manager.store, installed, cache, Value::Object(params))?;
    let declarations =
        revision_options(&revision.payload.manifest).map_err(|_| invalid("body.options"))?;
    let options = declarations
        .iter()
        .map(|option| {
            let origin = option_provenance.get(&option.id);
            json!({
                "id":option.id, "title":option.title, "values":option.values,
                "default":option.default,
                "declared_by":origin.and_then(|origin| origin.declared_by.as_deref()),
                "default_from":origin.and_then(|origin| origin.default_from.as_deref()),
                "local":origin.is_some_and(|origin| origin.local),
            })
        })
        .collect::<Vec<_>>();
    let selected = option_values(&declarations, requested)?;
    let (mut context, source, kind) = if let Some(agent) = agent {
        let context = manager.persona_preview_context(&agent)?;
        let kind = if agent.role == AgentRole::WorkspaceHead {
            TemplateKind::WorkspaceHead
        } else {
            kind
        };
        (
            context,
            json!({"kind":"agent", "agent_id":agent.agent_id}),
            kind,
        )
    } else {
        let (sample, source) = match sample {
            Some(sample) => (context::parse_sample(sample)?, json!({"kind":"sample"})),
            None => (context::default_sample()?, json!({"kind":"default"})),
        };
        let context = if kind == TemplateKind::QuickSession {
            // Quick sessions give their persona the model id and options only.
            json!({"model":{"id":sample.model.id}})
        } else {
            sample.canonical_value()
        };
        (context, source, kind)
    };
    context["options"] = Value::Object(selected);
    let mut rendered_context = context.clone();
    rendered_context.as_object_mut().unwrap().remove("options");
    let declared: BTreeSet<_> = declarations
        .iter()
        .map(|option| option.id.as_str())
        .collect();
    let report = revision
        .templates
        .preview_text(&prompt, &declared, &context);
    Ok(json!({
        "instructions":report.instructions, "referenced":report.referenced,
        "unreferenced":report.unreferenced, "errors":report.errors,
        "context_source":source, "context":rendered_context, "target":target,
        "context_keys":context::keys(&context), "vocabulary":vocabulary(kind),
        "options":options,
    }))
}

fn resolve(
    store: &AlfonsoCoreStore,
    installed: &InstalledPackages,
    cache: &BlobCache,
    params: Value,
) -> Result<
    (
        PreparedSourceRevision,
        String,
        BTreeMap<String, OptionProvenance>,
    ),
    ErrorBody,
> {
    let layer = if params.get("digest").is_some() {
        only_fields(
            &params,
            &["digest", "title", "summary", "prompt", "body", "requires"],
        )?;
        let digest = string(&params, "digest")?;
        let row = store
            .private_persona(digest)
            .map_err(store_error)?
            .ok_or_else(|| missing(digest))?;
        let package = checked_package(&row)?;
        let replace_text = |field, stored: &String| {
            if params.get(field).is_some() {
                layer::text(&params, field)
            } else {
                Ok(stored.clone())
            }
        };
        let authored = AuthoredLayer {
            slug: package
                .name
                .strip_prefix("local:persona-")
                .ok_or_else(|| invalid("slug"))?
                .into(),
            title: replace_text("title", &package.title)?,
            summary: replace_text("summary", &package.summary)?,
            prompt: replace_text("prompt", &package.prompt)?,
            body: match params.get("body") {
                Some(body) if body.is_object() => body.clone(),
                Some(_) => return Err(invalid("body")),
                None => package.body.clone(),
            },
            requires: Some(match params.get("requires") {
                Some(pins) => layer::parse_pins(pins)?,
                None => layer::direct_pins(&package)?,
            }),
        };
        layer::check_message_tools(&authored.body, &row.message_tool_snapshot)?;
        if layer::same_layer(&authored, &package) {
            private::verify_dependencies(&package, installed)?;
            let revision = private::revision(&package).map_err(|_| invalid("body"))?;
            let option_provenance = stored_option_provenance(&package, &revision)?;
            return Ok((revision, package.prompt, option_provenance));
        }
        authored
    } else if params.get("from").is_some() {
        let input = layer::parse_intent(&params)?;
        let source = input
            .source_digest()
            .map(|digest| store.private_persona(digest))
            .transpose()
            .map_err(store_error)?
            .flatten();
        input.forked(source.as_ref(), installed, cache)?.0
    } else {
        only_fields(
            &params,
            &[
                "slug",
                "title",
                "summary",
                "prompt",
                "extends",
                "capabilities",
                "skills",
                "flows",
                "options",
            ],
        )?;
        let layer::Input::Create { layer, .. } = layer::parse_intent(&params)? else {
            return Err(invalid("params"));
        };
        layer::check_message_tools(&layer.body, &Default::default())?;
        layer
    };
    let draft = private::prepare(&layer, installed, cache)?;
    let (revision, prompt, option_provenance) = draft.into_parts();
    Ok((revision, prompt, option_provenance))
}

fn stored_option_provenance(
    package: &LocalPersona,
    revision: &PreparedSourceRevision,
) -> Result<BTreeMap<String, OptionProvenance>, ErrorBody> {
    let declarations =
        revision_options(&revision.payload.manifest).map_err(|_| invalid("body.options"))?;
    let local_options: BTreeSet<&str> = package
        .body
        .get("options")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|option| option.get("id")?.as_str())
        .collect();
    let base_layers = revision
        .payload
        .layers
        .iter()
        .filter(|layer| layer.logical_path != package.name)
        .collect::<Vec<_>>();
    let base_package = match base_layers.as_slice() {
        [layer] if layer.source_kind == Some(SourceLayerKind::Catalog) => {
            Some(layer.logical_path.clone())
        }
        [layer] if layer.source_kind == Some(SourceLayerKind::Embedded) => package.body["extends"]
            .as_str()
            .and_then(embedded_package_name)
            .map(str::to_owned),
        _ => None,
    };

    // Stored manifests contain effective options, not each layer's declarations.
    // Use only what the stored body and source layers prove; formatting supplies
    // null provenance for an option whose origin remains unknown.
    Ok(declarations
        .into_iter()
        .filter_map(|option| {
            let origin = if local_options.contains(option.id.as_str()) {
                Some(OptionProvenance {
                    declared_by: base_layers.is_empty().then(|| package.name.clone()),
                    default_from: Some(package.name.clone()),
                    local: true,
                })
            } else {
                base_package.as_ref().map(|package| OptionProvenance {
                    declared_by: Some(package.clone()),
                    default_from: Some(package.clone()),
                    local: false,
                })
            };
            origin.map(|origin| (option.id, origin))
        })
        .collect())
}

fn option_values(
    declarations: &[PersonaOption],
    requested: Option<Value>,
) -> Result<Map<String, Value>, ErrorBody> {
    let mut chosen: BTreeMap<_, _> = declarations
        .iter()
        .map(|option| (option.id.as_str(), (option, option.default.as_str())))
        .collect();
    let requested = match requested {
        None => Map::new(),
        Some(Value::Object(requested)) => requested,
        Some(_) => {
            return Err(invalid_message(
                "Option values must be a map of option ids to value ids.",
            ))
        }
    };
    for (id, value) in &requested {
        let Some((option, selected)) = chosen.get_mut(id.as_str()) else {
            return Err(invalid_message(&format!("Unknown persona option `{id}`.")));
        };
        *selected = value
            .as_str()
            .filter(|value| option.values.iter().any(|entry| entry.id == *value))
            .ok_or_else(|| {
                invalid_message(&format!("Option `{id}` has no value with that name."))
            })?;
    }
    Ok(chosen
        .into_iter()
        .map(|(id, (_, value))| (id.into(), json!(value)))
        .collect())
}

fn invalid_message(message: &str) -> ErrorBody {
    let message = message.to_owned();
    refusal("invalid_params", &message, json!({"message":message}))
}
