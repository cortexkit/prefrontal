//! Render already-resolved catalog sources without transferring catalog or pin
//! ownership to the shared engine. Its synthetic manifest/report are private;
//! core continues to hash and retain the original source bundle and context.

use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};

use cortexkit_persona::{
    ApprovalSet, EmbeddedTier, FragmentSources, LoadRequest, PersonaEngine, PersonaError,
    RenderContext, RenderFailure, RenderLimits, TextValue, Tier, TrustClass, Value as PersonaValue,
};
use serde_json::{json, Value};

use super::{
    codes, module_limits, parse_dependency_spans, TemplateBundle, TemplateFailure,
    ENGINE_RECURSION_LIMIT, EVALUATION_STEPS_LIMIT,
};

pub(super) fn render(bundle: &TemplateBundle, context: &Value) -> Result<String, TemplateFailure> {
    render_with_recursion(bundle, context, ENGINE_RECURSION_LIMIT)
}

pub(super) fn render_with_recursion(
    bundle: &TemplateBundle,
    context: &Value,
    recursion: usize,
) -> Result<String, TemplateFailure> {
    let (role, fragments) = load(bundle, context)?;
    let limits = RenderLimits::default()
        .with_recursion(NonZeroUsize::new(recursion).expect("nonzero recursion budget"))
        .with_fuel(NonZeroU64::new(EVALUATION_STEPS_LIMIT).expect("nonzero fuel budget"));
    role.render_with_limits(
        &render_context(context, bundle.catalog_worker.is_some())?,
        &fragments,
        limits,
    )
    .map(|rendered| rendered.text)
    .map_err(render_error)
}

fn load(
    bundle: &TemplateBundle,
    context: &Value,
) -> Result<(cortexkit_persona::LoadedRole, FragmentSources), TemplateFailure> {
    // Catalog ids contain punctuation outside the shared fragment grammar.
    // Rewrite only parsed target expressions, never prose or raw examples.
    let ids: BTreeMap<_, _> = bundle
        .sources
        .keys()
        .enumerate()
        .map(|(index, name)| (name.as_str(), format!("core/source-{index}@1")))
        .collect();
    let mut fragments = FragmentSources::new();
    for (name, source) in &bundle.sources {
        let mut source = source.clone();
        for (_, target, span) in parse_dependency_spans(&source)?.into_iter().rev() {
            source.replace_range(span, &format!("\"{}\"", ids[target.as_str()]));
        }
        fragments
            .insert(&ids[name.as_str()], source)
            .map_err(render_error)?;
    }
    let declared: Vec<_> = ids.values().collect();
    // Keep the original JSON shape for metadata: an omitted optional field
    // must remain undefined, not turn into a typed default or a null value.
    // Assignments emit no bytes and add no include/recursion frame.
    let mut aliases = String::from(
        "{% set agent = module.agent %}{% set model = module.model %}\
                   {% set harness = module.harness %}{% set demand = module.demand %}\
                   {% set env = module.env %}",
    );
    for key in ["tools", "mcp", "modules"] {
        if context.get(key).is_none() {
            aliases.push_str(&format!("{{% set {key} = module.{key} %}}"));
        }
    }
    if let Some(worker) = bundle.catalog_worker {
        // The renderer's value type for extra roots cannot represent null.
        // Module metadata preserves the catalog's nullable user fields.
        aliases.push_str("{% set user = module.user %}");
        if worker.lane.is_some() {
            aliases.push_str("{% set lane = module.lane %}");
        }
    }
    // The entry is supplied as a fragment too, so synthetic front matter does
    // not reduce core's per-source byte ceiling. Extending it emits no wrapper
    // text, including for an empty entry or one made entirely of whitespace.
    let manifest = format!(
        "---\nname: prompt\nversion: 1\ndisplay_name: Prompt\nfragments: {}\n---\n{aliases}{{% extends \"{}\" %}}",
        serde_json::to_string(&declared).expect("fragment ids serialize"),
        ids[bundle.entry.as_str()]
    );
    let base = EmbeddedTier::new()
        .with_file("prompt", "PERSONA.md", manifest)
        .map_err(render_error)?;
    let tiers = [Tier::embedded("resolved", TrustClass::Operator, base).map_err(render_error)?];
    let approvals = ApprovalSet::new();
    let role = PersonaEngine::new("core")
        .map_err(render_error)?
        .load(LoadRequest::new("prompt", &tiers, &approvals))
        .map_err(render_error)?;
    Ok((role, fragments))
}

fn render_context(
    context: &Value,
    catalog_worker: bool,
) -> Result<RenderContext<Value>, TemplateFailure> {
    // Public operations validate persona contexts before rendering. Metadata
    // is projected through `module` so sparse source-only contexts also retain
    // their exact shape. The shared crate makes absent names in `tools`, `mcp`
    // and `modules` read as false while enumerating the supplied names.
    let mut builtins = json!({
        "agent": { "role": "prompt" },
        "model": { "provider": "unknown", "id": "unknown", "variant": "default" },
        "harness": { "id": "unknown", "capabilities": {} },
        "tools": {}, "mcp": {}, "modules": {},
        "demand": { "iq": 0, "eq": 0 },
        "env": { "os": "unknown", "timezone": "UTC", "locale": "en" }
    });
    builtins["module"] = context.clone();
    for key in ["tools", "mcp", "modules"] {
        if let Some(entries) = context.get(key).and_then(Value::as_object) {
            builtins[key] = Value::Object(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), Value::Bool(value.as_bool() == Some(true))))
                    .collect(),
            );
        }
    }
    let mut converted: RenderContext<Value> = serde_json::from_value(builtins)
        .map_err(|error| TemplateFailure::new(codes::RENDER_UNDEFINED, error.to_string()))?;
    converted = converted.with_root("limits", root_value(&module_limits())?);
    converted = converted.with_root(
        "threads",
        PersonaValue::from(
            context
                .get("threads")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        ),
    );
    if let Some(config) = context.get("config") {
        converted = converted.with_root("config", root_value(config)?);
    }
    if !catalog_worker {
        if let Some(user) = context.get("user") {
            converted = converted.with_root("user", root_value(user)?);
        }
    }
    // Strict undefined evaluation needs the parent object for a guarded
    // `project.root is defined` lookup; an unknown root remains an absent field.
    converted = converted.with_root(
        "project",
        root_value(context.get("project").unwrap_or(&json!({})))?,
    );
    converted = converted.with_root(
        "capabilities",
        root_value(context.get("capabilities").unwrap_or(&json!({})))?,
    );
    converted = converted.with_root(
        "options",
        root_value(context.get("options").unwrap_or(&json!({})))?,
    );
    if let Some(contract) = context.get("contract") {
        let value = if let Some(entries) = contract.as_object().filter(|v| v.contains_key("text")) {
            PersonaValue::from(
                TextValue::new(entries["text"].as_str().unwrap_or_default()).with_field(
                    "submit_tool",
                    entries.get("submit_tool").and_then(Value::as_bool) == Some(true),
                ),
            )
        } else {
            root_value(contract)?
        };
        converted = converted.with_root("contract", value);
    }
    Ok(converted)
}

fn root_value(value: &Value) -> Result<PersonaValue, TemplateFailure> {
    Ok(match value {
        Value::String(text) => PersonaValue::string(text),
        Value::Bool(flag) => PersonaValue::boolean(*flag),
        Value::Number(number) if number.as_i64().is_some() => {
            PersonaValue::integer(number.as_i64().expect("checked integer"))
        }
        Value::Array(items) => PersonaValue::list(
            items
                .iter()
                .map(root_value)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Value::Object(entries) => PersonaValue::map(
            entries
                .iter()
                .map(|(key, value)| Ok((key, root_value(value)?)))
                .collect::<Result<Vec<_>, TemplateFailure>>()?,
        ),
        _ => {
            return Err(TemplateFailure::new(
                codes::RENDER_FAILURE,
                "persona root must contain text, integers, booleans, lists or maps",
            ))
        }
    })
}

fn render_error(error: PersonaError) -> TemplateFailure {
    match &error {
        PersonaError::Render {
            failure: RenderFailure::UndefinedValue,
            ..
        } => TemplateFailure::new(codes::RENDER_UNDEFINED, error.to_string()),
        PersonaError::Render {
            failure: RenderFailure::OutOfFuel,
            ..
        } => TemplateFailure::limit("evaluation_steps", error.to_string()),
        PersonaError::Render {
            failure: RenderFailure::RecursionLimit,
            ..
        } => TemplateFailure::limit("engine_recursion", error.to_string()),
        _ => TemplateFailure::new(codes::RENDER_FAILURE, error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bundle(source: &str) -> TemplateBundle {
        let mut bundle = TemplateBundle::new("entry");
        bundle.add_source("entry", source);
        bundle
    }

    #[test]
    fn threads_is_always_defined_and_defaults_false() {
        let template = bundle("{% if threads %}on{% else %}off{% endif %}");
        for context in [json!({}), json!({"threads": false})] {
            assert_eq!(template.render(&context).unwrap(), "off");
        }
        assert_eq!(template.render(&json!({"threads": true})).unwrap(), "on");
    }

    #[test]
    fn project_root_is_optional_and_preserves_path_bytes() {
        let template =
            bundle("{% if project.root is defined %}{{ project.root }}{% else %}none{% endif %}");
        for context in [json!({}), json!({"project": {}})] {
            assert_eq!(template.render(&context).unwrap(), "none");
        }
        let root = "/home/example/Project with spaces/日本語";
        assert_eq!(
            template
                .render(&json!({"project": {"root": root}}))
                .unwrap(),
            root
        );
        assert_eq!(
            bundle("{{ project.typo }}").validate().unwrap_err().code,
            codes::UNKNOWN_REFERENCE
        );
    }

    #[test]
    fn metadata_keeps_sparse_shapes_nulls_and_strict_undefined() {
        let context = json!({"model": {"id": "gpt-5"}, "agent": {"name": null}});
        assert_eq!(
            bundle("{{ model.id }}|{{ agent.name }}|{{ model.family is defined }}")
                .render(&context)
                .unwrap(),
            "gpt-5|none|false"
        );
        assert_eq!(
            bundle("{{ model.variant }}")
                .render(&context)
                .unwrap_err()
                .code,
            codes::RENDER_UNDEFINED
        );
        assert_eq!(
            bundle("{% if false %}{{ model.variant }}{% endif %}ok")
                .render(&context)
                .unwrap(),
            "ok"
        );
    }

    #[test]
    fn declared_roots_keep_contract_fields_and_verbatim_value_line_endings() {
        let mut bundle = bundle(
            "{{ config.tools.mode }}|{{ limits.sidekick_readers }}|{{ contract.submit_tool }}|{{ contract }}",
        );
        bundle.set_target(
            "athena.panel_member",
            crate::persona::wire::PersonaKind::Role,
            crate::persona::context::v2::PERSONA_CONTEXT_V2,
        );
        let context = json!({
            "config": {"tools": {"mode": "remote\r\nlocal\r"}},
            "contract": {"text": "answer\r\nverbatim\r", "submit_tool": true}
        });
        assert_eq!(
            bundle.render(&context).unwrap(),
            "remote\r\nlocal\r|6|true|answer\r\nverbatim\r"
        );
    }

    #[test]
    fn synthetic_manifest_does_not_reduce_the_source_byte_ceiling() {
        let source = "x".repeat(super::super::SOURCE_BYTES_LIMIT);
        assert_eq!(bundle(&source).render(&json!({})).unwrap(), source);
    }

    #[test]
    fn empty_and_whitespace_entries_keep_their_rendered_bytes() {
        assert_eq!(bundle("").render(&json!({})).unwrap(), "");
        assert_eq!(bundle(" \n\n").render(&json!({})).unwrap(), " \n");
    }

    #[test]
    fn metadata_bindings_follow_includes_and_respect_local_shadowing() {
        let mut bundle = bundle(
            "{{ model.id }}|{% with model = {'id': 'local'} %}{% include 'fragment' %}{% endwith %}|{{ model.id }}",
        );
        bundle.add_source("fragment", "{{ model.id }}");
        bundle.allowed_includes.insert("fragment".into());
        assert_eq!(
            bundle.render(&json!({"model": {"id": "root"}})).unwrap(),
            "root|local|root"
        );
    }
}
