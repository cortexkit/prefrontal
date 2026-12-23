use prefrontal_base::persona::{ContextTargetKind, PersonaContext};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;

pub(super) fn default_sample() -> Result<PersonaContext, ErrorBody> {
    use crate::forwarding_provider::system_text::TextModel;
    use crate::manager_runtime::head_persona_identity::head_persona_context_inputs;
    use prefrontal_base::persona::context::dispatch_context;
    use prefrontal_core_store::session_scope::ScopeHarness;

    let model = TextModel {
        provider: "anthropic".into(),
        id: "claude-opus-5-5".into(),
        variant: Some("default".into()),
    };
    let dispatch = dispatch_context(head_persona_context_inputs(
        "head",
        &model,
        &[],
        None,
        None,
        ScopeHarness::Broca,
    ));
    parse_sample(json!({
        "model": {"provider":model.provider, "id":model.id, "variant":"default"},
        "harness": dispatch["harness"],
        "config": dispatch["config"],
    }))
}

pub(super) fn parse_sample(mut raw: Value) -> Result<PersonaContext, ErrorBody> {
    if let Some(fields) = raw.as_object_mut() {
        for (key, default) in [
            (
                "agent",
                json!({"name":null,"agent_id":null,"project":null,"workspace":null,"role":"head"}),
            ),
            ("tools", json!({})),
            ("mcp", json!({})),
            ("modules", json!({})),
            ("demand", json!({"iq":0,"eq":0})),
            (
                "env",
                json!({"os":"unknown","timezone":"UTC","locale":"en"}),
            ),
        ] {
            fields.entry(key).or_insert(default);
        }
    }
    PersonaContext::parse(&raw, ContextTargetKind::UnregisteredAgent)
        .map_err(|error| super::invalid_message(&error.message))
}

pub(super) fn keys(context: &Value) -> Value {
    Value::Object(
        [
            "tools",
            "mcp",
            "modules",
            "harness.capabilities",
            "capabilities",
            "config",
        ]
        .into_iter()
        .map(|path| {
            let value = path
                .split('.')
                .fold(context, |value, segment| &value[segment]);
            let entries: Map<_, _> = value
                .as_object()
                .into_iter()
                .flatten()
                .map(|(key, value)| {
                    let name = match value {
                        Value::Null => "null",
                        Value::Bool(_) => "boolean",
                        Value::Number(_) => "number",
                        Value::String(_) => "string",
                        Value::Array(_) => "list",
                        Value::Object(_) => "map",
                    };
                    (key.clone(), json!(name))
                })
                .collect();
            (path.to_owned(), Value::Object(entries))
        })
        .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An editor may read the default once and send it back as its sample, so the
    /// returned context must parse to the same context.
    #[test]
    fn the_default_context_round_trips_as_a_sample() {
        let default = default_sample().unwrap().canonical_value();
        let again = parse_sample(default.clone()).unwrap().canonical_value();
        assert_eq!(again, default);
    }
}
