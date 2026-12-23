use prefrontal_base::forwarding_provider::system_text::OPTIONS_PARAM;
use prefrontal_base::persona::manifest::{effective_options, PersonaOption};
use prefrontal_core_store::agent_configuration::PersonaOptionValues;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{refusal, store_refusal};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    #[serde(rename = "kind")]
    _kind: Kind,
    id: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Option,
}

pub(super) fn validate(
    declarations: &[PersonaOption],
    changes: &[super::Change],
) -> Result<PersonaOptionValues, ErrorBody> {
    let mut values = PersonaOptionValues::new();
    for change in changes {
        let super::Change::Option(change) = change else {
            continue;
        };
        if !declarations.iter().any(|option| {
            option.id == change.id && option.values.iter().any(|value| value.id == change.value)
        }) {
            return Err(refusal("invalid"));
        }
        if values
            .insert(change.id.clone(), change.value.clone())
            .is_some()
        {
            return Err(refusal("invalid_params"));
        }
    }
    Ok(values)
}

pub(super) fn read(
    declarations: &[PersonaOption],
    saved: Option<&PersonaOptionValues>,
    applied: Option<&PersonaOptionValues>,
) -> Value {
    let desired = effective_options(declarations, saved);
    Value::Array(
        declarations
            .iter()
            .map(|option| {
                let values: Vec<_> = option
                    .values
                    .iter()
                    .map(|value| json!({"id": value.id, "title": value.title}))
                    .collect();
                let mut row = json!({
                    "id": option.id,
                    "title": option.title,
                    "values": values,
                    "default": option.default,
                    "value": desired[&option.id],
                });
                if let Some(value) = applied.and_then(|values| values.get(&option.id)) {
                    row["applied"] = json!(value);
                }
                row
            })
            .collect(),
    )
}

pub(super) fn applied(
    store: &AlfonsoCoreStore,
    binding: Option<&RunnerHeadBinding>,
) -> Result<Option<PersonaOptionValues>, ErrorBody> {
    let Some(binding) = binding.filter(|binding| binding.adopted_at_ms.is_some()) else {
        return Ok(None);
    };
    let stamp = binding.plan["system_text_items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|item| {
            item["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })
        .and_then(|item| item["params"].get(OPTIONS_PARAM));
    let Some(stamp) = stamp.filter(|stamp| stamp.is_object()) else {
        return Ok(None);
    };
    // The applied catalog plan records which persona the runner accepted, even
    // if the head's active persona revision has already moved to its replacement.
    let applied = store
        .applied_catalog_plan(&binding.agent_id)
        .map_err(store_refusal)?;
    let retired = |role: &str| matches!(role, "alfonso" | "alfonso-say");
    let is_retired = if let Some(applied) = applied {
        retired(&applied.persona)
    } else {
        store
            .active_persona_metadata(&format!("agent:{}", binding.agent_id))
            .map_err(store_refusal)?
            .is_some_and(|(role, _)| retired(&role))
    };
    if is_retired {
        return Ok(None);
    }
    Ok(serde_json::from_value(stamp.clone()).ok())
}
