use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub(super) fn runner_head_plan_provider_sets(plan: &Value) -> Value {
    fn item(item: &Value) -> Option<String> {
        let provider = item["provider"].as_str()?;
        Some(match item["preset"].as_str() {
            Some(preset) => format!("{provider}:{preset}"),
            None => provider.to_owned(),
        })
    }
    fn items(value: &Value, with_preset: bool) -> Vec<String> {
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| {
                if with_preset {
                    item(value)
                } else {
                    value["provider"].as_str().map(str::to_owned)
                }
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    json!({
        "composition_providers": items(&plan["composition"]["providers"], false),
        "tool_items": items(&plan["tool_items"], true),
        "system_text_items": items(&plan["system_text_items"], true),
        "compaction_item": item(&plan["compaction_item"]),
        "step_transform_items": items(&plan["step_transform_items"], true),
    })
}

pub(super) fn log_runner_head_plan_refusal(
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    error: &ErrorBody,
) {
    // Composition checks compare provider sets. Log only identities, never
    // provider params, tool schemas, system text or the runner's error text.
    let providers = runner_head_plan_provider_sets(&binding.plan);
    let field = error
        .detail
        .as_ref()
        .and_then(|detail| detail["field"].as_str())
        .unwrap_or("");
    tracing::warn!(agent_id = %binding.agent_id, runner = %binding.runner_module,
        code = %error.code, field,
        composition_providers = %providers["composition_providers"],
        tool_items = %providers["tool_items"],
        system_text_items = %providers["system_text_items"],
        compaction_item = %providers["compaction_item"],
        step_transform_items = %providers["step_transform_items"],
        "Runner head start or adopt refused");
}
