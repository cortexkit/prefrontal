//! Pinned worker routing context shared by initial prompts and continuations.
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoredWorkerModelProblem {
    UnparseableJson,
    LegacyShape,
    InvalidShape,
}

impl StoredWorkerModelProblem {
    fn description(self) -> &'static str {
        match self {
            Self::UnparseableJson => "unparseable JSON",
            Self::LegacyShape => "a legacy model shape",
            Self::InvalidShape => "an invalid worker model object",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerPromptError {
    task_id: String,
    problem: StoredWorkerModelProblem,
}

impl std::fmt::Display for WorkerPromptError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "refusing worker prompt for task {}: stored model_json has {}",
            self.task_id,
            self.problem.description()
        )
    }
}

impl std::error::Error for WorkerPromptError {}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
enum StoredWorkerModelInput {
    WorkerModel(StoredWorkerModel),
    Other(Value),
}

#[derive(Debug, Deserialize, Serialize)]
struct StoredWorkerModel {
    #[serde(rename = "providerID")]
    provider_id: String,
    #[serde(rename = "modelID")]
    model_id: String,
    #[serde(default)]
    variant: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

fn decode_stored_worker_model(
    task: &ManagerTaskRecord,
    stored: &str,
) -> Result<Value, WorkerPromptError> {
    let error = |problem| WorkerPromptError {
        task_id: task.background_task_id.clone(),
        problem,
    };
    let decoded: StoredWorkerModelInput = serde_json::from_str(stored).map_err(|_| {
        let legacy = stored.split_once('/').is_some_and(|(provider, model)| {
            !provider.trim().is_empty() && !model.trim().is_empty()
        });
        error(if legacy {
            StoredWorkerModelProblem::LegacyShape
        } else {
            StoredWorkerModelProblem::UnparseableJson
        })
    })?;

    let model = match decoded {
        StoredWorkerModelInput::WorkerModel(model) => model,
        StoredWorkerModelInput::Other(value) => {
            let legacy = value.is_string()
                || value.as_object().is_some_and(|object| {
                    object.contains_key("provider")
                        || object.contains_key("id")
                        || object.contains_key("providerId")
                        || object.contains_key("modelId")
                });
            return Err(error(if legacy {
                StoredWorkerModelProblem::LegacyShape
            } else {
                StoredWorkerModelProblem::InvalidShape
            }));
        }
    };

    if model.provider_id.trim().is_empty()
        || model.model_id.trim().is_empty()
        || model
            .variant
            .as_deref()
            .is_some_and(|variant| variant.trim().is_empty())
    {
        return Err(error(StoredWorkerModelProblem::InvalidShape));
    }

    serde_json::to_value(model).map_err(|_| error(StoredWorkerModelProblem::InvalidShape))
}

/// OpenCode reads effort from the prompt, not from the nested model identity.
/// Keep it nested as well because Broca consumes the complete model object.
pub fn apply_model(payload: &mut Value, model: Value) {
    if let Some(variant) = model.get("variant").and_then(Value::as_str) {
        payload["variant"] = json!(variant);
    }
    payload["model"] = model;
}

pub fn apply_task(payload: &mut Value, task: &ManagerTaskRecord) -> Result<(), WorkerPromptError> {
    let model = task
        .model_json
        .as_deref()
        .map(|stored| decode_stored_worker_model(task, stored))
        .transpose()?;
    if let Some(agent) = &task.agent {
        payload["agent"] = json!(agent);
    }
    if let Some(model) = model {
        apply_model(payload, model);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_prompt_refuses_unparseable_stored_model_before_dispatch() {
        let task = ManagerTaskRecord {
            background_task_id: "bg_bad_worker_model".into(),
            model_json: Some("{not json".into()),
            agent: Some("mason".into()),
            ..Default::default()
        };
        let mut payload = json!({
            "model": {"providerID": "launch-provider", "modelID": "launch-model"},
            "agent": "launch-agent",
        });
        let before = payload.clone();

        let error = apply_task(&mut payload, &task).unwrap_err();

        assert!(error.to_string().contains("bg_bad_worker_model"));
        assert!(error.to_string().contains("unparseable JSON"));
        assert_eq!(
            payload, before,
            "a refused model cannot become a send payload"
        );
    }

    #[test]
    fn worker_prompt_refuses_legacy_model_shapes_with_task_name() {
        for stored in [r#""openai/gpt-5""#, r#"{"provider":"openai","id":"gpt-5"}"#] {
            let task = ManagerTaskRecord {
                background_task_id: "bg_legacy_worker_model".into(),
                model_json: Some(stored.into()),
                ..Default::default()
            };
            let mut payload = json!({"model": {"providerID": "launch", "modelID": "default"}});
            let before = payload.clone();

            let error = apply_task(&mut payload, &task).unwrap_err();

            assert!(error.to_string().contains("bg_legacy_worker_model"));
            assert!(error.to_string().contains("legacy model shape"));
            assert_eq!(
                payload, before,
                "legacy model data must not become a send payload"
            );
        }
    }

    #[test]
    fn worker_prompt_preserves_valid_stored_model_unchanged() {
        let model = json!({
            "providerID": "anthropic-platform",
            "modelID": "claude-opus-4-1",
            "variant": "high",
            "runner": {"provider": "anthropic", "auth": {"method": "apikey"}},
        });
        let task = ManagerTaskRecord {
            background_task_id: "bg_valid_worker_model".into(),
            model_json: Some(model.to_string()),
            ..Default::default()
        };
        let mut payload = json!({"prompt": "continue"});

        apply_task(&mut payload, &task).unwrap();

        assert_eq!(payload["model"], model);
        assert_eq!(payload["variant"], "high");
    }
}
