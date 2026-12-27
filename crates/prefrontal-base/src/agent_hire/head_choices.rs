use std::path::Path;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody};

use super::HireHarness;
use crate::catalog_follower::{shared_daemon_catalog_consumer, CatalogSlot};
use crate::runner_head::ModelRef;

pub async fn offered(
    connection_file: &Path,
    catalog: &CatalogSlot,
    target: HireHarness,
    model: &ModelRef,
) -> Result<bool, String> {
    offered_for_host(
        connection_file,
        catalog,
        target.runner_module(),
        target.name(),
        model,
        Duration::from_secs(3),
    )
    .await
    .map(|model| model.unwrap_or(false))
}

/// Ask routing whether `harness` on `runner` offers `model`.
/// `None` means the host is not available; `Some(false)` means the host is
/// available but does not offer this exact model. While routing still waits for
/// the runner's model list, the answer is an error: nobody can say yet.
pub async fn offered_for_host(
    connection_file: &Path,
    catalog: &CatalogSlot,
    runner: &str,
    harness: &str,
    model: &ModelRef,
    timeout: Duration,
) -> Result<Option<bool>, String> {
    let consumer = shared_daemon_catalog_consumer(connection_file, catalog)
        .await
        .map_err(|error| error.message)?;
    let answer = crate::routing_target::call(
        &consumer,
        BindIdentity::new(prefrontal_core::MODULE_ID, "head-choices"),
        None,
        host_choices_request(runner, harness),
        CallOptions {
            timeout,
            ..CallOptions::default()
        },
    )
    .await;
    match answer {
        Ok(body) => model_served(&body, model).map(Some),
        Err(CallError::Module(error)) if harness_unavailable(&error) => Ok(None),
        Err(error) => Err(format!("route.head_choices: {error}")),
    }
}

pub fn host_choices_request(runner: &str, harness: &str) -> Vec<u8> {
    let mut params = json!({"runner_module": runner});
    if runner != "broca" {
        params["harness"] = json!(harness);
    }
    serde_json::to_vec(&json!({"method": "route.head_choices", "params": params}))
        .expect("route.head_choices request serializes")
}

#[derive(Deserialize)]
struct ChoicesReply {
    result: Choices,
}

#[derive(Deserialize)]
struct Choices {
    models: Vec<Choice>,
    #[serde(default)]
    empty: Option<Empty>,
}

/// Why routing lists no model at all.
#[derive(Deserialize)]
struct Empty {
    reason: String,
}

#[derive(Deserialize)]
struct Choice {
    provider: String,
    model: String,
    variants: Vec<String>,
}

pub fn model_served(body: &[u8], model: &ModelRef) -> Result<bool, String> {
    let reply: ChoicesReply = serde_json::from_slice(body)
        .map_err(|error| format!("decode route.head_choices: {error}"))?;
    if reply.result.models.is_empty()
        && reply
            .result
            .empty
            .is_some_and(|empty| empty.reason == "list_pending")
    {
        return Err("route.head_choices: the runner's model list hasn't arrived yet".into());
    }
    Ok(reply.result.models.iter().any(|choice| {
        choice.provider == model.provider
            && choice.model == model.model
            && model
                .variant
                .as_ref()
                .is_none_or(|variant| choice.variants.contains(variant))
    }))
}

pub fn harness_unavailable(error: &ErrorBody) -> bool {
    error.code == "no_route"
        && error.detail.as_ref().and_then(|d| d["reason"].as_str()) == Some("harness_unavailable")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Which providers a harness can use is for routing to say: Claude Code
    /// also runs through a company's gateway, whose provider has a name of its own.
    #[tokio::test]
    async fn routing_is_asked_for_every_provider_of_a_harness() {
        let model = ModelRef {
            provider: "company-gateway".into(),
            model: "claude".into(),
            variant: None,
            service_tier: None,
        };
        let answer = offered_for_host(
            Path::new("/nonexistent/connection.json"),
            &CatalogSlot::default(),
            "thalamus-harness",
            "claude-code",
            &model,
            Duration::from_millis(200),
        )
        .await;
        assert!(answer.is_err(), "answered without asking: {answer:?}");
    }

    /// Striatum's recorded answers without a model. For up to three minutes after
    /// its start they only mean that the list is on its way.
    #[test]
    fn a_model_list_on_its_way_is_no_answer_about_a_model() {
        let recorded: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/route-head-choices-empty-v1/empty.json"
        ))
        .unwrap();
        let model = ModelRef {
            provider: "anthropic".into(),
            model: "claude".into(),
            variant: None,
            service_tier: None,
        };
        let answer =
            |name: &str| model_served(recorded[name]["reply"].to_string().as_bytes(), &model);
        assert!(answer("list-pending").is_err());
        for name in ["no-login-fits", "switched-off", "unknown-runner"] {
            assert_eq!(answer(name), Ok(false), "{name}");
        }
    }

    #[test]
    fn head_choices_pins_harness_filter_and_model_variant_wire() {
        for (harness, params) in [
            (HireHarness::Broca, json!({"runner_module":"broca"})),
            (
                HireHarness::OpenCode2,
                json!({"runner_module":"thalamus-harness","harness":"opencode2"}),
            ),
            (
                HireHarness::ClaudeCode,
                json!({"runner_module":"thalamus-harness","harness":"claude-code"}),
            ),
        ] {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&host_choices_request(
                    harness.runner_module(),
                    harness.name()
                ))
                .unwrap(),
                json!({"method":"route.head_choices","params":params})
            );
        }
        let reply = br#"{"result":{"models":[{"provider":"anthropic","model":"claude","variants":["high"]}]}}"#;
        let mut model = ModelRef {
            provider: "anthropic".into(),
            model: "claude".into(),
            variant: Some("high".into()),
            service_tier: None,
        };
        assert!(model_served(reply, &model).unwrap());
        model.variant = Some("low".into());
        assert!(!model_served(reply, &model).unwrap());
        model.variant = None;
        assert!(model_served(reply, &model).unwrap());
        model.provider = "other".into();
        assert!(!model_served(reply, &model).unwrap());
        assert!(model_served(
            br#"{"result":{"models":[{"provider":"anthropic","model":"claude"}]}}"#,
            &model
        )
        .is_err());
        assert!(!harness_unavailable(&ErrorBody::new("no_route", "test")));
        let mut refusal = ErrorBody::new("no_route", "test");
        refusal.detail = Some(json!({"reason":"harness_unavailable"}));
        assert!(harness_unavailable(&refusal));
    }
}
