//! Local wire types until the Routing role contract publishes them.
use super::*;
use serde::{Deserialize, Serialize};

const GROUP: &str = "pinnable_models";
const OPERATION: &str = "route.pinnable_models";
const CONSUMER: &str = prefrontal_core::module_name!(".mason");

#[derive(Serialize)]
struct Request<'a> {
    consumer: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    query: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct PinnableModelsPage {
    pub catalog_version: Value,
    pub consumer: String,
    pub models: Vec<PinnableModel>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(try_from = "Value")]
pub struct PinnableModel {
    pub fields: ModelFields,
    // Programs need the unmodified row, including members this build doesn't read.
    pub wire: Value,
}

impl TryFrom<Value> for PinnableModel {
    type Error = serde_json::Error;

    fn try_from(wire: Value) -> Result<Self, Self::Error> {
        let fields = ModelFields::deserialize(&wire)?;
        if fields.pinnable == fields.cause.is_some() {
            return Err(serde::de::Error::custom(
                "a cause is required only for a blocked model",
            ));
        }
        Ok(Self { fields, wire })
    }
}

#[derive(Debug, Deserialize)]
pub struct ModelFields {
    pub provider: String,
    pub model: String,
    pub pinnable: bool,
    #[serde(default)]
    pub variants: Vec<String>,
    pub default_variant: Option<String>,
    #[serde(default)]
    pub service_tiers: Vec<String>,
    pub billing: Option<String>,
    pub cause: Option<Cause>,
}

#[derive(Debug, Deserialize)]
pub struct Cause {
    pub code: String,
    pub detail: Value,
}

impl Cause {
    pub fn sentence(&self) -> &str {
        let shared = self.detail["causes"].as_array().into_iter().flatten();
        let sentence = shared
            .filter_map(|cause| cause["code"].as_str())
            .chain(std::iter::once(self.code.as_str()))
            .find_map(refusal_summary::project_provider_cause_sentence);
        match sentence {
            Some(sentence) => sentence,
            None => &self.code,
        }
    }
}

pub(super) fn unavailable() -> String {
    v1_select_refusal_error(&Refusal::with(
        RefusalCode::RoutingUnavailable,
        "This Routing build doesn't serve route.pinnable_models, so it can't check which models can be pinned.",
        &json!({"operation": OPERATION}),
    ))
}

impl LazyRoutingCooldownRecorder {
    pub(super) async fn read_pinnable_models(
        &self,
        project_root: &Path,
        query: Option<&str>,
        cursor: Option<&str>,
    ) -> Result<PinnableModelsPage, String> {
        if query.is_some_and(|query| query.len() > 256) {
            return Err(v1_select_refusal_error(&Refusal::invalid_request(
                "query",
                "Query must be at most 256 bytes.",
            )));
        }
        let recorder = self
            .spending_recorder(Some(project_root), None)
            .await
            .map_err(|message| spending_scope_refusal(&message))?;
        let project = recorder.selection_project(Some(project_root)).await;
        let lease = recorder.lease_project(project.as_deref()).await?;
        let provider = recorder.v1_provider(&lease).await?;
        if !provider
            .description
            .capabilities
            .iter()
            .any(|group| group == GROUP)
        {
            return Err(unavailable());
        }

        let request = Request {
            consumer: CONSUMER,
            query,
            cursor,
        };
        let reply = recorder
            .send(&lease, OPERATION, json!(request))
            .await
            .map_err(|error| {
                // Routing's invalid-request field and other structured refusals are
                // passed through, rather than recast as local search results.
                if let RoutingCallError::Transport(error) = error {
                    return format!("{OPERATION}: {error}");
                }
                routing_panels::call_error(error)
            })?;
        cortexkit_role_routing::wire::read_reply(&reply).map_err(|error| error.to_string())
    }
}
