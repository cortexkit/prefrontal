//! Test data for replies formerly produced by an in-process routing scorer.
//! Routing policy is not reimplemented here: every answer is read from a recording.
use crate::routing_cooldown::{RouteSelectPanelInput, RouteSelectPanelResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::OnceLock;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelFact {
    #[serde(rename = "providerID")]
    pub provider_id: String,
    #[serde(rename = "modelID")]
    pub model_id: String,
    #[serde(default)]
    pub variant: Option<String>,
    #[serde(default)]
    pub prompt_defaults: Option<Value>,
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub context_window: Option<f64>,
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    pub scores: ModelScores,
    #[serde(default, rename = "costPerMTokOut")]
    pub cost_per_m_tok_out: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelScores {
    pub elo: f64,
    pub eq: f64,
    pub speed: f64,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelOrder {
    Iq,
    Eq,
    Cost,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelExtraOrder {
    Random,
    Iq,
    Eq,
    Cost,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassPanelPolicy {
    pub top_k: usize,
    pub by: PanelOrder,
    pub extra: usize,
    pub extra_by: Option<PanelExtraOrder>,
    pub floor: Option<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PanelSynthesizerPin {
    pub model: String,
    pub variant: Option<String>,
}

fn recordings() -> &'static Vec<Value> {
    static FIXTURES: OnceLock<Vec<Value>> = OnceLock::new();
    FIXTURES.get_or_init(|| {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures/routing-wire/panels.json");
        let corpus: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        corpus["cases"].as_array().unwrap().clone()
    })
}
impl ClassPanelPolicy {
    pub fn default_for_class(class: Value) -> Self {
        let case = recordings()
            .iter()
            .find(|case| {
                case["input"]["policy"].is_null()
                    && case["input"]["request"]["panelSpec"]["class"] == class
                    && case["result"]["Ok"]["policy"].is_object()
            })
            .expect("recorded default class policy");
        serde_json::from_value(case["result"]["Ok"]["policy"].clone()).unwrap()
    }
}

fn normalized(mut input: Value) -> Value {
    if let Some(facts) = input["facts"].as_array_mut() {
        for fact in facts {
            let original = fact.clone();
            *fact = json!({});
            for key in [
                "providerID",
                "modelID",
                "variant",
                "promptDefaults",
                "family",
                "contextWindow",
                "maxOutputTokens",
                "scores",
                "costPerMTokOut",
            ] {
                fact[key] = original.get(key).cloned().unwrap_or(Value::Null);
            }
        }
    }
    // Intake creates fresh consult UUIDs; supplied, reproducible seeds are left intact.
    static UUID: OnceLock<regex::Regex> = OnceLock::new();
    let uuid = UUID.get_or_init(|| {
        regex::Regex::new("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}").unwrap()
    });
    for key in ["taskId", "seed"] {
        if let Some(text) = input["request"][key].as_str() {
            input["request"][key] = json!(uuid.replace_all(text, "<consult-uuid>"));
        }
    }
    input
}

pub fn panel(
    input: &RouteSelectPanelInput,
    facts: &[ModelFact],
    policy: Option<ClassPanelPolicy>,
    pin: Option<PanelSynthesizerPin>,
) -> Result<RouteSelectPanelResult, String> {
    let request = json!({"packageTokens":input.package_tokens,"panelSpec":input.panel_spec,"seed":input.seed,"taskId":input.task_id,"excludeRouteKeys":input.exclude_route_keys});
    let key =
        normalized(json!({"request":request,"facts":facts,"policy":policy,"synthesizer_pin":pin}));
    let case = recordings()
        .iter()
        .find(|case| normalized(case["input"].clone()) == key)
        .unwrap_or_else(|| panic!("no recorded panel reply for {key}"));
    let mut result = case["result"].clone();
    fn echoes(value: &mut Value, from: &str, to: &str) {
        match value {
            Value::String(text) => *text = text.replace(from, to),
            Value::Array(values) => {
                for value in values {
                    echoes(value, from, to)
                }
            }
            Value::Object(values) => {
                for value in values.values_mut() {
                    echoes(value, from, to)
                }
            }
            _ => {}
        }
    }
    for field in ["taskId", "seed"] {
        if let (Some(from), Some(to)) = (
            case["input"]["request"][field].as_str(),
            request[field].as_str(),
        ) {
            if from != to {
                echoes(&mut result, from, to);
            }
        }
    }
    let result: Result<Value, String> = serde_json::from_value(result).unwrap();
    result.and_then(|reply| serde_json::from_value(reply).map_err(|error| error.to_string()))
}
