//! Structured reasons a runner gave for ending a worker's run.

use serde_json::{json, Map, Value};

use crate::causes::Causes;

pub const PROGRESS_KEY: &str = "runnerCauses";

#[derive(Clone, Debug)]
pub struct RunnerCauses {
    pub module: String,
    pub causes: Causes,
}

impl RunnerCauses {
    pub fn from_error(module: &str, error: &Value) -> Option<Self> {
        Self::from_detail(module, error.get("detail")?)
    }

    fn from_detail(module: &str, detail: &Value) -> Option<Self> {
        if module.is_empty() {
            return None;
        }
        Some(Self {
            module: module.to_owned(),
            causes: Causes::from_object(detail)?,
        })
    }

    pub fn from_progress(progress_json: Option<&str>) -> Option<Self> {
        let progress: Value = serde_json::from_str(progress_json?).ok()?;
        Self::from_value(progress.get(PROGRESS_KEY)?)
    }

    pub fn from_value(value: &Value) -> Option<Self> {
        Self::from_detail(value.get("module")?.as_str()?, value)
    }

    pub fn to_value(&self) -> Value {
        json!({"module": self.module, "causes": self.causes})
    }

    pub fn write_progress(&self, progress_json: Option<&str>) -> String {
        let mut progress = progress_json
            .and_then(|raw| serde_json::from_str::<Map<String, Value>>(raw).ok())
            .unwrap_or_default();
        progress.insert(PROGRESS_KEY.into(), self.to_value());
        Value::Object(progress).to_string()
    }
}
