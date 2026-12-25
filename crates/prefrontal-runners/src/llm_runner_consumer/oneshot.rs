use serde_json::Value;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmOneshotParams {
    pub prompt: String,
    /// Internal opt-in for sibling comment-review calls sharing a stable prefix.
    /// Wire llm.oneshot callers cannot enable this via a workload or cache field.
    pub comment_review_prefix: Option<String>,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    /// Present for one-shot requests associated with a named workload, such as
    /// comment clarity. Internal utility one-shots keep their existing Broca path.
    pub workload: Option<String>,
    /// Accepted for wire compatibility and deliberately UNUSED for the bind:
    /// oneshots bind to the daemon's stable root because a caller-supplied
    /// worktree path is reclaimed out from under paused runs (the bind triple
    /// is a paused run's only address). Kept so old dists sending it decode.
    pub directory: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmOneshotOutcome {
    Emit(Value),
    Cancelled,
}

impl LlmOneshotParams {
    pub fn parse(params: &Value) -> Result<Self, String> {
        if params.get("maxWaitMs").is_some() {
            return Err("llm.oneshot no longer takes maxWaitMs: model work has no time limit. Send the request without it.".to_string());
        }
        let prompt = params
            .get("prompt")
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "prompt must be a non-empty string".to_string())?;
        let model = params
            .get("model")
            .and_then(Value::as_object)
            .ok_or_else(|| "model must be an object".to_string())?;
        let provider = model
            .get("provider")
            .or_else(|| model.get("providerID"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "model.provider must be a non-empty string".to_string())?;
        let model_id = model
            .get("model")
            .or_else(|| model.get("modelID"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| "model.model must be a non-empty string".to_string())?;
        let policy = params
            .get("workload")
            .and_then(Value::as_str)
            .and_then(crate::short_model_calls::for_lane)
            .unwrap_or(crate::short_model_calls::ONESHOT);
        let variant = policy.variant.map(str::to_string);
        let workload = params
            .get("workload")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let directory = match params.get("directory") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    let path = PathBuf::from(trimmed);
                    let canonical = std::fs::canonicalize(&path).map_err(|error| {
                        format!(
                            "directory {} could not be canonicalized: {error}",
                            path.display()
                        )
                    })?;
                    Some(canonical)
                }
            }
            Some(_) => return Err("directory must be a string".to_string()),
        };
        Ok(Self {
            prompt,
            comment_review_prefix: None,
            provider,
            model: model_id,
            variant,
            workload,
            directory,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::LlmOneshotParams;
    use serde_json::json;

    #[test]
    fn oneshot_rejects_max_wait_ms() {
        let mut params = json!({"prompt":"p", "model":{"provider":"p", "model":"m"}});
        assert!(LlmOneshotParams::parse(&params).is_ok());
        for value in [json!(1), json!(0), json!(null), json!("1")] {
            params["maxWaitMs"] = value;
            let error = LlmOneshotParams::parse(&params).expect_err("maxWaitMs must be refused");
            assert!(error.contains("maxWaitMs"), "{error}");
        }
    }
}
