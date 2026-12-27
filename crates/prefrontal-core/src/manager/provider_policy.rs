//! Request-specific provider refusals, distinct from account and route failures.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::ManagerTaskRecord;

pub const PROVIDER_POLICY_REFUSAL: &str = "provider_policy_refusal";
pub const PROGRESS_KEY: &str = "providerPolicyRefusal";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPolicyRefusal {
    pub provider: String,
    pub provider_code: String,
    pub refused_at: i64,
}

/// Which kind of input a worker send carried: the launch brief, or a prompt the owner sent to
/// the execution after launch (a steer into a running worker, a follow-up that revives a
/// finished one, or a resume that carries owner text). Core records it when it builds the
/// send, so a refusal notice can say whether a plain retry, which resends only the item's
/// original brief, would drop what the provider refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendInput {
    /// The launch brief. Also the reading for executions whose sends predate this record.
    #[default]
    Brief,
    /// Owner-written text sent after launch.
    OwnerPrompt,
}

pub fn is_policy_code(code: &str) -> bool {
    matches!(
        code,
        "cyber_policy" | "bio_policy" | "misalignment_policy_violation" | "content_filter"
    )
}

impl ProviderPolicyRefusal {
    /// Broca normalizes successful safety stops to `content_filter`; HTTP/in-band
    /// refusals retain their provider code. A bare permanent/400 is not policy evidence.
    pub fn from_error(provider: &str, error: &Value, refused_at: i64) -> Option<Self> {
        let code = error
            .get("provider_code")
            .or_else(|| error.get("providerCode"))?
            .as_str()?;
        (is_policy_code(code) && !provider.is_empty()).then(|| Self {
            provider: provider.to_string(),
            provider_code: code.to_string(),
            refused_at,
        })
    }

    /// Read older core failures without guessing from their message prose. Older
    /// core flattened Broca's typed fields into `provider code <code>; HTTP ...`.
    /// Keep those executions useful when the daemon upgrades before their retry.
    pub fn from_task(task: &ManagerTaskRecord) -> Option<Self> {
        Self::from_progress(task.progress_json.as_deref()).or_else(|| {
            Self::from_legacy_task_fields(
                task.task_state.as_deref(),
                task.terminal_reason.as_deref(),
                task.last_error.as_deref(),
                task.model_json.as_deref(),
                task.completed_at.unwrap_or(task.time_updated),
            )
        })
    }

    pub fn from_progress(progress_json: Option<&str>) -> Option<Self> {
        progress_json
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|value| value.get(PROGRESS_KEY).cloned())
            .and_then(|value| serde_json::from_value::<Self>(value).ok())
    }

    pub fn from_legacy_task_fields(
        task_state: Option<&str>,
        terminal_reason: Option<&str>,
        last_error: Option<&str>,
        model_json: Option<&str>,
        refused_at: i64,
    ) -> Option<Self> {
        if !matches!(task_state, Some("error" | "interrupt")) {
            return None;
        }
        let code = if terminal_reason == Some("provider_refused") {
            "content_filter"
        } else {
            last_error?
                .split_once("provider code ")?
                .1
                .split(';')
                .next()?
                .trim()
        };
        let model: Value = serde_json::from_str(model_json?).ok()?;
        let provider = model
            .get("providerID")
            .or_else(|| model.get("providerId"))
            .and_then(Value::as_str)
            .or_else(|| {
                model
                    .as_str()?
                    .split_once('/')
                    .map(|(provider, _)| provider)
            })?;
        Self::from_error(
            provider,
            &serde_json::json!({"provider_code":code}),
            refused_at,
        )
    }

    /// The owner's retry instructions for this refusal. `refused` is the kind of input the
    /// refused execution last received: a refused owner prompt is not part of the item's
    /// brief, so the advice says that the retry sends it again too. `pin` is the work item's
    /// model pin, which a plain retry reuses. A pin on the refused provider cannot move to
    /// another provider, and routing now excludes that provider for the item, so a plain
    /// retry is refused: the advice names the two retries that do work instead.
    pub fn retry_advice(&self, item: &str, refused: SendInput, pin: Option<&str>) -> String {
        let (provider, code) = (&self.provider, &self.provider_code);
        if let Some(pin) = pin.filter(|pin| {
            pin.split_once('/')
                .is_some_and(|(pin_provider, _)| pin_provider == provider)
        }) {
            let pinned = format!("{provider} refused this item ({code}), and the item is pinned to {pin}, which routing now excludes after that refusal, so a plain retry is refused.");
            if refused == SendInput::OwnerPrompt {
                return format!("{pinned} The refused input was an owner prompt sent after launch, not the original brief. To retry on {provider}, reword the brief: work(action=\"run\", id=\"{item}\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief. To run on another provider instead, retry with a different pin: work(action=\"run\", id=\"{item}\", model=\"<provider/model>\"), which sends the original brief and that prompt again.");
            }
            return format!("{pinned} To retry on {provider}, reword the brief: work(action=\"run\", id=\"{item}\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief. To run the same brief on another provider instead, retry with a different pin: work(action=\"run\", id=\"{item}\", model=\"<provider/model>\").");
        }
        // A campaign's dispatcher doesn't wait for its owner after a refusal.
        if item.starts_with("wi:ct_") {
            return format!("{provider} refused this slice's input ({code}) and is left out for the slice from now on. The campaign starts the slice again by itself, usually within a minute and while it has attempts left: with another provider, from the work saved so far. A command that the stopped worker had running isn't handed over. If no other provider should get this input, stop the slice now: work(action=\"cancel\", id=\"{item}\").");
        }
        if refused == SendInput::OwnerPrompt {
            return format!("By default the retry will use a different provider: {} is excluded for this work item after its {} refusal. The refused input was an owner prompt sent after launch, not the original brief. A plain retry sends the original brief and that prompt again: work(action=\"run\", id=\"{item}\"). To explicitly re-allow refused providers for one attempt, the owner may use work(action=\"run\", id=\"{item}\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief; a new refusal is recorded as usual.", self.provider, self.provider_code);
        }
        format!("By default the retry will use a different provider: {} is excluded for this work item after its {} refusal. Retry with work(action=\"run\", id=\"{item}\"); no rewording or model override is needed. To explicitly re-allow refused providers for one attempt, the owner may use work(action=\"run\", id=\"{item}\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief; a new refusal is recorded as usual.", self.provider, self.provider_code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn provider_policy_codes_are_typed_without_treating_every_400_as_a_refusal() {
        for code in [
            "cyber_policy",
            "bio_policy",
            "misalignment_policy_violation",
            "content_filter",
        ] {
            let refusal = ProviderPolicyRefusal::from_error(
                "openai",
                &json!({"class":"permanent","provider_code":code,"status":400}),
                123,
            )
            .unwrap();
            assert_eq!(refusal.provider, "openai");
            assert_eq!(refusal.provider_code, code);
            assert_eq!(refusal.refused_at, 123);
        }
        for code in [
            "invalid_prompt",
            "permission_denied",
            "insufficient_quota",
            "billing_exhausted",
            "context_length_exceeded",
            "invalid_request_error",
        ] {
            assert!(
                ProviderPolicyRefusal::from_error(
                    "openai",
                    &json!({"class":"permanent","provider_code":code,"status":400}),
                    123
                )
                .is_none(),
                "{code}"
            );
        }
        assert!(ProviderPolicyRefusal::from_error(
            "openai",
            &json!({"class":"permanent","status":400,"message":"content policy"}),
            123
        )
        .is_none());
        assert!(ProviderPolicyRefusal::from_error(
            "xai",
            &json!({"providerCode":"content_filter"}),
            123
        )
        .is_some());
    }

    fn refusal() -> ProviderPolicyRefusal {
        ProviderPolicyRefusal {
            provider: "openai".into(),
            provider_code: "cyber_policy".into(),
            refused_at: 123,
        }
    }

    #[test]
    fn refused_launch_brief_keeps_the_plain_retry_advice() {
        assert_eq!(
            refusal().retry_advice("wi_1", SendInput::Brief, None),
            "By default the retry will use a different provider: openai is excluded for this work item after its cyber_policy refusal. Retry with work(action=\"run\", id=\"wi_1\"); no rewording or model override is needed. To explicitly re-allow refused providers for one attempt, the owner may use work(action=\"run\", id=\"wi_1\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief; a new refusal is recorded as usual."
        );
    }

    #[test]
    fn refused_owner_prompt_advice_says_a_plain_retry_sends_it_again() {
        assert_eq!(
            refusal().retry_advice("wi_1", SendInput::OwnerPrompt, None),
            "By default the retry will use a different provider: openai is excluded for this work item after its cyber_policy refusal. The refused input was an owner prompt sent after launch, not the original brief. A plain retry sends the original brief and that prompt again: work(action=\"run\", id=\"wi_1\"). To explicitly re-allow refused providers for one attempt, the owner may use work(action=\"run\", id=\"wi_1\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief; a new refusal is recorded as usual."
        );
    }

    #[test]
    fn a_campaigns_owner_reads_that_the_slice_goes_on_and_how_to_stop_it() {
        let slice = "wi:ct_00000000-0000-4000-8000-000000000001:0:s6";
        for refused in [SendInput::Brief, SendInput::OwnerPrompt] {
            let advice = refusal().retry_advice(slice, refused, None);
            assert!(advice.contains("by itself"), "{advice}");
            assert!(
                advice.contains(&format!("work(action=\"cancel\", id=\"{slice}\")")),
                "{advice}"
            );
            assert!(!advice.contains("action=\"run\""), "{advice}");
        }
    }

    /// A pin on another provider is not excluded by this refusal, so a plain retry still
    /// works and the advice stays the plain-retry text.
    #[test]
    fn a_pin_on_another_provider_keeps_the_plain_retry_advice() {
        for refused in [SendInput::Brief, SendInput::OwnerPrompt] {
            assert_eq!(
                refusal().retry_advice("wi_1", refused, Some("anthropic/claude-opus-4-8")),
                refusal().retry_advice("wi_1", refused, None)
            );
        }
    }

    #[test]
    fn a_pin_on_the_refused_provider_says_a_plain_retry_is_refused() {
        assert_eq!(
            refusal().retry_advice("wi_1", SendInput::Brief, Some("openai/gpt-6.2-sol:xhigh")),
            "openai refused this item (cyber_policy), and the item is pinned to openai/gpt-6.2-sol:xhigh, which routing now excludes after that refusal, so a plain retry is refused. To retry on openai, reword the brief: work(action=\"run\", id=\"wi_1\", prompt=\"<new reworded brief>\", retry_refused_provider=true). The new prompt replaces the original brief. To run the same brief on another provider instead, retry with a different pin: work(action=\"run\", id=\"wi_1\", model=\"<provider/model>\")."
        );
        let owner = refusal().retry_advice(
            "wi_1",
            SendInput::OwnerPrompt,
            Some("openai/gpt-6.2-sol:xhigh"),
        );
        assert!(owner.contains("so a plain retry is refused"), "{owner}");
        assert!(
            owner.contains("which sends the original brief and that prompt again"),
            "{owner}"
        );
        assert!(owner.contains("model=\"<provider/model>\")"), "{owner}");
        assert!(
            !owner.contains("no rewording or model override is needed"),
            "{owner}"
        );
    }

    #[test]
    fn send_input_defaults_to_the_brief_for_unrecorded_sends() {
        assert_eq!(SendInput::default(), SendInput::Brief);
        assert_eq!(json!(SendInput::OwnerPrompt), json!("owner_prompt"));
    }
}
