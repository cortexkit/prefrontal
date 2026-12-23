/// A manager-op failure (code + message) the wire layer maps to an Error frame.
#[derive(Clone, Debug)]
pub struct ManagerOpError {
    pub code: &'static str,
    pub message: String,
}

impl From<prefrontal_core::campaign::CampaignStoreError> for ManagerOpError {
    fn from(error: prefrontal_core::campaign::CampaignStoreError) -> Self {
        if error.0.contains("spec_refire_live_successor_exists") {
            return Self {
                code: "spec_refire_live_successor_exists",
                message: error.to_string(),
            };
        }
        Self::store(error)
    }
}

impl From<prefrontal_core::ask::store::AskStoreError> for ManagerOpError {
    fn from(error: prefrontal_core::ask::store::AskStoreError) -> Self {
        Self::store(error)
    }
}

impl ManagerOpError {
    pub fn delegated_launch_frozen() -> Self {
        Self {
            code: "agent_move_frozen",
            message: "This agent is moving to another computer, so it can't start new delegated work now. Start it again once the move finishes.".into(),
        }
    }

    pub fn delegated_launch_store(error: impl std::fmt::Display + std::any::Any) -> Self {
        if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&error.to_string()) {
            Self::delegated_launch_frozen()
        } else {
            Self::store(error)
        }
    }

    /// Transport wrappers render the message and may hide the separate code.
    /// Keep work refusals self-contained even if a lower layer had no diagnostic.
    pub fn work_refusal(mut self, action: &str) -> Self {
        let detail = if self.message.trim().is_empty() {
            "settlement verification failed without a diagnostic".to_string()
        } else {
            self.message
        };
        self.message = format!(
            "{}: {detail}\nReview work(action=\"show\", id=...) and correct the request or repository state before retrying {action}.",
            self.code
        );
        self
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
    pub fn store(error: impl std::fmt::Display + std::any::Any) -> Self {
        if let Some(error) = (&error as &dyn std::any::Any)
            .downcast_ref::<prefrontal_core::work_graph::store::WorkGraphStoreError>(
        ) {
            let text = match prefrontal_core_store::StoreFailure::decode(&error.0) {
                prefrontal_core_store::StoreFailure::Refusal(text) => Some(text),
                prefrontal_core_store::StoreFailure::Unmarked => Some(error.0.as_str()),
                prefrontal_core_store::StoreFailure::Backend => None,
            };
            if let Some(
                refusal @ prefrontal_core_store::WorkGraphRefusal::ExecutionNotDelivering { .. },
            ) = text.and_then(prefrontal_core_store::WorkGraphRefusal::decode)
            {
                return Self {
                    code: refusal.reply_code(),
                    message: refusal.text(),
                };
            }
        }
        let is_invariant = (&error as &dyn std::any::Any)
            .downcast_ref::<prefrontal_core::consult::ConsultStoreError>()
            .is_some_and(prefrontal_core::consult::ConsultStoreError::is_invariant);
        Self {
            code: if is_invariant {
                "store_invariant"
            } else {
                "store_error"
            },
            message: error.to_string(),
        }
    }

    /// A PERMANENTLY corrupt persisted value (e.g. a Completed create intent whose result_json is
    /// missing/undecodable): distinct from a TRANSIENT store_error so a caller can terminalize the
    /// task instead of failing closed + retrying forever against data that will never decode.
    pub fn corrupt(message: impl Into<String>) -> Self {
        Self {
            code: "corrupt_data",
            message: message.into(),
        }
    }
    pub fn integration_ref_not_found(reference: &str, detail: impl std::fmt::Display) -> Self {
        Self {
            code: "integration_ref_not_found",
            message: format!(
                "integration_ref {reference:?} does not resolve to an existing commit: {detail}"
            ),
        }
    }
    pub fn executor(message: impl Into<String>) -> Self {
        Self {
            code: "executor_error",
            message: message.into(),
        }
    }
    pub fn unknown(method: &str) -> Self {
        Self {
            code: "unknown_method",
            message: format!("unknown method '{method}'"),
        }
    }
}

/// A failed operation mapped to an Error frame, with optional structured detail.
#[derive(Debug)]
pub struct OpError {
    pub detail: Option<serde_json::Value>,
    pub code: &'static str,
    pub message: String,
    pub retry_after_ms: Option<i64>,
}

use crate::{athena_render, clock::now_ms};
use prefrontal_core::consult::types::LlmAttemptRecord;

impl ManagerOpError {
    pub fn draft_invalid(message: impl Into<String>) -> Self {
        Self {
            code: "draft_invalid",
            message: message.into(),
        }
    }
    pub fn spec_draft_too_large(
        measured_bytes: usize,
        section_breakdown: &[(String, usize)],
    ) -> Self {
        let pipeline_bytes: usize = section_breakdown
            .iter()
            .filter(|(name, _)| name == SPEC_REFIRE_RULINGS_SECTION)
            .map(|(_, bytes)| *bytes)
            .sum();
        let counted_sections = section_breakdown
            .iter()
            .filter(|(name, _)| name != SPEC_REFIRE_RULINGS_SECTION)
            .count();
        let section_share = SPEC_DRAFT_MAX_BYTES / counted_sections.max(1);
        let mut over_share = section_breakdown
            .iter()
            .filter(|(name, bytes)| name != SPEC_REFIRE_RULINGS_SECTION && *bytes > section_share)
            .cloned()
            .collect::<Vec<_>>();
        over_share.sort_by(|(left_name, left_bytes), (right_name, right_bytes)| {
            right_bytes
                .cmp(left_bytes)
                .then_with(|| left_name.cmp(right_name))
        });
        let effective_bytes = measured_bytes.saturating_sub(pipeline_bytes);
        let exempt_sections = section_breakdown
            .iter()
            .filter(|(name, _)| name == SPEC_REFIRE_RULINGS_SECTION)
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        let size_line = spec_size_line(
            measured_bytes,
            effective_bytes,
            SPEC_DRAFT_MAX_BYTES,
            pipeline_bytes,
            &exempt_sections,
        );
        let mut message = format!(
            "{size_line}\nSections over their equal {section_share}-byte share (section bodies only):"
        );
        if over_share.is_empty() {
            message.push_str(" none");
        } else {
            for (section, bytes) in over_share {
                message.push_str(&format!("\n- {section}: {bytes} bytes"));
            }
        }
        message.push_str(
            "\nOwner options: revise this first-fire draft or fire a fresh validation-only draft. Lineage folds use the same ceiling as a consolidation trigger at merge time.",
        );
        Self {
            code: "spec_draft_too_large",
            message,
        }
    }
    pub fn spec_refire_source_not_found(source_id: &str) -> Self {
        Self {
            code: "spec_refire_source_not_found",
            message: format!("spec refire source campaign {source_id} was not found"),
        }
    }
    pub fn spec_refire_source_busy(source_id: &str, attempts: &[LlmAttemptRecord]) -> Self {
        Self {
            code: "spec_refire_source_busy",
            message: format!(
                "campaign {source_id} still has prepared, sent, or canceling attempts; settle or cancel them before refiring\n{}",
                athena_render::render_open_spec_attempts(
                    &spec_open_attempt_rows(attempts),
                    now_ms() as f64
                ),
            ),
        }
    }
    pub fn spec_refire_live_successor_exists(source_id: &str, successor_id: &str) -> Self {
        Self {
            code: "spec_refire_live_successor_exists",
            message: format!(
                "Campaign {source_id} already has a live successor, {successor_id}, so nothing was refired. Send your rulings to {successor_id} instead: answer its parked question, or refire it once it has stopped."
            ),
        }
    }
    pub fn spec_refire_source_not_terminal(
        source_id: &str,
        phase: &str,
        terminal_outcome: Option<&str>,
    ) -> Self {
        if phase == "superseded" {
            if let Some(successor) =
                terminal_outcome.and_then(|outcome| outcome.strip_prefix("superseded by "))
            {
                return Self {
                    code: "spec_refire_source_not_terminal",
                    message: format!(
                        "campaign {source_id} was superseded by {successor}; refire {successor} once it is terminal or owner-released parked, rather than this superseded campaign"
                    ),
                };
            }
        }
        Self {
            code: "spec_refire_source_not_terminal",
            message: format!(
                "campaign {source_id} is in {phase}, not escalation_parked for chair rulings or terminal; answer its owner decision or cancel it first (terminal outcome {})",
                terminal_outcome.unwrap_or("none")
            ),
        }
    }
    pub fn spec_refire_rulings_invalid(message: impl Into<String>) -> Self {
        Self {
            code: "spec_refire_rulings_invalid",
            message: message.into(),
        }
    }
    pub fn mint_only_requires_owner_decision(source_id: &str) -> Self {
        Self {
            code: "mint_only_requires_owner_decision",
            message: format!(
                "mint_only_requires_owner_decision: campaign {source_id} has no compatible owner fold-and-mint or park decision and is not a failed or settled validation-only source. Write or revise a structured draft, then call work(action=\"spec\", draft=\"<absolute path to the draft>\") to review and fold a fresh campaign; no decision record on {source_id} is required for that call"
            ),
        }
    }
}

use prefrontal_core::consult::types::LlmAttemptState;
use serde_json::{json, Value};

pub const SPEC_DRAFT_MAX_BYTES: usize = 100_000;

pub const SPEC_REFIRE_RULINGS_SECTION: &str = "chair_rulings__refire_";

/// Open attempts are independent of the campaign's presented phase and minted
/// slices. In particular, a previous synthesis epoch may still need cancellation
/// while the campaign presents an owner park.
pub fn spec_open_attempt_rows(attempts: &[LlmAttemptRecord]) -> Value {
    json!(attempts
        .iter()
        .filter(|attempt| matches!(
            attempt.state,
            LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
        ))
        .map(|attempt| {
            let wait = (attempt.state == LlmAttemptState::Prepared)
                .then(|| {
                    crate::routing_wait::RoutingWait::from_error_json(attempt.error_json.as_deref())
                })
                .flatten();
            let mut row = json!({
            "attemptId": attempt.attempt_id,
            "role": attempt.subject_key,
            "phase": attempt.phase.token(),
            "state": attempt.state.token(),
            "startedAtMs": attempt.created_at,
            });
            if let Some(wait) = wait {
                row["routingWait"] = json!(wait.message());
                row["retryAtMs"] = json!(wait.retry_at);
                row["refusalCode"] = json!(wait.reason);
            }
            row
        })
        .collect::<Vec<_>>())
}

pub fn format_fold_budget_bytes(bytes: usize) -> String {
    let digits = bytes.to_string();
    let mut formatted = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.bytes().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            formatted.push(',');
        }
        formatted.push(char::from(digit));
    }
    formatted
}

pub fn spec_size_line(
    raw_bytes: usize,
    counted_bytes: usize,
    ceiling_bytes: usize,
    exempt_bytes: usize,
    exempt_sections: &[String],
) -> String {
    let sections = if exempt_sections.is_empty() {
        "none".to_string()
    } else {
        exempt_sections.join(", ")
    };
    format!(
        "counted {} of {} (raw {}; exempt {}: {})",
        format_fold_budget_bytes(counted_bytes),
        format_fold_budget_bytes(ceiling_bytes),
        format_fold_budget_bytes(raw_bytes),
        format_fold_budget_bytes(exempt_bytes),
        sections,
    )
}
