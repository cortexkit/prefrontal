//! Spending-limit evidence and the cost restriction carried by one piece of work.

use super::{
    mode3_capability_advertised, LlmRunnerConsumer, LlmRunnerConsumerError,
    LlmRunnerLineageRunState, LlmRunnerSendReply, LlmRunnerSendResponse, RecordedSend,
    OP_SESSION_SEND,
};
use cortexkit_role_budget::{RefuseReason, Scope, SpendLimit, SpendLimitReached};
use cortexkit_role_llm_runner::{
    capabilities::{DECISION_ACCOUNTS_ONLY, ON_SPEND_LIMIT},
    errors::{provider_codes, SPEND_LIMIT_REACHED},
    send::REASON_SPEND_LIMIT_REACHED,
};
use cortexkit_role_routing::{capabilities::COST_NOTHING_EXTRA, cost::Cost};
use prefrontal_core::effects::DispatchOutcome;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CallError;

pub use cortexkit_role_llm_runner::send::{OnSpendLimit, ON_SPEND_LIMIT_FIELD};

const DECLINED_REASON: &str = "declined";
pub use prefrontal_core_store::inbox::SPEND_LIMIT_DECLINED;

/// Why a request ended, for the agent that made it.
pub const DECLINED_REQUEST: &str = "The person didn't allow what this request costs.";
/// The same for a worker, read by the agent it works for.
pub const DECLINED_WORKER: &str = "The person didn't allow what the next request of this worker costs, so it stopped. Its work so far is kept. Don't start it again on your own: ask the person first. A new start asks about the cost again.";

/// A pin is a person's choice. An unpinned run can switch only when the router
/// can select a restricted decision and the runner can follow that restriction.
pub fn may_switch_for_spend_limit(
    model_pinned: bool,
    routing_groups: &[String],
    runner_description: Option<&Value>,
) -> bool {
    !model_pinned
        && routing_groups
            .iter()
            .any(|group| group == COST_NOTHING_EXTRA)
        && runner_description.is_some_and(|description| {
            mode3_capability_advertised(description, ON_SPEND_LIMIT)
                && mode3_capability_advertised(description, DECISION_ACCOUNTS_ONLY)
        })
}

/// Added in llm-runner 0.10.114, after the pinned contract.
const CARD_WITHDRAWAL: &str = "card_withdrawal";

/// Whether a run that waits at a spending limit may be ended for a free model. Without this
/// group its card stays with the person although nothing waits for the answer any more.
pub fn may_end_run_waiting_at_limit(runner_description: Option<&Value>) -> bool {
    runner_description
        .is_some_and(|description| mode3_capability_advertised(description, CARD_WITHDRAWAL))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SpendLimitEvidence {
    #[default]
    NoLimit,
    MaySwitch(SpendLimitReached),
    CannotSwitch(Option<SpendLimitReached>),
    Declined {
        resets_at_ms: Option<u64>,
    },
}

impl SpendLimitEvidence {
    pub fn from_refusal(code: &str, detail: Option<&Value>) -> Self {
        if code != SPEND_LIMIT_REACHED {
            return Self::NoLimit;
        }
        Self::from_detail(detail)
    }

    pub fn from_receipt(reply: &LlmRunnerSendReply) -> Self {
        if reply.correlation.explicit_not_delivered
            && matches!(&reply.response, LlmRunnerSendResponse::NotDelivered { reason }
                if reason == REASON_SPEND_LIMIT_REACHED)
        {
            return Self::from_detail(reply.correlation.spend_limit_detail.as_ref());
        }
        Self::NoLimit
    }

    /// Read the error of a terminal run, not the detail of a pause or live status.
    pub fn from_run_end(state: LlmRunnerLineageRunState, error: Option<&Value>) -> Self {
        match error {
            Some(error)
                if state == LlmRunnerLineageRunState::Error
                    && error["provider_code"] == provider_codes::SPEND_LIMIT_REACHED =>
            {
                Self::from_detail(error.get("detail"))
            }
            _ => Self::NoLimit,
        }
    }

    fn from_detail(detail: Option<&Value>) -> Self {
        let Some(mut detail) = detail.cloned() else {
            return Self::CannotSwitch(None);
        };
        // A person denied this request, not just this route. Even an incomplete
        // limit record must not cause another send and ask them the same question.
        if detail["limit"]["reason"] == DECLINED_REASON {
            return Self::Declined {
                resets_at_ms: detail["limit"]["resets_at_ms"].as_u64(),
            };
        }
        // A missing reset doesn't deny evidence of the limit. The budget type
        // requires a timestamp; zero represents no usable reset in the journal.
        if let Some(limit) = detail.get_mut("limit").and_then(Value::as_object_mut) {
            limit.entry("resets_at_ms").or_insert(json!(0));
        }
        let Ok(detail) = serde_json::from_value::<SpendLimitReached>(detail) else {
            return Self::CannotSwitch(None);
        };
        let scope_allows_switch = match detail.limit.scope {
            Scope::Alfonso | Scope::Project | Scope::Overall => true,
            Scope::SignIn => detail.keys_exhausted,
            // Unknown scopes may have conditions we cannot check.
            _ => false,
        };
        let reached = match detail.limit.reason {
            None | Some(RefuseReason::LimitReached) => true,
            Some(RefuseReason::TotalsUnsynced) => false,
            // An unrecognized reason doesn't establish that spending reached the limit.
            Some(_) => false,
        };
        if scope_allows_switch && reached {
            Self::MaySwitch(detail)
        } else {
            Self::CannotSwitch(Some(detail))
        }
    }
}

/// Stored beside the one job, lookup, or review it applies to. Drop it when
/// the original run resumes: that is proof the limit no longer holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpendRestriction {
    pub limit_id: Option<String>,
    pub scope: Scope,
    pub resets_at_ms: Option<u64>,
    pub next_try_at_ms: Option<u64>,
    pub switch_attempts: u32,
}

pub const WORKER_RESTRICTION: &str = "spendRestriction";
pub const WORKER_SPEND_CONTINUATION: &str = "worker_spend_continuation";

pub fn worker_restriction(routing: &Value) -> Option<SpendRestriction> {
    serde_json::from_value(routing.get(WORKER_RESTRICTION)?.clone()).ok()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSpendRefusal {
    pub effect_id: String,
    pub send_id: String,
    pub run_id: Option<String>,
    pub restriction: Option<SpendRestriction>,
}

pub fn worker_send_refuses_at_limit(send: &RecordedSend) -> bool {
    send.request[ON_SPEND_LIMIT_FIELD] == "refuse"
}

pub fn worker_send_declined(state: &super::LlmRunnerRunState) -> bool {
    state
        .last_send
        .as_ref()
        .is_some_and(|send| send_declined(state, &send.send_id))
}

pub(super) fn send_declined(state: &super::LlmRunnerRunState, send_id: &str) -> bool {
    state
        .last_send_refusal
        .as_ref()
        .is_some_and(|refusal| refusal.reason == SPEND_LIMIT_DECLINED && refusal.send_id == send_id)
}

/// Whether a stored refusal, with its `code` and `detail`, is the person's no.
pub(super) fn refusal_declined(refusal: &Value) -> bool {
    matches!(
        SpendLimitEvidence::from_refusal(
            refusal["code"].as_str().unwrap_or_default(),
            refusal.get("detail"),
        ),
        SpendLimitEvidence::Declined { .. }
    )
}

pub(super) fn declined_outcome(error_json: Option<String>) -> DispatchOutcome {
    DispatchOutcome::Terminal {
        error_code: Some(SPEND_LIMIT_DECLINED.into()),
        error_json,
    }
}

/// The runner's answer to a declined send, rebuilt from the stored refusal.
pub(super) fn declined_reply(
    refusal: Option<&Value>,
) -> Option<serde_json::Result<LlmRunnerSendReply>> {
    let refusal = refusal.filter(|refusal| refusal_declined(refusal))?;
    Some(serde_json::from_value(json!({
        "state": "not_delivered", "reason": refusal["code"], "detail": refusal["detail"],
    })))
}

impl SpendRestriction {
    pub fn new(limit: &SpendLimit, now_ms: u64) -> Self {
        Self {
            limit_id: limit.id.clone(),
            scope: limit.scope.clone(),
            resets_at_ms: Some(limit.resets_at_ms).filter(|reset| *reset > now_ms),
            next_try_at_ms: None,
            switch_attempts: 0,
        }
    }

    pub fn cost_at(&self, now_ms: u64) -> Option<Cost> {
        self.resets_at_ms
            .is_none_or(|reset| now_ms < reset)
            .then_some(Cost::NothingExtra)
    }
}

pub const SPEND_LIMIT_GROUP_UNDECLARED: &str = "on_spend_limit_undeclared";

/// Local failure before a request reached the runner, not a runner's refusal.
#[derive(Debug)]
pub struct SpendLimitSendUndeclared;

impl std::fmt::Display for SpendLimitSendUndeclared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("this program can't be told to stop at a spending limit, so nothing was sent")
    }
}

impl std::error::Error for SpendLimitSendUndeclared {}

pub(super) fn map_send_group_error(error: CallError) -> Result<LlmRunnerConsumerError, CallError> {
    match error {
        CallError::NotSent(reason) if reason.is::<SpendLimitSendUndeclared>() => {
            Ok(LlmRunnerConsumerError::Module {
                method: OP_SESSION_SEND.into(),
                code: SPEND_LIMIT_GROUP_UNDECLARED.into(),
                message: reason.to_string(),
                detail: Some(json!({"field": ON_SPEND_LIMIT_FIELD})),
            })
        }
        other => Err(other),
    }
}

pub(super) fn set_send_option(request: &mut Value, value: Option<OnSpendLimit>) {
    if let Some(value) = value {
        request[ON_SPEND_LIMIT_FIELD] = json!(value);
    }
}

pub(super) fn check_send_group(request: &Value, description: &Value) -> Result<(), CallError> {
    if request.get(ON_SPEND_LIMIT_FIELD).is_some()
        && !mode3_capability_advertised(description, ON_SPEND_LIMIT)
    {
        return Err(CallError::NotSent(Box::new(SpendLimitSendUndeclared)));
    }
    Ok(())
}

impl LlmRunnerConsumer {
    pub(super) async fn check_send_spend_limit(&self, request: &Value) -> Result<(), CallError> {
        if request.get(ON_SPEND_LIMIT_FIELD).is_some() {
            // Check the connected runner, not the description saved with the send.
            let description = self.describe_for_send_admission().await?;
            check_send_group(request, &description)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm_runner_consumer::{
        build_send_payload_with_spend_limit, LlmRunnerRunResult, RawCallTransport, RecordedSend,
    };
    use std::sync::{Arc, Mutex};
    use subc_client_rs::CallOptions;
    use subc_protocol::{BindIdentity, RouteTarget};

    fn example() -> Value {
        serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
        )
        .unwrap()
    }

    /// Model Runner 0.4.306 tells a person's no from a full limit only in `limit.reason`.
    #[test]
    fn recorded_ends_tell_a_no_from_a_full_limit() {
        let set = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-declined-v1"
        );
        let mut read = 0;
        for file in std::fs::read_dir(set).unwrap() {
            let file = file.unwrap();
            let name = file.file_name().into_string().unwrap();
            if !name.contains(".run_") {
                continue;
            }
            let run: Value = serde_json::from_slice(&std::fs::read(file.path()).unwrap()).unwrap();
            assert_eq!(run["state"], "error", "{name}");
            let end =
                SpendLimitEvidence::from_run_end(LlmRunnerLineageRunState::Error, run.get("error"));
            let as_expected = match name.split('-').next().unwrap() {
                "declined" => matches!(
                    end,
                    SpendLimitEvidence::Declined {
                        resets_at_ms: Some(_)
                    }
                ),
                "ended" => matches!(end, SpendLimitEvidence::MaySwitch(_)),
                _ => end == SpendLimitEvidence::NoLimit,
            };
            assert!(as_expected, "{name}: {end:?}");
            read += 1;
        }
        assert_eq!(read, 21);
    }

    #[test]
    fn spend_cost_evidence_reads_the_published_refusal_receipt_and_run_end() {
        let sample = example();
        let refusal = &sample["refusal"];
        let mut receipt = sample["send_status"].clone();
        let mut result = sample["run_result"].clone();
        let mut detail = refusal["detail"].clone();
        for case in [
            "exhausted",
            "unknown_keys",
            "totals_unsynced",
            "unknown_reason",
            "unknown_scope",
            "unknown_period",
            "missing_reset",
            "unreadable",
            "declined_sign_in",
            "declined_unknown_scope",
            "declined_minimal",
        ] {
            match case {
                "exhausted" => (),
                "unknown_keys" => {
                    detail.as_object_mut().unwrap().remove("keys_exhausted");
                }
                "totals_unsynced" => {
                    detail["limit"]["scope"] = json!("project");
                    detail["limit"]["reason"] = json!("totals_unsynced");
                }
                "unknown_reason" => detail["limit"]["reason"] = json!("future_reason"),
                "declined_sign_in" => {
                    detail = refusal["detail"].clone();
                    detail["limit"]["scope"] = json!("sign_in");
                    detail["limit"]["reason"] = json!("declined");
                }
                "declined_unknown_scope" => detail["limit"]["scope"] = json!("future_scope"),
                "declined_minimal" => detail = json!({"limit": {"reason": "declined"}}),
                "unknown_scope" => {
                    detail["limit"]["scope"] = json!("future_scope");
                    detail["limit"].as_object_mut().unwrap().remove("reason");
                }
                "unknown_period" => {
                    detail["limit"]["scope"] = json!("project");
                    detail["limit"]["period"] = json!("future_period");
                }
                "missing_reset" => {
                    detail["limit"]
                        .as_object_mut()
                        .unwrap()
                        .remove("resets_at_ms");
                }
                "unreadable" => detail = json!({"limit": {"scope": "project"}}),
                _ => unreachable!(),
            }
            receipt["detail"] = detail.clone();
            result["error"]["detail"] = detail.clone();
            let decoded_receipt: LlmRunnerSendReply =
                serde_json::from_value(receipt.clone()).unwrap();
            let decoded_result: LlmRunnerRunResult =
                serde_json::from_value(result.clone()).unwrap();
            let evidence =
                SpendLimitEvidence::from_refusal(refusal["code"].as_str().unwrap(), Some(&detail));
            assert_eq!(
                SpendLimitEvidence::from_receipt(&decoded_receipt),
                evidence,
                "{case}"
            );
            assert_eq!(
                SpendLimitEvidence::from_run_end(
                    decoded_result.state,
                    decoded_result.error.as_ref()
                ),
                evidence,
                "{case}"
            );
            match case {
                "exhausted" | "unknown_period" | "missing_reset" => assert!(
                    matches!(evidence, SpendLimitEvidence::MaySwitch(_)),
                    "{case}"
                ),
                "unreadable" => assert_eq!(evidence, SpendLimitEvidence::CannotSwitch(None)),
                "declined_sign_in" | "declined_unknown_scope" => {
                    assert_eq!(
                        evidence,
                        SpendLimitEvidence::Declined {
                            resets_at_ms: detail["limit"]["resets_at_ms"].as_u64(),
                        },
                        "{case}"
                    );
                }
                "declined_minimal" => assert_eq!(
                    evidence,
                    SpendLimitEvidence::Declined { resets_at_ms: None }
                ),
                _ => assert!(
                    matches!(evidence, SpendLimitEvidence::CannotSwitch(Some(_))),
                    "{case}"
                ),
            }
        }
        assert_eq!(
            SpendLimitEvidence::from_refusal("spend_check_unavailable", Some(&refusal["detail"])),
            SpendLimitEvidence::NoLimit
        );
        assert_eq!(
            SpendLimitEvidence::from_run_end(
                LlmRunnerLineageRunState::Paused,
                sample["run_result"].get("error")
            ),
            SpendLimitEvidence::NoLimit
        );
        let mut contradictory = sample["send_status"].clone();
        contradictory["delivered"] = json!({"as":"turn","ref":"example-run"});
        assert_eq!(
            SpendLimitEvidence::from_receipt(&serde_json::from_value(contradictory).unwrap()),
            SpendLimitEvidence::NoLimit
        );
    }

    #[test]
    fn spend_cost_restriction_expires_at_a_future_reset_but_not_at_the_routing_retry() {
        let mut limit = match SpendLimitEvidence::from_refusal(
            SPEND_LIMIT_REACHED,
            example()["refusal"].get("detail"),
        ) {
            SpendLimitEvidence::MaySwitch(detail) => detail.limit,
            other => panic!("expected a readable exhausted sign-in, got {other:?}"),
        };
        let now = 100;
        limit.resets_at_ms = now + 20;
        let mut restriction = SpendRestriction::new(&limit, now);
        restriction.next_try_at_ms = Some(now + 10);
        restriction.switch_attempts = 1;
        let restored: SpendRestriction =
            serde_json::from_value(serde_json::to_value(&restriction).unwrap()).unwrap();
        assert_eq!(restored, restriction);
        assert_eq!(restored.cost_at(now + 10), Some(Cost::NothingExtra));
        assert_eq!(restored.cost_at(now + 19), Some(Cost::NothingExtra));
        assert_eq!(restored.cost_at(now + 20), None);
        for reset in [0, now - 1, now] {
            limit.resets_at_ms = reset;
            let restriction = SpendRestriction::new(&limit, now);
            assert_eq!(restriction.resets_at_ms, None);
            assert_eq!(restriction.cost_at(now + 1_000), Some(Cost::NothingExtra));
        }
    }

    #[test]
    fn spend_cost_switch_needs_an_unpinned_model_and_all_three_groups() {
        let routing = vec![COST_NOTHING_EXTRA.to_owned()];
        let description = example()["describe"].clone();
        assert!(may_switch_for_spend_limit(
            false,
            &routing,
            Some(&description)
        ));
        assert!(!may_switch_for_spend_limit(
            true,
            &routing,
            Some(&description)
        ));
        assert!(!may_switch_for_spend_limit(false, &[], Some(&description)));
        assert!(!may_switch_for_spend_limit(false, &routing, None));
        assert!(!may_end_run_waiting_at_limit(None));
        assert!(!may_end_run_waiting_at_limit(Some(&description)));
        let mut withdraws = description.clone();
        withdraws["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!(CARD_WITHDRAWAL));
        assert!(may_end_run_waiting_at_limit(Some(&withdraws)));
        for missing in [ON_SPEND_LIMIT, DECISION_ACCOUNTS_ONLY] {
            let mut description = description.clone();
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != missing);
            assert!(!may_switch_for_spend_limit(
                false,
                &routing,
                Some(&description)
            ));
        }
    }

    struct Runner {
        description: Option<Value>,
        sent: Mutex<Vec<Value>>,
    }

    impl RawCallTransport for Runner {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> crate::peer_presence::BoxFuture<'a, Result<Vec<u8>, CallError>> {
            Box::pin(async move {
                let call: Value = serde_json::from_slice(&body).unwrap();
                let result = match call["method"].as_str().unwrap() {
                    "role.describe" => self
                        .description
                        .clone()
                        .ok_or_else(|| CallError::NotSent("offline".into()))?,
                    OP_SESSION_SEND => {
                        self.sent.lock().unwrap().push(call["params"].clone());
                        json!({"state":"active","run_id":"run"})
                    }
                    op => panic!("unexpected call {op}"),
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }

    #[tokio::test]
    async fn review_spend_scoped_frozen_send_preserves_the_refusal_option() {
        let transport = Arc::new(Runner {
            description: Some(example()["describe"].clone()),
            sent: Mutex::default(),
        });
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(transport.clone());
        let scratch = prefrontal_core_store::ScratchDir::new("review-spend-scope");
        let scope = subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "review-spend-scope",
            Some(1),
        );
        let body = build_send_payload_with_spend_limit(
            "seat",
            "send",
            json!({"prompt":"finish", "model":{"provider":"openai","model":"test"}}),
            json!([]),
            Some(OnSpendLimit::Refuse),
        )
        .unwrap();
        consumer
            .send_frozen_in(scratch.path(), "seat", &body, Some(&scope))
            .await
            .unwrap();
        let sent = transport.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0][ON_SPEND_LIMIT_FIELD], "refuse");
    }

    #[tokio::test]
    async fn spend_cost_recorded_refuse_is_sent_only_after_discovery_and_is_never_rewritten() {
        let payload = json!({"prompt":"finish", "model":{"provider":"openai","model":"test"}});
        let build = |value| {
            build_send_payload_with_spend_limit("seat", "send", payload.clone(), json!([]), value)
                .unwrap()
        };
        let omitted: Value = serde_json::from_str(&build(None)).unwrap();
        assert!(omitted.get(ON_SPEND_LIMIT_FIELD).is_none());
        let request: Value = serde_json::from_str(&build(Some(OnSpendLimit::Refuse))).unwrap();
        let send = RecordedSend {
            send_id: "send".into(),
            request: request.into(),
            scope: None,
            project_root: None,
        };
        let send: RecordedSend =
            serde_json::from_str(&serde_json::to_string(&send).unwrap()).unwrap();
        let present = example()["describe"].clone();
        let mut absent = present.clone();
        absent["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| group != ON_SPEND_LIMIT);
        let scratch = prefrontal_core_store::ScratchDir::new("spend-cost-send");
        for description in [None, Some(absent), Some(present)] {
            let away = description.is_none();
            let supports = description
                .as_ref()
                .is_some_and(|d| mode3_capability_advertised(d, ON_SPEND_LIMIT));
            let runner = Arc::new(Runner {
                description,
                sent: Mutex::default(),
            });
            let consumer =
                crate::test_support::runner::consumer_with_raw_call_transport(runner.clone());
            let result = consumer.send_recorded(scratch.path(), "seat", &send).await;
            if supports {
                result.unwrap();
                consumer
                    .send_recorded(scratch.path(), "seat", &send)
                    .await
                    .unwrap();
                let sent = runner.sent.lock().unwrap();
                assert_eq!(sent.len(), 2);
                assert_eq!(sent[0][ON_SPEND_LIMIT_FIELD], "refuse");
                assert_eq!(sent[1], sent[0]);
            } else {
                let error = result.unwrap_err();
                if away {
                    assert!(
                        crate::llm_runner_consumer::runner_read_unavailable(&error),
                        "{error}"
                    );
                } else {
                    assert!(
                        matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == SPEND_LIMIT_GROUP_UNDECLARED)
                    );
                }
                assert!(runner.sent.lock().unwrap().is_empty());
                assert_eq!(send.request[ON_SPEND_LIMIT_FIELD], "refuse");
            }
        }
    }
}
