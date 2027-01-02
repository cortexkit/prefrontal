use super::{
    follow_receipts_within_deadline, mapped_module_error, mode3_capability_advertised, msg,
    parse_envelope, CallError, LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerDeliveredAs,
    LlmRunnerSendReply, LlmRunnerSendResponse, SpendingWait, OP_SESSION_SEND,
};
use cortexkit_role_llm_runner::{capabilities::RUN_OPS, ops::SESSION_SEND_STATUS};
use serde::Deserialize;
use serde_json::Value;

impl LlmRunnerConsumer {
    /// Persistent receipts are decoded without a runner. Live sends additionally
    /// enforce the run ID requirement from the current role description.
    pub(super) async fn decode_live_reply<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        bytes: &[u8],
    ) -> Result<T, LlmRunnerConsumerError> {
        if !matches!(method, OP_SESSION_SEND | SESSION_SEND_STATUS) {
            return parse_envelope(method, bytes);
        }
        let mut value: Value = parse_envelope(method, bytes)?;
        if value["state"] == "delivered_step_without_run" {
            // This tag is only used in prefrontal's stored receipts, never on the wire.
            value["state"] = Value::Null;
        }
        if is_unexposed_step(&value)
            && Box::pin(self.role_description(self.connection_epoch()))
                .await
                .is_none_or(|description| mode3_capability_advertised(&description, RUN_OPS))
        {
            return Err(LlmRunnerConsumerError::Json(
                serde::de::Error::missing_field("run_id"),
            ));
        }
        serde_json::from_value(value).map_err(LlmRunnerConsumerError::Json)
    }
}

pub(super) fn is_unexposed_step(value: &Value) -> bool {
    value["delivered"]["as"] == "step"
        && value["delivered"]["ref"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
        && value.get("run_id").is_none()
        && matches!(
            value["state"].as_str(),
            Some("active" | "paused" | "finished")
        )
}

/// The run a delivery receipt puts the message in, whatever became of that run
/// since. A turn's `ref` is the run it started. A step's `ref` is the stored
/// message on some runners, so only `run_id` names the run that took the step.
pub(super) fn receipted_run(value: &Value) -> LlmRunnerSendResponse {
    let run = match value["delivered"]["as"].as_str() {
        Some("turn") => &value["delivered"]["ref"],
        _ => &value["run_id"],
    };
    match run.as_str().filter(|id| !id.is_empty()) {
        Some(run) => LlmRunnerSendResponse::Active {
            run_id: run.to_owned(),
        },
        None => LlmRunnerSendResponse::DeliveredStepWithoutRun,
    }
}

impl LlmRunnerSendReply {
    pub(super) fn spending_wait_not_delivered(&self) -> Option<SpendingWait> {
        self.correlation
            .explicit_not_delivered
            .then(|| self.response.spending_wait_not_delivered())
            .flatten()
    }

    pub(super) fn vault_expired_run(&self) -> Option<&str> {
        if matches!(&self.response, LlmRunnerSendResponse::NotDelivered { reason }
            if reason == super::refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE)
            && self.correlation.explicit_not_delivered
        {
            self.unreceipted_run_id
                .as_deref()
                .filter(|id| !id.is_empty())
        } else {
            None
        }
    }

    pub(super) fn unknown() -> Self {
        Self::observed(LlmRunnerSendResponse::Unknown)
    }

    pub(super) fn observed(response: LlmRunnerSendResponse) -> Self {
        Self {
            response,
            delivered: None,
            unreceipted_run_id: None,
            correlation: LlmRunnerSendCorrelation::default(),
        }
    }
}

pub(super) async fn follow_send_with<F, Fut>(
    consumer: &LlmRunnerConsumer,
    method: &str,
    mut resend: F,
) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, CallError>>,
{
    Ok(follow_receipts_within_deadline(
        || {
            let call = resend();
            async move {
                let bytes = match call.await {
                    Err(CallError::Module(body)) if body.code == "unknown_send" => {
                        return Ok(LlmRunnerSendReply::unknown())
                    }
                    Err(CallError::Module(body)) => return Err(mapped_module_error(method, body)),
                    result => result.map_err(|error| msg(error.to_string()))?,
                };
                consumer.decode_live_reply(method, &bytes).await
            }
        },
        |reply: &LlmRunnerSendReply| {
            reply.response.queued() && reply.response.runner_wait().is_none()
        },
    )
    .await?
    .unwrap_or_else(LlmRunnerSendReply::unknown))
}

impl<'de> Deserialize<'de> for LlmRunnerSendReply {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut value = Value::deserialize(deserializer)?;
        // The runner refused the send's own run before its first step. The receipt's reason is
        // general, and only the run's error says whether and when the same words may be sent
        // again. Read it as the failed run that it names, which every sender looks up.
        if value["state"] == "not_delivered"
            && value["reason"] == cortexkit_role_llm_runner::send::REASON_START_REFUSED
            && value["delivered"].is_null()
            && value["run_id"].as_str().is_some_and(|run| !run.is_empty())
        {
            value["state"] = "finished".into();
            value["reason"] = "error".into();
        }
        let correlation = LlmRunnerSendCorrelation::from_wire(&value);
        if value["delivered"]["as"] == "unknown" {
            return Ok(Self {
                correlation,
                ..Self::unknown()
            });
        }
        if is_unexposed_step(&value) {
            return Ok(Self {
                response: LlmRunnerSendResponse::DeliveredStepWithoutRun,
                delivered: Some(LlmRunnerDeliveredAs::Step),
                unreceipted_run_id: None,
                correlation,
            });
        }
        let delivered = match value["delivered"]["as"].as_str() {
            Some("step") => Some(LlmRunnerDeliveredAs::Step),
            Some("turn") => Some(LlmRunnerDeliveredAs::Turn),
            _ => None,
        };
        // A retry can still name the run the send was meant to join. If the
        // send started its own turn instead, the turn receipt names that run.
        if delivered == Some(LlmRunnerDeliveredAs::Turn) {
            if let Some(run) = value["delivered"]["ref"].as_str() {
                let run = run.to_owned();
                value["run_id"] = Value::String(run);
            }
        }
        let text = |key: &str| value[key].as_str().map(str::to_owned);
        use LlmRunnerSendResponse as Response;
        let response = match value["state"].as_str() {
            Some("active") => Response::Active {
                run_id: text("run_id").ok_or_else(|| serde::de::Error::missing_field("run_id"))?,
            },
            Some("paused") => Response::Paused {
                run_id: text("run_id").ok_or_else(|| serde::de::Error::missing_field("run_id"))?,
                pause_reason: text("pause_reason").unwrap_or_default(),
            },
            Some("finished") => Response::Finished {
                run_id: text("run_id").ok_or_else(|| serde::de::Error::missing_field("run_id"))?,
                reason: text("reason").unwrap_or_default(),
            },
            Some("pending") => Response::Pending {
                submission_id: Option::<String>::deserialize(value["submission_id"].clone())
                    .map_err(serde::de::Error::custom)?,
                send_awaits: super::RunnerSendWait::from_pending(&value),
            },
            Some("not_delivered")
                if value["reason"]
                    .as_str()
                    .and_then(SpendingWait::from_code)
                    .is_some()
                    && !value["delivered"].is_null() =>
            {
                if delivered.is_some() {
                    receipted_run(&value)
                } else {
                    Response::Unknown
                }
            }
            Some("not_delivered") => Response::NotDelivered {
                reason: text("reason").unwrap_or_default(),
            },
            Some("delivered_step_without_run") => Response::DeliveredStepWithoutRun,
            // A queued template send whose part is no longer shown cannot be
            // delivered. Its sender recomposes it; core does not retry it.
            Some(
                reason @ ("retracted"
                | "superseded"
                | "expired"
                | cortexkit_role_llm_runner::send::states::TEMPLATE_PART_GONE),
            ) => Response::NotDelivered {
                reason: reason.to_owned(),
            },
            _ => Response::Unknown,
        };
        Ok(Self {
            response,
            delivered,
            unreceipted_run_id: value["delivered"]
                .is_null()
                .then(|| text("run_id"))
                .flatten(),
            correlation,
        })
    }
}

/// Exact reply fields, for callers that need stronger delivery proof than
/// `LlmRunnerSendReply::response`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LlmRunnerSendCorrelation {
    pub send_id: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub submission_id: Option<String>,
    pub delivered_ref: Option<String>,
    // Only the wire state, with no contradictory delivery member, is proof.
    pub(super) explicit_not_delivered: bool,
    pub(super) malformed: bool,
    pub(super) spend_limit_detail: Option<Value>,
}

impl LlmRunnerSendCorrelation {
    fn from_wire(value: &Value) -> Self {
        let text = |key| value.get(key).and_then(Value::as_str).map(str::to_owned);
        Self {
            send_id: text("send_id"),
            session_id: text("session_id"),
            run_id: text("run_id"),
            submission_id: text("submission_id"),
            delivered_ref: value["delivered"]["ref"].as_str().map(str::to_owned),
            explicit_not_delivered: value["state"] == "not_delivered"
                && value["delivered"].is_null(),
            spend_limit_detail: (value["state"] == "not_delivered"
                && value["reason"] == cortexkit_role_llm_runner::send::REASON_SPEND_LIMIT_REACHED)
                .then(|| value.get("detail").cloned())
                .flatten(),
            malformed: ["send_id", "session_id", "submission_id", "run_id"]
                .iter()
                .filter_map(|key| value.get(*key))
                .any(|id| !id.is_null() && id.as_str().is_none_or(str::is_empty)),
        }
    }
}

#[cfg(test)]
#[path = "broca_send_promote_tests.rs"]
mod broca_send_promote_tests;

#[cfg(test)]
#[path = "broca_start_refused_tests.rs"]
mod broca_start_refused_tests;

#[cfg(test)]
#[path = "broca_spend_check_tests.rs"]
mod broca_spend_check_tests;

#[cfg(test)]
#[path = "thalamus_spend_check_tests.rs"]
mod thalamus_spend_check_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbox::broca::{reply_verdict, BrocaVerdict};
    use crate::test_support::runner::ScriptedBroca;
    use serde_json::json;
    use std::{path::Path, sync::Arc};

    #[tokio::test]
    async fn an_unknown_send_that_joined_a_step_is_followed_to_its_run() {
        for (host, sample) in crate::send_promote_v2_samples::samples() {
            let mut replies = vec![sample];
            let receipt = loop {
                let value = replies.pop().expect(host);
                if value["delivered"]["as"] == "step" {
                    break value;
                }
                match value {
                    Value::Object(members) => replies.extend(members.into_iter().map(|(_, v)| v)),
                    Value::Array(items) => replies.extend(items),
                    _ => {}
                }
            };
            let run = receipt["run_id"].as_str().unwrap().to_owned();
            assert_ne!(receipt["delivered"]["ref"], run, "{host}");
            let runner = super::super::broca_generation_tests::consumer(
                &serde_json::to_vec(&json!({"result": receipt})).unwrap(),
            );
            assert_eq!(
                runner
                    .unknown_send_resolution(Path::new("/synthetic"), "sample", "send", None, None)
                    .await
                    .unwrap(),
                Some(LlmRunnerSendResponse::Active { run_id: run }),
                "{host}"
            );
        }
    }

    #[test]
    fn antigravity_pending_without_submission_id_decodes() {
        let sample: Value = serde_json::from_slice(include_bytes!(
            "../../../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1/session-send-with-readers.json"
        )).unwrap();
        let envelope = serde_json::to_vec(&json!({"result": sample["answer"]})).unwrap();
        let reply = super::super::decode_send_reply_envelope(OP_SESSION_SEND, &envelope).unwrap();
        assert!(matches!(
            reply.response,
            LlmRunnerSendResponse::Pending {
                submission_id: None,
                ..
            }
        ));
        assert!(serde_json::to_value(&reply.response)
            .unwrap()
            .get("submission_id")
            .is_none());
        assert_eq!(
            reply.unreceipted_run_id.as_deref(),
            Some("run_229e3747c8eb5773e1a05e13")
        );
        assert!(serde_json::from_value::<LlmRunnerSendResponse>(
            json!({"state":"pending", "submission_id":42})
        )
        .is_err());
    }

    #[test]
    fn antigravity_app_readers_captured_wire_shapes() {
        use sha2::{Digest, Sha256};
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/thalamus-reader-checks/antigravity-app-readers-v1");
        let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&manifest)),
            "519a83c1c1513ec8d479aa224a18eeb818436dbce169ed8ddbc2478e4929076a"
        );
        for line in std::str::from_utf8(&manifest).unwrap().lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            assert_eq!(
                format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(root.join(name)).unwrap())
                ),
                digest,
                "{name}"
            );
        }
        let sample = |name| -> Value {
            serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap()
        };
        let send = sample("session-send-with-readers.json");
        let mut request = super::super::inherited_send_request(
            "worker",
            "readers-sample",
            send["request"].clone(),
        )
        .unwrap();
        crate::fetch_plan::admission::attach_plan(&mut request, &send["request"]["plan"]).unwrap();
        assert_eq!(request["plan"]["readers"], json!(["occipital"]));
        assert_eq!(
            request["plan"]["readers"],
            send["request"]["plan"]["readers"]
        );
        let head = sample("reader-session-head.json");
        assert_eq!(super::super::decode_head_reply(head.clone()).unwrap(), head);
        assert!(head.get("sender").is_none());
        let history = sample("reader-session-history-display.json");
        let bytes = serde_json::to_vec(&json!({"result": history})).unwrap();
        let decoded: Value = super::super::parse_envelope("session.history", &bytes).unwrap();
        assert_eq!(decoded["messages"].as_array().unwrap().len(), 4);
        assert_eq!(
            decoded["messages"][3]["row"]["text"],
            "The echo is complete."
        );
        let refusal = sample("non-reader-refusal.json");
        let error: subc_protocol::ErrorBody =
            serde_json::from_value(refusal["error"].clone()).unwrap();
        let mapped = super::super::mapped_module_error("session.head", error);
        assert!(
            matches!(mapped, super::super::LlmRunnerConsumerError::Module { code, .. } if code == "scope_owner_mismatch")
        );
    }

    #[test]
    fn broca_reader_check_receipt_verdicts() {
        use crate::llm_runner_consumer::decode_send_reply_envelope;
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/broca-reader-checks/queued-turn-receipt-v1");
        for (phase, expected_run, expected_verdict) in [
            (
                "before",
                "run-sid-GFiOG5sqC7otIILx3vsiV4",
                BrocaVerdict::Unconfirmed,
            ),
            (
                "after",
                "run-sid-RbQl7STpvX75kbWGlbfdw6",
                BrocaVerdict::Landed,
            ),
            (
                "immediate",
                "run-sid-dbAQMiJCDtJOsJPdO23QI4",
                BrocaVerdict::Unconfirmed,
            ),
        ] {
            for (file, method) in [
                ("resend.json", "session.send"),
                ("send.status.json", "send.status"),
                ("session.send_status.json", "session.send_status"),
            ] {
                let path = format!("{phase}/{file}");
                let bytes = std::fs::read(root.join(&path)).unwrap();
                let reply = decode_send_reply_envelope(method, &bytes)
                    .unwrap_or_else(|e| panic!("{path}: {e}"));
                assert_eq!(
                    reply.response,
                    LlmRunnerSendResponse::Finished {
                        run_id: expected_run.into(),
                        reason: "completed".into(),
                    },
                    "{path}"
                );
                assert_eq!(
                    reply.delivered,
                    (phase == "after").then_some(LlmRunnerDeliveredAs::Turn),
                    "{path}"
                );
                let verdict = if file == "resend.json" {
                    reply_verdict(&reply)
                } else {
                    crate::inbox::broca::follow_verdict(&Ok(
                        crate::llm_runner_consumer::LlmRunnerSendFollow::Reply(reply),
                    ))
                };
                println!("{path} ({method}): decoded OK; verdict={verdict:?}");
                assert_eq!(verdict, expected_verdict, "{path}");
            }
        }
    }

    #[tokio::test]
    async fn broca_immediate_turn_inbox_verdict_and_sidekick_admission() {
        use super::super::{
            account_routing::AccountOwnership, AdmissionSend, LlmRunnerSendFollow, RecordedSend,
            SendStopTarget,
        };
        use crate::inbox::broca::follow_verdict;

        for sample in crate::broca_immediate_turn_samples::samples() {
            let file = &sample.file;
            let expected = if sample.finished {
                LlmRunnerSendResponse::Finished {
                    run_id: sample.run_id.into(),
                    reason: "completed".into(),
                }
            } else {
                LlmRunnerSendResponse::Active {
                    run_id: sample.run_id.into(),
                }
            };
            let reply = super::super::decode_send_reply_envelope(sample.method, &sample.bytes)
                .unwrap_or_else(|error| panic!("{file}: {error}"));
            assert_eq!(reply.response, expected, "{file}");
            assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn), "{file}");
            assert_eq!(reply.unreceipted_run_id, None, "{file}");
            assert_eq!(reply_verdict(&reply), BrocaVerdict::Landed, "{file}");

            let method = sample.method;
            let body = sample.body();
            let runner = ScriptedBroca::new(Arc::new(move |_, request| {
                let body = body.clone();
                Box::pin(async move {
                    assert_eq!(request["method"], method);
                    assert_eq!(request["params"]["send_id"], "send");
                    Ok(body)
                })
            }));
            // Without send_status the follow path replays the keyed send.
            let capabilities = if method == SESSION_SEND_STATUS {
                vec!["send_status"]
            } else {
                vec![]
            };
            *runner.description.lock().unwrap() = json!({
                "majors":[{"version":"llm-runner/v1"}], "capabilities":capabilities
            });
            let consumer = runner.consumer();
            let root = Path::new("/synthetic");
            let recorded = RecordedSend {
                send_id: "send".into(),
                request: json!({"send_id":"send", "prompt":"read this"}).into(),
                project_root: Some(root.into()),
                scope: None,
            };
            if method == SESSION_SEND_STATUS {
                let follow = consumer
                    .follow_send_receipt(root, "session", None, &json!({"send_id":"send"}))
                    .await;
                assert_eq!(follow_verdict(&follow), BrocaVerdict::Landed, "{file}");
                assert!(
                    matches!(follow, Ok(LlmRunnerSendFollow::Reply(actual)) if actual == reply),
                    "{file}"
                );
                let stop = consumer
                    .read_settled_send_stop_target(root, "session", None, "send")
                    .await
                    .unwrap_or_else(|error| panic!("{file}: {error}"));
                let target = if sample.finished {
                    SendStopTarget::Finished(sample.run_id.into())
                } else {
                    SendStopTarget::Started(sample.run_id.into())
                };
                assert_eq!(stop, Some(target), "{file}");
            } else {
                let send = AdmissionSend {
                    recorded: recorded.clone(),
                    ownership: AccountOwnership::from_sources("broca".into(), None, None),
                };
                let actual = consumer
                    .send_short_admission(
                        root,
                        "session",
                        &send,
                        crate::short_model_calls::SIDEKICK_READER,
                    )
                    .await
                    .unwrap_or_else(|error| panic!("{file}: {error}"));
                assert_eq!(actual, expected, "{file}");
            }
            let followed = consumer
                .follow_send(root, "session", "send", Some(&recorded), None)
                .await
                .unwrap_or_else(|error| panic!("{file}: {error}"));
            assert_eq!(followed, expected, "{file}");
            println!("{file}: PASS (typed inbox receipt, sidekick admission/follow, and stop target where applicable)");
        }
    }

    #[tokio::test]
    async fn delivered_step_only_requires_run_id_when_runner_declares_run_ops() {
        for declares_run_ops in [false, true] {
            let runner = ScriptedBroca::new(Arc::new(|_, request| {
                Box::pin(async move {
                    assert_eq!(request["method"], SESSION_SEND_STATUS);
                    Ok(json!({"state":"active", "delivered":{"as":"step", "ref":"message-1"}}))
                })
            }));
            let mut capabilities = vec!["send_status"];
            if declares_run_ops {
                capabilities.push(RUN_OPS);
            }
            *runner.description.lock().unwrap() = json!({
                "majors":[{"version":"llm-runner/v1"}], "capabilities": capabilities
            });
            let response = runner
                .consumer()
                .follow_send_receipt(
                    Path::new("/synthetic"),
                    "session",
                    None,
                    &json!({"send_id":"steer-1"}),
                )
                .await;
            if declares_run_ops {
                let error = response.unwrap_err();
                assert!(
                    error.to_string().contains("missing field `run_id`"),
                    "{error}"
                );
            } else {
                let super::super::LlmRunnerSendFollow::Reply(reply) = response.unwrap() else {
                    panic!("expected a delivered reply");
                };
                assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Step));
                assert_eq!(reply_verdict(&reply), BrocaVerdict::Landed);
                assert_eq!(
                    reply.response,
                    LlmRunnerSendResponse::DeliveredStepWithoutRun
                );
                assert!(reply.response.run_id().is_none());
                assert_eq!(
                    serde_json::from_value::<LlmRunnerSendResponse>(
                        serde_json::to_value(&reply.response).unwrap()
                    )
                    .unwrap(),
                    reply.response
                );
            }
            let calls = runner.calls.lock().unwrap();
            assert_eq!(
                calls
                    .iter()
                    .map(|(_, _, call)| call["method"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                ["role.describe", SESSION_SEND_STATUS]
            );
        }
    }
}
