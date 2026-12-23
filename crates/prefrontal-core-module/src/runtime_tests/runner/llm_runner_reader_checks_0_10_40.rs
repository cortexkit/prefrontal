//! llm-runner 0.10.40 samples read through prefrontal's own decoders.
//!
//! `send-receipts.json` pairs each `session.send` reply with the
//! `session.send_status` answer to the same send. A send that starts a run at
//! once carries a `turn` receipt; a steer has no final receipt until a step
//! carries it. `session-retention.json` adds the conditional-release refusals
//! `revision_changed` and `run_active`. THALAMUS's `thalamus-turn-receipt-v1`
//! samples add the Third-Party Harnesses immediate start: a `pending` first
//! reply, then the turn receipt once the run starts and after it ends. The
//! inbox's runner-head checks live
//! with its fixture in `inbox_runner_head_queue`, the ask-wake probe checks in
//! `codemode_head_runtime/tests/ask_wake.rs`, and the harness-switch release
//! decoder check in `harness_move_clients/tests.rs`.

use crate::inbox::broca::{follow_verdict, reply_verdict, BrocaVerdict};
use crate::inbox::runner_head::{awaiting_delivery_receipt, verdict, Verdict};
use crate::llm_runner_consumer::session_retention::conditional_release_refusal;
use crate::llm_runner_consumer::{
    decode_send_reply_envelope, LlmRunnerDeliveredAs, LlmRunnerSendFollow, LlmRunnerSendResponse,
};
use crate::runner_session_release::record_placed_releases;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBrocaRuntime as _;
use crate::test_support::runner::ScriptedBroca;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::runner_session_release::reason;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

const SAMPLES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../../test-vectors/llm-runner-reader-checks/0.10.40/README.md"),
    ),
    (
        "send-receipts.json",
        include_bytes!(
            "../../../../../test-vectors/llm-runner-reader-checks/0.10.40/send-receipts.json"
        ),
    ),
    (
        "session-retention.json",
        include_bytes!(
            "../../../../../test-vectors/llm-runner-reader-checks/0.10.40/session-retention.json"
        ),
    ),
];

/// THALAMUS's `thalamus-turn-receipt-v1` samples: real `session.send` and
/// `session.send_status` replies from the Third-Party Harnesses runner for a
/// send that starts its own turn on an idle session. Upstream `SHA256SUMS`
/// hashes the other four files and is pinned by its own digest.
const THALAMUS_SAMPLES: &[(&str, &[u8])] = &[
    (
        "README.md",
        include_bytes!("../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/README.md"),
    ),
    (
        "first-send.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/first-send.json"
        ),
    ),
    (
        "idle-delivery-list-idle-start.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/idle-delivery-list-idle-start.json"
        ),
    ),
    (
        "legacy-queue-on-idle.json",
        include_bytes!(
            "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/legacy-queue-on-idle.json"
        ),
    ),
];

/// The step names of every Thalamus turn-receipt file, in call order.
pub(crate) const THALAMUS_STEPS: [&str; 5] = [
    "send",
    "send_status_started",
    "send_repeated_started",
    "send_status_ended",
    "send_repeated_ended",
];

/// Each Thalamus turn-receipt file with its replies by step name.
pub(crate) fn thalamus_turn_receipts() -> Vec<(&'static str, Vec<(String, Value)>)> {
    THALAMUS_SAMPLES
        .iter()
        .filter(|(name, _)| name.ends_with(".json"))
        .map(|(name, bytes)| {
            let file: Value = serde_json::from_slice(bytes).unwrap();
            let steps = file["steps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|step| {
                    (
                        step["step"].as_str().unwrap().to_owned(),
                        step["reply"].clone(),
                    )
                })
                .collect();
            (*name, steps)
        })
        .collect()
}

fn sample(name: &str) -> Value {
    let bytes = SAMPLES.iter().find(|(path, _)| *path == name).unwrap().1;
    serde_json::from_slice(bytes).unwrap()
}

/// The cases of one `send-receipts.json` group.
pub(crate) fn send_cases(group: &str) -> Vec<Value> {
    sample("send-receipts.json")[group]
        .as_array()
        .unwrap()
        .clone()
}

/// The refusals `session-retention.json` samples for a conditional release.
pub(crate) fn conditional_release_refusals() -> Vec<Value> {
    sample("session-retention.json")["refusals"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|refusal| conditional_release_refusal(refusal["code"].as_str().unwrap()))
        .cloned()
        .collect()
}

fn envelope(reply: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": reply })).unwrap()
}

/// What a sample says the receipt proves: delivered as a turn, delivered as a
/// step, or not delivered yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expected {
    Turn,
    Step,
    NotYet,
}

fn every_reply() -> Vec<(String, Expected, Value)> {
    let mut replies = Vec::new();
    for (group, expected) in [
        ("immediate_starts", Expected::Turn),
        ("steer_before_step", Expected::NotYet),
        ("steer_after_step", Expected::Step),
    ] {
        for case in send_cases(group) {
            for answer in ["send", "send_status"] {
                let name = format!("{group} / {} / {answer}", case["name"].as_str().unwrap());
                replies.push((name, expected, case[answer].clone()));
            }
        }
    }
    replies
}

#[test]
fn llm_runner_0_10_40_sample_integrity() {
    use sha2::{Digest, Sha256};
    let sums =
        include_bytes!("../../../../../test-vectors/llm-runner-reader-checks/0.10.40/SHA256SUMS");
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (path, bytes) in SAMPLES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(sums.lines().filter(|line| *line == expected).count(), 1);
    }
    // The two JSON samples are the upstream bytes, unchanged.
    for (path, upstream) in [
        (
            "send-receipts.json",
            "29724ba6f359819c1a4205ee7fc78a47ed3460cad936593c8ea19f575cf172bf",
        ),
        (
            "session-retention.json",
            "d22b6b35a87e17dfc0541ba7b0456b3250002e7d27b8f3dadbd5bd2364c69a94",
        ),
    ] {
        let bytes = SAMPLES.iter().find(|(name, _)| *name == path).unwrap().1;
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), upstream, "{path}");
    }
    assert_eq!(send_cases("immediate_starts").len(), 3);
    assert_eq!(send_cases("steer_before_step").len(), 2);
    assert_eq!(send_cases("steer_after_step").len(), 2);
    assert_eq!(conditional_release_refusals().len(), 4);
}

#[test]
fn llm_runner_0_10_40_send_replies_decode_with_their_receipts() {
    for (name, expected, reply) in every_reply() {
        for method in ["session.send", "session.send_status"] {
            let decoded = decode_send_reply_envelope(method, &envelope(&reply))
                .unwrap_or_else(|error| panic!("{name} via {method}: {error}"));
            match expected {
                Expected::Turn => {
                    assert_eq!(
                        decoded.delivered,
                        Some(LlmRunnerDeliveredAs::Turn),
                        "{name}"
                    );
                    // A turn receipt names the run the send started.
                    assert_eq!(
                        decoded.response.run_id(),
                        reply["delivered"]["ref"].as_str(),
                        "{name}"
                    );
                }
                Expected::Step => {
                    assert_eq!(
                        decoded.delivered,
                        Some(LlmRunnerDeliveredAs::Step),
                        "{name}"
                    );
                    if reply.get("run_id").is_none() {
                        assert_eq!(
                            decoded.response,
                            LlmRunnerSendResponse::DeliveredStepWithoutRun,
                            "{name}"
                        );
                    } else {
                        assert_eq!(
                            decoded.response.run_id(),
                            reply["run_id"].as_str(),
                            "{name}"
                        );
                    }
                }
                Expected::NotYet => {
                    assert_eq!(decoded.delivered, None, "{name}");
                    assert!(
                        matches!(decoded.response, LlmRunnerSendResponse::Pending { .. }),
                        "{name}: {:?}",
                        decoded.response
                    );
                }
            }
        }
    }
}

#[test]
fn llm_runner_0_10_40_broca_verdicts_land_only_on_a_final_receipt() {
    for (name, expected, reply) in every_reply() {
        let decoded = decode_send_reply_envelope("session.send_status", &envelope(&reply)).unwrap();
        let want = match expected {
            Expected::Turn | Expected::Step => BrocaVerdict::Landed,
            Expected::NotYet => BrocaVerdict::InCustody,
        };
        assert_eq!(reply_verdict(&decoded), want, "{name}");
        assert_eq!(
            follow_verdict(&Ok(LlmRunnerSendFollow::Reply(decoded))),
            want,
            "{name}"
        );
    }
}

#[test]
fn llm_runner_0_10_40_runner_head_admission_and_receipt_wait() {
    for (name, expected, reply) in every_reply() {
        // Admission: the runner holds every one of these sends.
        assert_eq!(verdict(&Ok(reply.clone())), Verdict::Landed, "{name}");
        // Receipt: only a send without a final receipt is still followed.
        assert_eq!(
            awaiting_delivery_receipt(&reply),
            expected == Expected::NotYet,
            "{name}"
        );
    }
}

/// Follow each delivered sample by `session.send_status` on a runner whose
/// description declares `run_ops` exactly when the sample's runner did.
#[tokio::test]
async fn llm_runner_0_10_40_live_send_status_follow_lands_delivered_samples() {
    let mut cases: Vec<(Value, bool)> = send_cases("immediate_starts")
        .into_iter()
        .map(|case| (case, true))
        .collect();
    for case in send_cases("steer_after_step") {
        let run_ops = case["run_ops"].as_bool().unwrap();
        cases.push((case, run_ops));
    }
    for (case, run_ops) in cases {
        let name = case["name"].as_str().unwrap().to_owned();
        let status = case["send_status"].clone();
        let send_id = case["request"]["send_id"].as_str().unwrap().to_owned();
        let expected_id = send_id.clone();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            let status = status.clone();
            let send_id = expected_id.clone();
            Box::pin(async move {
                assert_eq!(request["method"], "session.send_status");
                assert_eq!(request["params"]["send_id"], send_id.as_str());
                Ok(status)
            })
        }));
        let mut capabilities = vec!["send_status"];
        if run_ops {
            capabilities.push(cortexkit_role_llm_runner::capabilities::RUN_OPS);
        }
        *runner.description.lock().unwrap() = json!({
            "majors":[{"version":"llm-runner/v1"}], "capabilities": capabilities
        });
        let follow = runner
            .consumer()
            .follow_send_receipt(
                Path::new("/synthetic"),
                "session",
                None,
                &json!({"send_id": send_id}),
            )
            .await;
        assert_eq!(follow_verdict(&follow), BrocaVerdict::Landed, "{name}");
        let Ok(LlmRunnerSendFollow::Reply(reply)) = follow else {
            panic!("{name}: expected a reply");
        };
        assert!(reply.delivered.is_some(), "{name}");
    }
}

#[test]
fn llm_runner_0_10_40_conditional_release_codes_are_permanent() {
    let retention = sample("session-retention.json");
    for code in retention["codes"].as_array().unwrap() {
        let name = code["code"].as_str().unwrap();
        let conditional = matches!(name, "revision_changed" | "run_active");
        assert_eq!(conditional_release_refusal(name), conditional, "{name}");
        if conditional {
            assert_eq!(code["retryable"], false, "{name}");
        }
    }
    // The samples' conditional requests carry `expect`, with and without
    // `last_ordinal`. Prefrontal's own release request (checked below) never does.
    let expects = retention["release"]["expect_requests"].as_array().unwrap();
    assert_eq!(expects.len(), 2);
    assert!(expects[0]["expect"].get("last_ordinal").is_some());
    assert!(expects[1]["expect"].get("last_ordinal").is_none());
    let refusals = conditional_release_refusals();
    assert!(refusals[0]["detail"]["head"].is_object());
    assert_eq!(
        refusals[1..]
            .iter()
            .map(|refusal| refusal["detail"]["state"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["active", "paused", "queued"]
    );
}

fn set_sidekick_retention(root: &Path, days: u32) {
    crate::core_config::applied::fixtures::publish_process_project(
        root,
        json!({"session_retention":{"sidekicks":days}}),
    );
}

/// A refused conditional release released nothing and cannot succeed when sent
/// again, so the release pass settles the intent with the refusal instead of
/// retrying it.
#[tokio::test]
async fn llm_runner_0_10_40_release_pass_settles_conditional_refusal_without_retry() {
    for refusal in conditional_release_refusals() {
        let answer = refusal.clone();
        let runner = ScriptedBroca::new(Arc::new(move |_, request| {
            let answer = answer.clone();
            Box::pin(async move {
                match request["method"].as_str().unwrap() {
                    "session.head" => Ok(json!({"history_version":0, "incarnation":"record-1",
                        "retention_policy":{"keep":"none", "archive_after_days":0,
                            "backup":false, "request_dumps":false}})),
                    "session.release" => {
                        assert_eq!(request["params"], json!({}), "core never sends expect");
                        Err(answer)
                    }
                    other => panic!("unexpected cleanup call {other}"),
                }
            })
        }));
        *runner.description.lock().unwrap() = json!({
            "majors":[{"version":"llm-runner/v1"}], "capabilities":["session_retention"]
        });
        let rt = runner.runtime();
        let root = rt.core_ctx.project_root.to_str().unwrap().to_owned();
        set_sidekick_retention(&rt.core_ctx.project_root, 0);
        let session = "sidekick-conditional-release";
        record_placed_releases(
            &rt.store,
            &[(root.clone(), session.into(), WorkerPlacement::default())],
            reason::REQUEST_FINISHED,
            crate::relay_custody::now_ms(),
        )
        .unwrap();

        let pass = rt.work.run_runner_session_release_pass().await;
        assert_eq!((pass.released, pass.deferred), (0, 0), "{refusal} {pass:?}");
        let row = rt
            .store
            .runner_session_release(&root, session)
            .unwrap()
            .unwrap();
        assert_eq!(row.outcome.as_deref(), refusal["code"].as_str(), "{row:?}");
        assert!(row.finished_at_ms.is_some(), "{row:?}");
        let recorded: Value = serde_json::from_str(row.last_error.as_deref().unwrap()).unwrap();
        assert_eq!(recorded["code"], refusal["code"]);
        assert_eq!(recorded["detail"], refusal["detail"]);

        // Nothing is left to retry: a later pass calls the runner no more.
        let calls = runner.calls.lock().unwrap().len();
        let pass = rt.work.run_runner_session_release_pass().await;
        assert_eq!((pass.released, pass.deferred), (0, 0), "{pass:?}");
        assert_eq!(runner.calls.lock().unwrap().len(), calls);
        assert_eq!(
            runner
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, _, request)| request["method"] == "session.release")
                .count(),
            1
        );
    }
}

#[test]
fn thalamus_turn_receipt_v1_sample_integrity() {
    use sha2::{Digest, Sha256};
    let sums = include_bytes!(
        "../../../../../test-vectors/thalamus-reader-checks/turn-receipt-v1/SHA256SUMS"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(sums)),
        "9df2ab9c4bc85e6bf099951d9619bb8d5f6ff0f9d4c0c34017f8672a58b65814"
    );
    let sums = std::str::from_utf8(sums).unwrap();
    assert_eq!(sums.lines().count(), THALAMUS_SAMPLES.len());
    for (path, bytes) in THALAMUS_SAMPLES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(sums.lines().filter(|line| *line == expected).count(), 1);
    }
    let files = thalamus_turn_receipts();
    assert_eq!(files.len(), 3);
    for (file, steps) in files {
        let names: Vec<&str> = steps.iter().map(|(step, _)| step.as_str()).collect();
        assert_eq!(names, THALAMUS_STEPS, "{file}");
    }
}

/// The first reply is `pending` without a receipt; every later reply carries
/// the turn receipt for run R, while R runs and after it ends.
#[test]
fn thalamus_turn_receipt_v1_send_and_follow_verdicts() {
    for (file, steps) in thalamus_turn_receipts() {
        for (step, reply) in steps {
            let name = format!("{file} / {step}");
            let method = if step.starts_with("send_status") {
                "session.send_status"
            } else {
                "session.send"
            };
            let decoded = decode_send_reply_envelope(method, &envelope(&reply))
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            // Admission: the runner holds the send at every step.
            assert_eq!(verdict(&Ok(reply.clone())), Verdict::Landed, "{name}");
            if step == "send" {
                assert_eq!(decoded.delivered, None, "{name}");
                assert!(
                    matches!(decoded.response, LlmRunnerSendResponse::Pending { .. }),
                    "{name}: {:?}",
                    decoded.response
                );
                assert_eq!(reply_verdict(&decoded), BrocaVerdict::InCustody, "{name}");
                assert!(awaiting_delivery_receipt(&reply), "{name}");
            } else {
                assert_eq!(
                    decoded.delivered,
                    Some(LlmRunnerDeliveredAs::Turn),
                    "{name}"
                );
                assert_eq!(
                    decoded.response.run_id(),
                    reply["delivered"]["ref"].as_str(),
                    "{name}"
                );
                let state = if step.ends_with("_started") {
                    "active"
                } else {
                    "finished"
                };
                assert_eq!(reply["state"], state, "{name}");
                assert_eq!(reply_verdict(&decoded), BrocaVerdict::Landed, "{name}");
                assert!(!awaiting_delivery_receipt(&reply), "{name}");
            }
            assert_eq!(
                follow_verdict(&Ok(LlmRunnerSendFollow::Reply(decoded))),
                reply_verdict(&decode_send_reply_envelope(method, &envelope(&reply)).unwrap()),
                "{name}"
            );
        }
    }
}
