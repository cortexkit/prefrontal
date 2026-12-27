use super::*;
use crate::callosum_consumer::{PushDeviceRoute, PushTarget, PushTargetsLookupFuture};
use crate::module_config::ModuleConfig;
use prefrontal_core::ask::types::{AskAnswerKind, AskPurpose};
use serde_json::{json, Value};

const PRIVATE: &str = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
const PUBLIC: &str = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";
const TARGET: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const MACHINE_ID: &str = "machine-from-hello";

// Routing and plaintext tests use Auth envelopes without a live vault. Sender
// key acknowledgement and vault failures are covered by push_auth's tests.
#[derive(Default)]
pub(super) struct TestSealAuthority {
    stamps: Mutex<std::collections::HashMap<String, i64>>,
}

impl PushSealAuthority for TestSealAuthority {
    fn seal_for<'a>(
        &'a self,
        _fingerprint: &'a str,
        service_key: &'a str,
        plaintext: &'a [u8],
    ) -> PushFuture<'a, SealOutcome> {
        use crate::push_sender::test_keys::{bytes, MAC_SENDER_PK, MAC_SENDER_SK};

        Box::pin(async move {
            let recipient_public_key = match decode_hex(service_key) {
                Ok(key) => key,
                Err(error) => return SealOutcome::Invalid(error),
            };
            match cortexkit_push_seal::seal_auth(
                &bytes(MAC_SENDER_SK),
                &bytes(MAC_SENDER_PK),
                &recipient_public_key,
                plaintext,
            ) {
                Ok(sealed) => SealOutcome::Sealed(sealed),
                Err(error) => SealOutcome::Invalid(format!("seal failed: {error:?}")),
            }
        })
    }

    fn phone_named_key(&self, _fingerprint: &str) -> bool {
        false
    }

    fn stamp_event(&self, record_id: &str, proposed: i64) -> Result<i64, String> {
        let mut stamps = self.stamps.lock().map_err(|error| error.to_string())?;
        let next = match stamps.get(record_id).copied() {
            Some(last) if proposed <= last => last.saturating_add(1),
            _ => proposed,
        };
        stamps.insert(record_id.into(), next);
        Ok(next)
    }
}

#[derive(Clone, Default)]
struct RecordingTransport {
    submissions: Arc<Mutex<Vec<PushSubmission>>>,
    reply: Value,
}
impl PushTransport for RecordingTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        self.submissions.lock().unwrap().push(submission);
        Box::pin(async {
            if self.reply.is_null() {
                json!({"ok":true})
            } else {
                self.reply.clone()
            }
        })
    }
}
struct StaticLookup {
    result: PushDeviceReadResult,
    machine_id: Option<String>,
}
impl PushTargetsLookup for StaticLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        let result = self.result.clone();
        Box::pin(async move { Ok(vec![target(result)]) })
    }

    fn machine_id(&self) -> Option<String> {
        self.machine_id.clone()
    }
}
fn ready_read() -> PushDeviceReadResult {
    PushDeviceReadResult::Ready {
        push_seal_pubkey: PUBLIC.into(),
        routes: vec![PushDeviceRoute {
            environment: PushRouteEnvironment::Sandbox,
            platform_token: "token-from-callosum".into(),
        }],
    }
}
fn target(push: PushDeviceReadResult) -> PushTarget {
    PushTarget {
        fingerprint: "test-fingerprint".into(),
        name: "test-phone".into(),
        target_x25519_pubkey_hex: TARGET.into(),
        push,
    }
}
fn sender(
    lookup: PushDeviceReadResult,
    reply: Value,
) -> (PushSender<RecordingTransport>, RecordingTransport) {
    sender_with_machine_id(lookup, reply, None)
}
fn sender_with_machine_id(
    lookup: PushDeviceReadResult,
    reply: Value,
    machine_id: Option<&str>,
) -> (PushSender<RecordingTransport>, RecordingTransport) {
    let transport = RecordingTransport {
        reply,
        ..Default::default()
    };
    (
        PushSender::new(
            transport.clone(),
            Arc::new(StaticLookup {
                result: lookup,
                machine_id: machine_id.map(str::to_owned),
            }),
        ),
        transport,
    )
}

struct RosterLookup {
    reply: Mutex<Result<Vec<PushTarget>, String>>,
    reads: std::sync::atomic::AtomicUsize,
}

#[test]
fn push_targets_logging_is_named_and_once_per_fingerprint_and_reason() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "push_sender::tests::push_targets_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.starts_with("[push]"))
        .collect();
    assert_eq!(
        lines,
        vec![
        "[push] target 425ed4e4 skipped: no_route",
        "[push] target c4ed6cc9 skipped: fed_target_unavailable: could not read push device state",
        "[push] daemon supplied no machine id; sealing pushes without machineId",
        "[push] push_targets_read unavailable: Callosum absent",
        "[push] push_targets_read unavailable: fed_not_authorized",
        "[push] push_targets_read unavailable: timed out",
    ]
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn push_targets_logging_fixture() {
    let vectors: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/push-targets-v1/cases.json"
    ))
    .unwrap();
    let lookup = Arc::new(RosterLookup {
        reply: Mutex::new(crate::callosum_consumer::decode_targets_reply(Ok(vectors
            ["cases"][0]["reply"]
            .clone()))),
        reads: Default::default(),
    });
    let sender = PushSender::new(RecordingTransport::default(), lookup.clone());
    let ask = ask("logging", AskUrgency::High, false);
    for _ in 0..2 {
        sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    }
    for error in ["Callosum absent", "fed_not_authorized", "timed out"] {
        *lookup.reply.lock().unwrap() = Err(error.into());
        sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    }
}

impl PushTargetsLookup for RosterLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { self.reply.lock().unwrap().clone() })
    }
}

#[tokio::test]
async fn push_targets_vectors_send_only_ready_targets_and_fail_closed_on_refusals() {
    let vectors: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/push-targets-v1/cases.json"
    ))
    .unwrap();
    for case in vectors["cases"].as_array().unwrap() {
        let lookup = Arc::new(RosterLookup {
            reply: Mutex::new(crate::callosum_consumer::decode_targets_reply(
                if let Some(refusal) = case.get("refusal") {
                    Err(refusal.to_string())
                } else {
                    Ok(case["reply"].clone())
                },
            )),
            reads: Default::default(),
        });
        let transport = RecordingTransport::default();
        let sender = PushSender::new(transport.clone(), lookup.clone());
        for kind in [PushKind::Delivery, PushKind::Retraction] {
            let results = sender
                .send_ask(&ask("vector", AskUrgency::High, false), kind, 1000, 1000)
                .await;
            match case["name"].as_str().unwrap() {
                "ready-no-route-and-error" => {
                    // Receipts are keyed by the attested fingerprint; the
                    // peer name is kept beside it for audit only.
                    assert_eq!(
                        results
                            .iter()
                            .map(|r| (
                                r.device.as_str(),
                                r.fingerprint.as_deref(),
                                r.device_name.as_str(),
                                r.apns_status.as_str()
                            ))
                            .collect::<Vec<_>>(),
                        vec![
                            (
                                "425ed4e4a36b30ea21b90e21c712c649",
                                Some("425ed4e4a36b30ea21b90e21c712c649"),
                                "fixture-no-route-phone",
                                "no_route_wait"
                            ),
                            (
                                "c4ed6cc9444165adc1760e90422af0c0",
                                Some("c4ed6cc9444165adc1760e90422af0c0"),
                                "fixture-unavailable-phone",
                                "fed_target_unavailable: could not read push device state"
                            ),
                            (
                                "8a83665f3798727f14f92ad0e6c99fda",
                                Some("8a83665f3798727f14f92ad0e6c99fda"),
                                "fixture-ready-phone",
                                "200"
                            ),
                        ]
                    );
                    let submissions = transport.submissions.lock().unwrap();
                    let submission = submissions.last().unwrap();
                    assert_eq!(
                        submissions.len(),
                        if kind == PushKind::Delivery { 1 } else { 2 }
                    );
                    assert_eq!(submission.target_x25519_pubkey_hex, "31".repeat(32));
                    assert_eq!(submission.kind, kind);
                    assert_eq!(submission.environment, PushRouteEnvironment::Sandbox);
                    assert!(!submission.sealed_payload.is_empty());
                    assert!(submission.request().unwrap()["params"]
                        .get("platform_token")
                        .is_none());
                    let skipped = sender.skipped_targets.lock().unwrap();
                    assert_eq!(skipped.len(), 2);
                    assert!(skipped
                        .contains(&("425ed4e4a36b30ea21b90e21c712c649".into(), "no_route".into())));
                    assert!(skipped.contains(&(
                        "c4ed6cc9444165adc1760e90422af0c0".into(),
                        "fed_target_unavailable: could not read push device state".into()
                    )));
                }
                "empty-roster" => {
                    assert!(results.is_empty());
                    assert!(transport.submissions.lock().unwrap().is_empty());
                }
                "nonempty-params" | "wrong-caller" => {
                    assert_eq!(results.len(), 1);
                    assert_eq!(results[0].device, "callosum.push_targets_read");
                    assert_eq!(results[0].fingerprint, None);
                    assert_eq!(results[0].apns_status, "push_targets_read unavailable");
                    assert!(transport.submissions.lock().unwrap().is_empty());
                }
                name => panic!("uncovered vector: {name}"),
            }
        }
        assert_eq!(lookup.reads.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn push_targets_are_refreshed_each_send_and_all_ready_phones_are_sealed_independently() {
    let lookup = Arc::new(RosterLookup {
        reply: Mutex::new(Ok(vec![target(ready_read())])),
        reads: Default::default(),
    });
    let transport = RecordingTransport::default();
    let sender = PushSender::new(transport.clone(), lookup.clone());
    let ask = ask("roster-changes", AskUrgency::High, false);
    sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    let mut second = target(ready_read());
    second.fingerprint = "second-fingerprint".into();
    second.name = "second-phone".into();
    second.target_x25519_pubkey_hex = "22".repeat(32);
    let unavailable = target(PushDeviceReadResult::Unavailable(
        "fed_target_unavailable".into(),
    ));
    *lookup.reply.lock().unwrap() = Ok(vec![unavailable, second.clone(), target(ready_read())]);
    sender
        .send_ask(&ask, PushKind::Retraction, 2000, 2000)
        .await;
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 3);
    assert_eq!(
        submissions[1].target_x25519_pubkey_hex,
        second.target_x25519_pubkey_hex
    );
    assert_eq!(submissions[2].target_x25519_pubkey_hex, TARGET);
    assert_ne!(submissions[1].sealed_payload, submissions[2].sealed_payload);
    for submission in &submissions[1..] {
        assert_eq!(
            open(submission),
            json!({"askId":"roster-changes","kind":"retraction","eventAtMs":2000})
        );
    }
    drop(submissions);
    for error in ["Callosum absent", "fed_not_authorized", "timed out"] {
        *lookup.reply.lock().unwrap() = Err(error.into());
        let results = sender.send_ask(&ask, PushKind::Delivery, 3000, 3000).await;
        assert_eq!(results[0].apns_status, "push_targets_read unavailable");
        assert_eq!(transport.submissions.lock().unwrap().len(), 3);
    }
    assert_eq!(lookup.reads.load(std::sync::atomic::Ordering::SeqCst), 5);
}
fn ask(id: &str, urgency: AskUrgency, blocking: bool) -> AskRequest {
    AskRequest {
        request_id: id.into(),
        purpose: AskPurpose::General,
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_primary".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Should the operator approve the launch?".into(),
        context: Some("private context".into()),
        why_it_matters: None,
        reversibility: Some(0.5),
        scope: None,
        material_damage: Some(false),
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: AskAnswerKind::Confirm,
        urgency,
        blocking,
        asked_at: 1000,
        answered_at: None,
        consumed_at: None,
        canceled_at: None,
        auto_proceeded_at: None,
        answer: None,
        answered_by: None,
        renudge_attempts: None,
        last_renudged_at: None,
    }
}
fn record_plans(ask: &AskRequest) -> Vec<PlannedAskPush> {
    plan_ask_push_transitions(
        "ask.record",
        &Value::Null,
        &json!({"request":ask}),
        |_| None,
        |_, _| false,
    )
}
fn append_plans(ask: &AskRequest, who: &str, at: i64) -> Vec<PlannedAskPush> {
    plan_ask_push_transitions(
        "ask.append_context",
        &json!({"requestID":ask.request_id}),
        &json!({"requestID":ask.request_id,"thread":[{"who":who,"atMs":at,"text":"The launch is ready.\nChecks passed."}]}),
        |_| Some(ask.clone()),
        |_, _| false,
    )
}
fn terminal_plans(method: &str, ask: &AskRequest, accepted: bool) -> Vec<PlannedAskPush> {
    let mut settled = ask.clone();
    let (params, result) = match method {
        "ask.persist_answer" | "ask.resolve_user_ask" | "ask.resolve_user_ask_checked" => {
            settled.answered_at = Some(2000);
            (Value::Null, json!({"ok":true,"request":settled}))
        }
        _ => panic!("unknown terminal fixture"),
    };
    plan_ask_push_transitions(
        method,
        &params,
        &result,
        |_| Some(settled.clone()),
        |_, kind| accepted && kind == PushKind::Delivery,
    )
}
fn open_plaintext(submission: &PushSubmission) -> Vec<u8> {
    cortexkit_push_seal::open_auth(
        &decode_hex(PRIVATE).unwrap(),
        &super::test_keys::bytes(super::test_keys::MAC_SENDER_PK),
        &submission.sealed_payload,
    )
    .unwrap()
}
fn open(submission: &PushSubmission) -> Value {
    serde_json::from_slice(&open_plaintext(submission)).unwrap()
}
fn assert_plaintext_vector(name: &str, plaintext: &Value) {
    use sha2::{Digest, Sha256};
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/push-plaintext-v1");
    let canonical = std::fs::read(directory.join(format!("{name}.jcs"))).unwrap();
    let digest = std::fs::read_to_string(directory.join(format!("{name}.sha256"))).unwrap();
    let readable = std::fs::read(directory.join(format!("{name}.json"))).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&canonical)),
        digest,
        "push-plaintext-v1/{name} digest changed"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&readable).unwrap(),
        *plaintext
    );
    assert_eq!(plaintext.to_string().as_bytes(), canonical);
}
/// The bytes the real sender sealed must be the fixture's canonical bytes
/// exactly, so the published vectors are the sender's output, not a copy of it.
fn assert_sealed_plaintext_vector(name: &str, submission: &PushSubmission) {
    let sealed = open_plaintext(submission);
    assert_plaintext_vector(name, &serde_json::from_slice(&sealed).unwrap());
    let canonical = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/push-plaintext-v1")
            .join(format!("{name}.jcs")),
    )
    .unwrap();
    assert_eq!(
        sealed, canonical,
        "push-plaintext-v1/{name} differs from the sealed bytes"
    );
}
fn vector_submission(vector: &Value) -> PushSubmission {
    PushSubmission {
        target_x25519_pubkey_hex: vector["x25519_pubkey_hex"].as_str().unwrap().into(),
        environment: match vector["environment"].as_str().unwrap() {
            "sandbox" => PushRouteEnvironment::Sandbox,
            "production" => PushRouteEnvironment::Production,
            _ => panic!(),
        },
        kind: match vector["kind"].as_str().unwrap() {
            "delivery" => PushKind::Delivery,
            "thread_update" => PushKind::ThreadUpdate,
            "retraction" => PushKind::Retraction,
            "resolved" => PushKind::AskResolved,
            _ => panic!(),
        },
        sealed_payload: base64::engine::general_purpose::STANDARD
            .decode(vector["sealed_payload_base64"].as_str().unwrap())
            .unwrap(),
        collapse_id: vector["collapse_id"].as_str().unwrap().into(),
        interruption_level: vector["interruption_level"].as_str().unwrap().into(),
    }
}
#[test]
fn hosted_request_vectors_match_production_builders() {
    let vectors: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-vectors/push-submit-v1/requests.json"
    ))
    .unwrap();
    assert_eq!(vectors.len(), 4);
    for vector in vectors {
        let request = vector_submission(&vector).request().unwrap();
        assert_eq!(request["method"], "callosum.push_submit");
        assert_eq!(
            request["params"]["target_x25519_pubkey_hex"],
            vector["x25519_pubkey_hex"]
        );
        let mut worker = request["params"].clone();
        let key = worker
            .as_object_mut()
            .unwrap()
            .remove("target_x25519_pubkey_hex")
            .unwrap();
        worker["x25519_pubkey_hex"] = key;
        assert_eq!(worker, vector);
    }
}
#[test]
fn callosum_accepted_vectors_match_exact_op_requests() {
    let vectors: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-vectors/push-submit-v1/accepted.json"
    ))
    .unwrap();
    assert_eq!(vectors.len(), 4);
    for vector in vectors {
        let request = vector_submission(&vector["worker_body"]).request().unwrap();
        assert_eq!(
            request, vector["op_request"],
            "kind {}",
            vector["worker_body"]["kind"]
        );
    }
}
#[test]
fn hosted_response_vectors_decode_every_outcome() {
    let vectors = pinned_callosum_response_vectors();
    let expected = [
        PushOutcome::Retryable,
        PushOutcome::Retryable,
        PushOutcome::Terminal,
        PushOutcome::Terminal,
        PushOutcome::Retryable,
        PushOutcome::Retryable,
        PushOutcome::Retryable,
        PushOutcome::Retryable,
        PushOutcome::Retryable,
    ];
    assert_eq!(vectors.len(), expected.len());
    for (reply, outcome) in vectors.iter().zip(expected) {
        assert_eq!(decode_push_reply(reply), outcome, "{reply}");
        if outcome == PushOutcome::Sent {
            assert_eq!(test_delivery_status(reply), "200");
        } else {
            assert_eq!(
                receipt_detail(&test_delivery_status(reply)),
                json!({"code":reply["error"]})
            );
        }
    }
}
fn test_delivery_status(reply: &Value) -> String {
    let outcome = decode_push_reply(reply);
    let hint = (outcome == PushOutcome::Retryable)
        .then(|| hosted_retry_hint(reply, 1_000))
        .flatten();
    delivery_status(reply, outcome, hint, |_, _| {})
}

fn receipt_detail(status: &str) -> Value {
    serde_json::from_str(status.split_once(':').unwrap().1).unwrap()
}
fn pinned_reply_vectors(bytes: &[u8], digest: &str) -> Vec<Value> {
    use sha2::{Digest, Sha256};
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), digest);
    serde_json::from_slice(bytes).unwrap()
}
fn pinned_callosum_response_vectors() -> Vec<Value> {
    pinned_reply_vectors(
        include_bytes!("../../../test-vectors/push-submit-v1/responses.json"),
        "522535c4e16a80d6b332fc7ae851fea26b255c9ce918a3587e9121743266b759",
    )
}
#[test]
fn real_worker_reply_vectors_decode_exact_route_bodies() {
    let vectors = pinned_reply_vectors(
        include_bytes!("../../../test-vectors/push-submit-v1/worker-replies.json"),
        "8370693b9520ff80cab48d2e469457f5bc352ac2eae414b9fb41ec497789a891",
    );
    let expected = [
        ("accepted", 200, PushOutcome::Sent),
        ("refusal_no_route", 200, PushOutcome::RouteGone),
        ("refusal_key_mismatch", 200, PushOutcome::Terminal),
        ("refusal_rate_limited", 200, PushOutcome::Retryable),
        ("refusal_token_rejected", 200, PushOutcome::Terminal),
        (
            "refusal_upstream_unavailable_http",
            200,
            PushOutcome::Retryable,
        ),
        (
            "refusal_upstream_unavailable_unreachable",
            200,
            PushOutcome::Retryable,
        ),
        (
            "refusal_upstream_indeterminate",
            200,
            PushOutcome::Retryable,
        ),
        ("refusal_upstream_rejected", 200, PushOutcome::Terminal),
        ("too_large_with_cap", 200, PushOutcome::Terminal),
        ("too_large_from_apns", 200, PushOutcome::Terminal),
        (
            "unknown_version_with_observed_version",
            200,
            PushOutcome::Terminal,
        ),
        ("refusal_internal", 200, PushOutcome::Retryable),
        ("http_401_missing_auth", 401, PushOutcome::Terminal),
        ("http_400_unknown_field", 400, PushOutcome::Terminal),
    ];
    let callosum_responses = pinned_callosum_response_vectors();
    assert_eq!(vectors.len(), expected.len());
    for (vector, (name, http_status, outcome)) in vectors.iter().zip(expected) {
        assert_eq!(vector["name"], name);
        assert_eq!(vector["http_status"], http_status, "{name}");
        // Parse the worker's original bytes, not a regenerated/sorted JSON body.
        let body: Value = serde_json::from_slice(vector["body"].as_str().unwrap().as_bytes())
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let reply = if http_status == 200 {
            &body
        } else {
            // Callosum, not core, maps non-200 HTTP replies. Decode the pinned
            // transport outcome it actually forwards, not the raw HTTP error.
            assert_eq!(
                body["error"],
                if http_status == 401 {
                    "auth_failed"
                } else {
                    "bad_request"
                }
            );
            let reply = callosum_responses
                .iter()
                .find(|reply| reply["observed_status"] == http_status)
                .unwrap();
            assert_eq!(reply["error"], "rendezvous_refused");
            reply
        };
        assert_eq!(decode_push_reply(reply), outcome, "{name}: {reply}");
        let status = test_delivery_status(reply);
        if outcome == PushOutcome::Sent {
            assert_eq!(status, "200");
        } else {
            assert_eq!(
                receipt_detail(&status),
                json!({"code":reply["error"]}),
                "{name}: {status}"
            );
        }
    }
}
#[test]
fn typed_replies_follow_retryable_even_for_unknown_or_changed_codes() {
    for error in [
        "future_worker_error",
        "rendezvous_refused",
        "rate_limited",
        "no_route",
    ] {
        let retryable = json!({"ok":false,"error":error,"retryable":true});
        assert_eq!(
            decode_push_reply(&retryable),
            PushOutcome::Retryable,
            "{error}"
        );
        let expected = if error == "future_worker_error" {
            "unknown"
        } else {
            error
        };
        assert_eq!(
            receipt_detail(&test_delivery_status(&retryable))["code"],
            expected
        );
        let terminal = json!({"ok":false,"error":error,"retryable":false});
        assert_eq!(
            decode_push_reply(&terminal),
            if error == "no_route" {
                PushOutcome::RouteGone
            } else {
                PushOutcome::Terminal
            },
            "{error}"
        );
    }
    // An unknown code with no retry decision is still ambiguous, not refused.
    assert_eq!(
        decode_push_reply(&json!({"ok":false,"error":"future_worker_error"})),
        PushOutcome::Indeterminate
    );
}
/// Build the submission a local `callosum.push_submit` request names.
fn op_request_submission(op_request: &Value) -> PushSubmission {
    let mut worker = op_request["params"].clone();
    let key = worker
        .as_object_mut()
        .unwrap()
        .remove("target_x25519_pubkey_hex")
        .unwrap();
    worker["x25519_pubkey_hex"] = key;
    vector_submission(&worker)
}
#[test]
fn callosum_sealed_version_vectors_match_the_request_validator() {
    // Callosum tags push-submit-vectors-v2.1 and v3.5: each envelope version's
    // size boundaries, accepted or refused before any HTTP request.
    let mut vectors = pinned_reply_vectors(
        include_bytes!("../../../test-vectors/push-submit-v1/sealed-versions.json"),
        "13fe0394a1ca2166785c8b884a0cb38de3a4bf2ae9a04e7c96de9dff3e25433d",
    );
    assert_eq!(vectors.len(), 7);
    // Recorded before Connected Devices took version 3.
    vectors.retain(|vector| vector["name"] != "version_3_refused");
    let version_3: Vec<Value> = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/push-submit-v3.5/cases.json"
    ))
    .unwrap();
    assert_eq!(version_3.len(), 5);
    vectors.extend(version_3);
    for vector in vectors {
        let name = vector["name"].as_str().unwrap();
        let submission = op_request_submission(&vector["op_request"]);
        assert_eq!(
            submission.sealed_payload.len() as u64,
            vector["decoded_len"].as_u64().unwrap(),
            "{name}"
        );
        match vector.get("refusal") {
            Some(refusal) => {
                assert_eq!(
                    format!("params.{}", submission.request().unwrap_err()),
                    refusal["message"].as_str().unwrap(),
                    "{name}"
                );
                // The receipt keeps the code and the message, not a `detail`.
                let mut kept = refusal.clone();
                kept.as_object_mut().unwrap().remove("detail");
                assert_eq!(receipt_detail(&test_delivery_status(refusal)), kept);
            }
            None => assert_eq!(
                submission.request().unwrap(),
                vector["op_request"],
                "{name}"
            ),
        }
    }
}
#[test]
fn hosted_refusal_vectors_are_terminal_and_preserve_field_diagnostics() {
    let vectors = pinned_reply_vectors(
        include_bytes!("../../../test-vectors/push-submit-v1/refusals.json"),
        "c2b0b09a590a7547224caa14db7b0b745ef24f6462c7d49befe574e3d18a6b13",
    );
    assert_eq!(vectors.len(), 29);
    for vector in vectors {
        let refusal = &vector["refusal"];
        // Where the refusal is about the envelope's version or size, core's
        // validator refuses the same payload with the same words.
        let message = refusal["message"].as_str().unwrap();
        if message.contains("version") || message.contains("decoded bytes") {
            let submission = op_request_submission(&json!({"params": vector["params"]}));
            assert_eq!(
                format!("params.{}", submission.request().unwrap_err()),
                message
            );
        }
        assert_eq!(decode_push_reply(refusal), PushOutcome::Terminal);
        let status = test_delivery_status(refusal);
        assert!(status.starts_with("terminal:"));
        assert_eq!(receipt_detail(&status), *refusal);
    }
    assert_eq!(
        decode_push_reply(&json!({"code":"fed_target_unavailable"})),
        PushOutcome::Retryable
    );
    assert_eq!(
        decode_push_reply(&json!({"code":"fed_not_authorized"})),
        PushOutcome::Terminal
    );
    assert_eq!(
        decode_push_reply(&json!({"unexpected":true})),
        PushOutcome::Indeterminate
    );
}

#[test]
fn push_refusal_receipts_do_not_copy_unstructured_reply_text() {
    let message = format!("params.kind is unknown: {}", "fixture-secret".repeat(100));
    for reply in [
        json!({"code":"fed_bad_request", "message":message}),
        json!({"error":"fed_bad_request", "retryable":false, "message":"params.kind is unknown"}),
    ] {
        assert_eq!(
            receipt_detail(&test_delivery_status(&reply)),
            json!({"code":"fed_bad_request"})
        );
    }
}
#[test]
fn silent_kinds_force_active_interruption_level() {
    for kind in [PushKind::Retraction, PushKind::AskResolved] {
        let submission = PushSubmission {
            target_x25519_pubkey_hex: TARGET.into(),
            environment: PushRouteEnvironment::Sandbox,
            kind,
            collapse_id: "thread:1".into(),
            sealed_payload: vec![1],
            interruption_level: "time-sensitive".into(),
        };
        assert_eq!(
            submission.request().unwrap()["params"]["interruption_level"],
            "active"
        );
    }
}
#[test]
fn request_builder_enforces_payload_and_collapse_limits() {
    let vectors: Vec<Value> = serde_json::from_str(include_str!(
        "../../../test-vectors/push-submit-v1/requests.json"
    ))
    .unwrap();
    let mut submission = vector_submission(&vectors[0]);
    submission.sealed_payload = vec![1; 2097];
    assert!(submission.request().is_ok());
    submission.sealed_payload.push(1);
    assert!(submission.request().unwrap_err().contains("2097"));
    submission.sealed_payload = vec![2];
    assert!(submission.request().unwrap_err().contains("version"));
    submission.sealed_payload = vec![1];
    for id in ["".to_string(), "x".repeat(65), "\n".into(), "é".into()] {
        submission.collapse_id = id;
        assert!(submission.request().unwrap_err().contains("collapse_id"));
    }
}
#[tokio::test]
async fn no_route_retires_the_deleted_route_without_resubmission() {
    let (sender, transport) = sender(
        ready_read(),
        json!({"ok":false,"error":"no_route","retryable":false}),
    );
    let ask = ask("ask_route_gone", AskUrgency::High, false);
    let first = sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    assert!(first[0].apns_status.starts_with("route_gone:"));
    let second = sender
        .send_ask(&ask, PushKind::ThreadUpdate, 2000, 2000)
        .await;
    assert_eq!(second[0].accounting_kind, "no_route_wait");
    assert_eq!(transport.submissions.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn rate_limited_is_retryable_with_backoff() {
    let (sender, transport) = sender(
        ready_read(),
        json!({"ok":false,"error":"rate_limited","retryable":true}),
    );
    let ask = ask("ask_backoff", AskUrgency::High, false);
    assert!(
        sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await[0]
            .apns_status
            .starts_with("retryable:")
    );
    assert_eq!(
        sender
            .send_ask(&ask, PushKind::ThreadUpdate, 2000, 2000)
            .await[0]
            .apns_status,
        "retryable:backoff"
    );
    sender
        .send_ask(&ask, PushKind::ThreadUpdate, 62_000, 62_000)
        .await;
    assert_eq!(transport.submissions.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn retryable_replies_retry_with_backoff_without_claiming_delivery_and_name_the_code() {
    // Two known indeterminate codes and one this sender does not know yet.
    for error in [
        "rendezvous_indeterminate",
        "upstream_indeterminate",
        "future_worker_error",
    ] {
        assert_retryable_reply_is_resubmitted(error).await;
    }
}
async fn assert_retryable_reply_is_resubmitted(error: &str) {
    let (sender, transport) = sender(
        ready_read(),
        json!({"ok":false,"error":error,"retryable":true}),
    );
    let ask = ask("ask_retry", AskUrgency::High, false);
    let first = sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await;
    assert!(
        first[0].apns_status.starts_with("retryable:"),
        "{}",
        first[0].apns_status
    );
    let expected = if error == "future_worker_error" {
        "unknown"
    } else {
        error
    };
    assert_eq!(receipt_detail(&first[0].apns_status)["code"], expected);
    assert!(sender.ambiguous_events.lock().unwrap().is_empty());
    let during_backoff = sender.send_ask(&ask, PushKind::Delivery, 1000, 2000).await;
    assert_eq!(during_backoff[0].apns_status, "retryable:backoff");
    assert_eq!(transport.submissions.lock().unwrap().len(), 1);
    let retried = sender
        .send_ask(&ask, PushKind::Delivery, 1000, 61_000)
        .await;
    assert!(retried[0].apns_status.starts_with("retryable:"));
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    assert_eq!(submissions[0].collapse_id, submissions[1].collapse_id);
    // A resubmission is the same event under a later stamp: the phone treats
    // a stamp that does not exceed the last one it saw for the ask as a replay.
    let (first, second) = (open(&submissions[0]), open(&submissions[1]));
    assert_eq!(first["eventAtMs"], 1000);
    assert!(second["eventAtMs"].as_i64().unwrap() > 1000);
    let without_stamp = |mut plaintext: Value| {
        plaintext.as_object_mut().unwrap().remove("eventAtMs");
        plaintext
    };
    assert_eq!(without_stamp(first), without_stamp(second));
}
#[tokio::test]
async fn rendezvous_refused_does_not_schedule_a_retry() {
    for observed_status in [400, 401] {
        let (sender, transport) = sender(
            ready_read(),
            json!({"ok":false,"error":"rendezvous_refused","retryable":false,"observed_status":observed_status}),
        );
        let result = sender
            .send_ask(
                &ask("ask_refused", AskUrgency::High, false),
                PushKind::Delivery,
                1000,
                1000,
            )
            .await;
        assert!(result[0].apns_status.starts_with("terminal:"));
        assert!(sender.retry_after.lock().unwrap().is_empty());
        assert!(sender.ambiguous_events.lock().unwrap().is_empty());
        assert!(sender.retired_routes.lock().unwrap().is_empty());
        assert_eq!(transport.submissions.lock().unwrap().len(), 1);
    }
}
#[tokio::test]
async fn malformed_reply_is_accounted_without_automatic_retry() {
    let (sender, transport) = sender(ready_read(), json!({"unexpected":true}));
    let ask = ask("ask_ambiguous", AskUrgency::High, false);
    assert!(
        sender.send_ask(&ask, PushKind::Delivery, 1000, 1000).await[0]
            .apns_status
            .starts_with("may_have_been_sent:")
    );
    let duplicate = sender
        .send_ask(&ask, PushKind::Delivery, 1000, 62_000)
        .await;
    assert_eq!(
        duplicate[0].apns_status,
        "may_have_been_sent:duplicate_event_suppressed"
    );
    assert_eq!(transport.submissions.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn sealed_payload_keeps_ask_data_off_the_relay_plane() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let mut ask = ask("ask_pointer_only", AskUrgency::High, false);
    ask.question.clear();
    let attribution = PushAgentAttribution {
        agent_id: "agent-ada".into(),
        agent_name: "Ada".into(),
    };
    assert!(attribution.agent_id.as_bytes().len() <= 64);
    // Settlement sends the retraction and the resolution with one timestamp;
    // the resolution is stamped one millisecond later.
    for (kind, at) in [
        (PushKind::Delivery, 1000),
        (PushKind::ThreadUpdate, 2000),
        (PushKind::Retraction, 3000),
        (PushKind::AskResolved, 3000),
    ] {
        let attribution =
            matches!(kind, PushKind::Delivery | PushKind::ThreadUpdate).then_some(&attribution);
        ask.question = if kind == PushKind::ThreadUpdate {
            "Should the operator approve the launch?".into()
        } else {
            String::new()
        };
        let plans = append_plans(&ask, "agent", at);
        let prepared = sender
            .prepare_ask(
                &ask,
                kind,
                at,
                at,
                attribution,
                None,
                plans[0].thread_update_text.as_deref(),
                DeviceFilter::default(),
            )
            .await;
        sender.deliver(prepared, at, &HashSet::new()).await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 4);
    let expected_delivery = json!({
        "askId":"ask_pointer_only", "kind":"delivery", "eventAtMs":1000,
        "agentName":"Ada", "agentId":"agent-ada", "machineId":MACHINE_ID
    });
    assert_plaintext_vector("ask-delivery", &expected_delivery);
    for (submission, (kind, at, vector)) in submissions.iter().zip([
        (PushKind::Delivery, 1000, "ask-delivery"),
        (PushKind::ThreadUpdate, 2000, "ask-thread-update"),
        (PushKind::Retraction, 3000, "ask-retraction"),
        (PushKind::AskResolved, 3001, "ask-resolved"),
    ]) {
        let plaintext = open(submission);
        assert_sealed_plaintext_vector(vector, submission);
        assert_eq!(plaintext["machineId"], MACHINE_ID);
        assert_eq!(submission.environment, PushRouteEnvironment::Sandbox);
        if kind == PushKind::Delivery {
            assert_eq!(plaintext, expected_delivery);
            assert!(plaintext.get("askId").is_some());
            assert!(plaintext.get("elicitationId").is_none());
        } else if kind == PushKind::ThreadUpdate {
            assert_eq!(
                plaintext,
                json!({
                    "askId":"ask_pointer_only", "kind":"thread_update", "eventAtMs":2000,
                    "agentName":"Ada", "agentId":"agent-ada", "machineId":MACHINE_ID,
                    "question":"Should the operator approve the launch?",
                    "excerpt":"The launch is ready. Checks passed."
                })
            );
            if let Some(path) = std::env::var_os("CK_ASK_THREAD_UPDATE_VECTOR_OUTPUT") {
                std::fs::write(path, open_plaintext(submission)).unwrap();
            }
        } else {
            assert_eq!(
                plaintext,
                json!({"askId":"ask_pointer_only","kind":kind.as_str(),"eventAtMs":at,"machineId":MACHINE_ID})
            );
            assert!(plaintext.get("agentId").is_none());
            assert!(plaintext.get("agentName").is_none());
        }
        let bytes = open_plaintext(submission);
        assert!(bytes.len() <= 2048, "plaintext exceeded the push ceiling");
        assert!(!submission
            .request()
            .unwrap()
            .to_string()
            .contains("private context"));
    }
}

#[tokio::test]
async fn delivery_question_is_sanitized_and_cut_on_character_boundaries() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let cut_question = "x".repeat(148) + "🧠tail";
    let cases = [
        (
            "ask_with_question",
            "Should the operator approve the launch?".to_owned(),
            Some("Should the operator approve the launch?".to_owned()),
            Some("ask-delivery-question"),
        ),
        (
            "ask_question_cut",
            cut_question,
            Some("x".repeat(148) + "🧠…"),
            Some("ask-delivery-question-cut"),
        ),
        (
            "ask_question_controls",
            "Line\n\r\t\u{0001}end\u{2028}next\u{2029}tail".to_owned(),
            Some("Line    end next tail".to_owned()),
            None,
        ),
        ("ask_empty_question", String::new(), None, None),
        (
            "ask_whitespace_question",
            "\n\t\r".to_owned(),
            None,
            Some("ask-delivery-no-question"),
        ),
    ];
    for (index, (id, raw_question, expected_question, vector)) in cases.into_iter().enumerate() {
        let mut ask = ask(id, AskUrgency::High, false);
        ask.question = raw_question;
        let at = 1000 + index as i64;
        let results = sender.send_ask(&ask, PushKind::Delivery, at, at).await;
        assert_eq!(results.len(), 1);
        let submission = transport.submissions.lock().unwrap()[index].clone();
        let mut expected = json!({
            "askId": id,
            "kind": "delivery",
            "eventAtMs": at,
            "machineId": MACHINE_ID
        });
        if let Some(question) = expected_question {
            expected["question"] = json!(question);
        }
        let plaintext = open(&submission);
        assert_eq!(plaintext, expected);
        assert!(open_plaintext(&submission).len() <= 2048);
        if let Some(vector) = vector {
            assert_plaintext_vector(vector, &expected);
            assert_sealed_plaintext_vector(vector, &submission);
        }
    }
    let submissions = transport.submissions.lock().unwrap();
    let cut = open(&submissions[1]);
    assert_eq!(cut["question"].as_str().unwrap().chars().count(), 150);
    assert!(cut["question"].as_str().unwrap().ends_with("🧠…"));
}

#[tokio::test]
async fn question_over_budget_is_omitted_so_push_is_submitted() {
    let machine_id = "m".repeat(1900);
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(&machine_id));
    let mut ask_without_question = ask("ask_question_budget", AskUrgency::High, false);
    ask_without_question.question.clear();
    let results = sender
        .send_ask(&ask_without_question, PushKind::Delivery, 1000, 1000)
        .await;
    assert_eq!(results[0].apns_status, "200");
    assert!(open_plaintext(&transport.submissions.lock().unwrap()[0]).len() <= 2048);

    let mut ask_with_question = ask_without_question;
    ask_with_question.question = "q".repeat(150);
    let results = sender
        .send_ask(&ask_with_question, PushKind::Delivery, 1001, 1001)
        .await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].apns_status, "200");
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    let delivered = open(&submissions[1]);
    assert!(delivered.get("question").is_none());
    assert_eq!(delivered["askId"], "ask_question_budget");
    assert_eq!(delivered["eventAtMs"], 1001);
    assert_eq!(delivered["machineId"], machine_id);
    let mut with_question = delivered.clone();
    with_question["question"] = json!("q".repeat(150));
    assert!(with_question.to_string().len() > 2048);
    assert!(open_plaintext(&submissions[1]).len() <= 2048);
    assert_plaintext_vector("ask-delivery-question-over-budget", &delivered);
    assert_sealed_plaintext_vector("ask-delivery-question-over-budget", &submissions[1]);
}

#[tokio::test]
async fn thread_update_text_is_sanitized_and_cut_like_question_and_room_excerpt() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let mut ask = ask("ask_thread_text", AskUrgency::High, false);
    let raw = "Line\n\r\t\u{0001}end\u{2028}next\u{2029}".to_owned() + &"x".repeat(131) + "🧠tail";
    ask.question = raw.clone();
    let prepared = sender
        .prepare_ask(
            &ask,
            PushKind::ThreadUpdate,
            2000,
            2000,
            None,
            None,
            Some(&raw),
            DeviceFilter::default(),
        )
        .await;
    sender.deliver(prepared, 2000, &HashSet::new()).await;
    let submissions = transport.submissions.lock().unwrap();
    let plaintext = open(&submissions[0]);
    let expected = "Line    end next ".to_owned() + &"x".repeat(131) + "🧠…";
    assert_eq!(plaintext["question"], expected);
    assert_eq!(plaintext["excerpt"], expected);
    assert_eq!(expected.chars().count(), 150);
    let room = room_mention_push_plaintext(&PlannedRoomMentionPush {
        room_id: "room_text".into(),
        room_title: "Room".into(),
        post_seq: 1,
        post_text: raw,
        event_at_ms: 2000,
        author_name: "Ada".into(),
        author_agent_id: None,
        reason: None,
    });
    assert_eq!(plaintext["excerpt"], room["excerpt"]);
}

#[tokio::test]
async fn thread_update_over_budget_omits_question_then_excerpt_and_still_sends() {
    for (machine_len, excerpt_kept) in [(1000, true), (1700, false)] {
        let machine_id = "m".repeat(machine_len);
        let (sender, transport) =
            sender_with_machine_id(ready_read(), Value::Null, Some(&machine_id));
        let mut ask = ask("ask_thread_budget", AskUrgency::High, false);
        ask.question = "🧠".repeat(151);
        let text = "🧠".repeat(151);
        let attribution = PushAgentAttribution {
            agent_name: "Ada".into(),
            agent_id: "agent-ada".into(),
        };
        let prepared = sender
            .prepare_ask(
                &ask,
                PushKind::ThreadUpdate,
                2000,
                2000,
                Some(&attribution),
                None,
                Some(&text),
                DeviceFilter::default(),
            )
            .await;
        let results = sender.deliver(prepared, 2000, &HashSet::new()).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].apns_status, "200");
        let submissions = transport.submissions.lock().unwrap();
        let plaintext = open(&submissions[0]);
        assert!(plaintext.get("question").is_none());
        assert_eq!(plaintext.get("excerpt").is_some(), excerpt_kept);
        assert_eq!(plaintext["agentId"], "agent-ada");
        assert_eq!(plaintext["agentName"], "Ada");
        assert!(open_plaintext(&submissions[0]).len() <= 2048);
        let mut untrimmed = plaintext;
        untrimmed["question"] = json!("🧠".repeat(149) + "…");
        untrimmed["excerpt"] = json!("🧠".repeat(149) + "…");
        assert!(untrimmed.to_string().len() > 2048);
    }
}

#[tokio::test]
async fn unresolved_ask_head_omits_attribution_and_still_sends() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let ask = ask("ask_unresolved", AskUrgency::High, false);
    let results = sender
        .send_ask_attributed(&ask, PushKind::Delivery, 2000, 2000, None, None)
        .await;
    assert_eq!(results.len(), 1);
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    let plaintext = open(&submissions[0]);
    assert_plaintext_vector("ask-delivery-unresolved", &plaintext);
    assert_eq!(plaintext["askId"], "ask_unresolved");
    assert!(plaintext.get("elicitationId").is_none());
    assert!(plaintext.get("agentId").is_none());
    assert!(plaintext.get("agentName").is_none());
    assert!(open_plaintext(&submissions[0]).len() <= 2048);
}

#[tokio::test]
async fn elicitation_sealed_push_carries_pointer_and_silent_retraction() {
    let attribution = PushAgentAttribution {
        agent_id: "agent-grace".into(),
        agent_name: "Grace".into(),
    };
    assert!(attribution.agent_id.as_bytes().len() <= 64);
    let mut submissions = Vec::new();
    // Each delivery urgency is a separate card; the retraction follows the
    // high-urgency card on the same sender, so it carries a later stamp.
    let (normal_sender, normal_transport) =
        sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    normal_sender
        .send_elicitation_attributed(
            "el_head",
            PushKind::Delivery,
            3000,
            3000,
            "normal",
            Some(&attribution),
        )
        .await;
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    for (kind, urgency, at) in [
        (PushKind::Delivery, "high", 3000),
        (PushKind::Retraction, "high", 4000),
    ] {
        let attribution = (kind == PushKind::Delivery).then_some(&attribution);
        sender
            .send_elicitation_attributed("el_head", kind, at, at, urgency, attribution)
            .await;
    }
    {
        let high = transport.submissions.lock().unwrap();
        let normal = normal_transport.submissions.lock().unwrap();
        submissions.extend([high[0].clone(), normal[0].clone(), high[1].clone()]);
    }
    assert_eq!(submissions.len(), 3);
    let expected_delivery = json!({
        "kind":"elicitation", "elicitationId":"el_head", "eventAtMs":3000,
        "agentName":"Grace", "agentId":"agent-grace", "machineId":MACHINE_ID,
        "notificationId":"el_head.a033b79e34025474"
    });
    assert_plaintext_vector("elicitation-delivery", &expected_delivery);
    for (submission, (event, level, vector)) in submissions.iter().zip([
        ("elicitation", "time-sensitive", "elicitation-delivery"),
        ("elicitation", "active", "elicitation-delivery"),
        ("retraction", "active", "elicitation-retraction"),
    ]) {
        assert_eq!(
            submission.request().unwrap()["params"]["interruption_level"],
            level
        );
        let plaintext = open(submission);
        assert_sealed_plaintext_vector(vector, submission);
        assert_eq!(plaintext["machineId"], MACHINE_ID);
        if event == "elicitation" {
            assert_eq!(plaintext, expected_delivery);
            assert!(plaintext.get("elicitationId").is_some());
            assert!(plaintext.get("askId").is_none());
        } else {
            assert_eq!(
                plaintext,
                json!({"kind":event,"elicitationId":"el_head","eventAtMs":4000,"machineId":MACHINE_ID,"notificationId":"el_head.a033b79e34025474"})
            );
            assert!(plaintext.get("agentId").is_none());
            assert!(plaintext.get("agentName").is_none());
        }
        assert!(open_plaintext(submission).len() <= 2048);
    }
}

const SCOPED_CARD: &str = "acc_012345678901234567890123456789012345678901";
const LONG_CARD: &str = "acc_0123456789012345678901234567890123456789012";
const SCOPE_STAMP: i64 = 1_700_000_000_000;

async fn submit_elicitation_scope_sample(
    sender: &PushSender<RecordingTransport>,
    card_id: &str,
    kind: PushKind,
    scope_enabled: bool,
) {
    let prepared = sender
        .prepare_elicitation_with_scope(
            card_id,
            kind,
            0,
            SCOPE_STAMP,
            SCOPE_STAMP,
            "normal",
            None,
            Some(ElicitationCard {
                card_kind: "config_plan",
                subject: "Grace in project CortexKit",
                via_worker: false,
            }),
            DeviceFilter::default(),
            scope_enabled,
            None,
        )
        .await;
    let results = sender.deliver(prepared, SCOPE_STAMP, &HashSet::new()).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].apns_status, "200");
}

#[tokio::test]
async fn elicitation_push_scope_vectors_match_real_sender() {
    assert_eq!(SCOPED_CARD.len(), 46);
    assert_eq!(LONG_CARD.len(), 47);
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/elicitation-push-scope-v1");
    let update = std::env::var_os("UPDATE_ELICITATION_PUSH_SCOPE_SAMPLES").is_some();
    let mut samples = std::collections::BTreeMap::new();
    for (tag, card, machine, scope_enabled, suffix) in [
        (
            "scoped",
            SCOPED_CARD,
            MACHINE_ID,
            true,
            Some("a033b79e34025474"),
        ),
        (
            "shared-a",
            "el_1",
            MACHINE_ID,
            true,
            Some("a033b79e34025474"),
        ),
        (
            "shared-b",
            "el_1",
            "machine-from-hello-b",
            true,
            Some("90451b107c8addc2"),
        ),
        ("unscoped", SCOPED_CARD, MACHINE_ID, false, None),
        ("long-card", LONG_CARD, MACHINE_ID, true, None),
    ] {
        let authority = Arc::new(TestSealAuthority::default());
        let transport = RecordingTransport::default();
        let sender = PushSender::with_authority(
            transport.clone(),
            Arc::new(StaticLookup {
                result: ready_read(),
                machine_id: Some(machine.into()),
            }),
            authority.clone(),
        );
        let kinds: &[_] = if card == LONG_CARD {
            &[PushKind::Delivery]
        } else {
            &[PushKind::Delivery, PushKind::Retraction]
        };
        for &kind in kinds {
            submit_elicitation_scope_sample(&sender, card, kind, scope_enabled).await;
        }
        let notification_id = suffix.map(|suffix| format!("{card}.{suffix}"));
        let submissions = transport.submissions.lock().unwrap();
        assert_eq!(submissions.len(), kinds.len());
        for (index, (kind, submission)) in kinds.iter().zip(submissions.iter()).enumerate() {
            let plaintext = open(submission);
            let request = submission.request().unwrap();
            let collapse_id = &request["params"]["collapse_id"];
            assert_eq!(plaintext["elicitationId"], card);
            assert_eq!(plaintext["machineId"], machine);
            assert_eq!(plaintext["eventAtMs"], SCOPE_STAMP + index as i64);
            assert_eq!(
                plaintext
                    .get("notificationId")
                    .map(|id| id.as_str().unwrap()),
                notification_id.as_deref(),
            );
            assert_eq!(*collapse_id, notification_id.as_deref().unwrap_or(card));
            samples.insert(
                format!("{tag}-{}.json", kind.as_str()),
                json!({"plaintext": plaintext, "collapse_id": collapse_id}),
            );
        }
        assert_eq!(
            *authority.stamps.lock().unwrap(),
            std::collections::HashMap::from([(
                card.to_owned(),
                SCOPE_STAMP + kinds.len() as i64 - 1
            )]),
        );
    }

    if update {
        std::fs::create_dir_all(&dir).unwrap();
        for (file, sample) in samples {
            std::fs::write(
                dir.join(file),
                serde_json::to_string_pretty(&sample).unwrap() + "\n",
            )
            .unwrap();
        }
        return;
    }

    let mut refusal = samples["scoped-delivery.json"].clone();
    refusal["refusal"] = json!("notification_id_mismatch");
    refusal["plaintext"]["notificationId"] = json!(format!("{SCOPED_CARD}.a033b79e34025470"));
    let refusal_bytes = std::fs::read(dir.join("refusal-notification-id-mismatch.json")).unwrap();
    let saved_refusal: Value = serde_json::from_slice(&refusal_bytes).unwrap();
    assert_ne!(
        saved_refusal["plaintext"]["notificationId"],
        samples["scoped-delivery.json"]["plaintext"]["notificationId"],
        "refusal sample must not match the notification id formula",
    );
    samples.insert("refusal-notification-id-mismatch.json".into(), refusal);

    let mut checksums = std::collections::BTreeMap::new();
    for (file, sample) in samples {
        let expected = serde_json::to_string_pretty(&sample).unwrap() + "\n";
        let actual = std::fs::read(dir.join(&file)).unwrap();
        assert_eq!(actual, expected.as_bytes(), "{file}");
        checksums.insert(file, Sha256::digest(&actual));
    }
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    checksums.insert("README.md".into(), Sha256::digest(&readme));
    let manifest: String = checksums
        .into_iter()
        .map(|(file, digest)| format!("{digest:x}  {file}\n"))
        .collect();
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        manifest
    );
}

#[test]
fn elicitation_scope_fallback_logs_once_per_card() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "push_sender::tests::elicitation_scope_fallback_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.contains("pushed with its bare id"))
        .collect();
    for card in [LONG_CARD, "el_no_machine_scope"] {
        assert_eq!(
            lines.iter().filter(|line| line.contains(card)).count(),
            1,
            "{stderr}"
        );
    }
    assert_eq!(lines.len(), 2, "{stderr}");
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn elicitation_scope_fallback_logging_fixture() {
    for (card, machine) in [(LONG_CARD, Some(MACHINE_ID)), ("el_no_machine_scope", None)] {
        let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, machine);
        for scope_enabled in [false, true] {
            for kind in [PushKind::Delivery, PushKind::Retraction] {
                submit_elicitation_scope_sample(&sender, card, kind, scope_enabled).await;
            }
        }
        let submissions = transport.submissions.lock().unwrap();
        assert_eq!(submissions.len(), 4);
        for submission in submissions.iter() {
            let plaintext = open(submission);
            assert_eq!(submission.collapse_id, card);
            assert!(plaintext.get("notificationId").is_none());
            assert_eq!(
                plaintext.get("machineId").map(|id| id.as_str().unwrap()),
                machine
            );
        }
    }
}

#[tokio::test]
async fn user_card_sealed_push_matches_plaintext_vectors() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let attribution = PushAgentAttribution {
        agent_id: "agent-grace".into(),
        agent_name: "Grace".into(),
    };
    for (id, kind, at, card) in [
        (
            "el_consent",
            PushKind::Delivery,
            7000,
            Some(ElicitationCard {
                card_kind: "consent",
                subject: "Grace in project CortexKit",
                via_worker: false,
            }),
        ),
        (
            "el_secret",
            PushKind::Delivery,
            7001,
            Some(ElicitationCard {
                card_kind: "secret_use",
                subject: "Grace in project CortexKit",
                via_worker: false,
            }),
        ),
        ("el_secret", PushKind::Retraction, 7002, None),
        (
            "el_sandbox_worker",
            PushKind::Delivery,
            7003,
            Some(ElicitationCard {
                card_kind: "sandbox_escape",
                subject: "Grace in project CortexKit",
                via_worker: true,
            }),
        ),
        (
            "el_sandbox_head",
            PushKind::Delivery,
            7004,
            Some(ElicitationCard {
                card_kind: "sandbox_escape",
                subject: "Grace in project CortexKit",
                via_worker: false,
            }),
        ),
    ] {
        let prepared = sender
            .prepare_elicitation(
                id,
                kind,
                0,
                at,
                at,
                "normal",
                (kind == PushKind::Delivery).then_some(&attribution),
                card,
                DeviceFilter::default(),
                None,
            )
            .await;
        sender.deliver(prepared, at, &HashSet::new()).await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 5);
    for (submission, (name, id, kind)) in submissions.iter().zip([
        ("card-consent-delivery", "el_consent", PushKind::Delivery),
        ("card-secret-use-delivery", "el_secret", PushKind::Delivery),
        ("card-retraction", "el_secret", PushKind::Retraction),
        (
            "card-sandbox-escape-worker-delivery",
            "el_sandbox_worker",
            PushKind::Delivery,
        ),
        (
            "card-sandbox-escape-head-delivery",
            "el_sandbox_head",
            PushKind::Delivery,
        ),
    ]) {
        assert_sealed_plaintext_vector(name, submission);
        assert_eq!(submission.kind, kind);
        assert_eq!(submission.collapse_id, format!("{id}.a033b79e34025474"));
        let plaintext = open(submission);
        assert_eq!(plaintext["elicitationId"], id);
        assert_eq!(plaintext["machineId"], MACHINE_ID);
        assert!(plaintext.get("askId").is_none());
        assert_eq!(
            submission.request().unwrap()["params"]["interruption_level"],
            "active"
        );
        if kind == PushKind::Delivery {
            assert_eq!(plaintext["subject"], "Grace in project CortexKit");
            assert_eq!(plaintext["kind"], "elicitation");
        } else {
            assert_eq!(plaintext["kind"], "retraction");
            assert!(plaintext.get("cardKind").is_none());
            assert!(plaintext.get("subject").is_none());
        }
    }
}

#[tokio::test]
async fn quiet_card_sealed_push_matches_plaintext_vector() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let attribution = PushAgentAttribution {
        agent_id: "agent-grace".into(),
        agent_name: "Grace".into(),
    };
    let card = ElicitationCard {
        card_kind: "secret_use",
        subject: "Grace in project CortexKit",
        via_worker: false,
    };
    let quiet = HashSet::from(["test-fingerprint".to_owned()]);
    let prepared = sender
        .prepare_elicitation(
            "el_secret_quiet",
            PushKind::Delivery,
            0,
            7005,
            7005,
            "normal",
            Some(&attribution),
            Some(card),
            DeviceFilter::default(),
            Some(&quiet),
        )
        .await;
    sender.deliver(prepared, 7005, &HashSet::new()).await;

    let (quiet_text, collapse_id, interruption_level, kind) = {
        let submissions = transport.submissions.lock().unwrap();
        assert_eq!(submissions.len(), 1);
        let submission = &submissions[0];
        assert_sealed_plaintext_vector("card-quiet-delivery", submission);
        assert_eq!(submission.kind, PushKind::Delivery);
        assert_eq!(submission.collapse_id, "el_secret_quiet.a033b79e34025474");
        assert_eq!(submission.interruption_level, "active");
        (
            open(submission),
            submission.collapse_id.clone(),
            submission.interruption_level.clone(),
            submission.kind,
        )
    };

    // The same card without quiet phones seals byte-identical text minus `quiet`.
    let ordinary = sender
        .prepare_elicitation(
            "el_secret_quiet",
            PushKind::Delivery,
            0,
            7005,
            7005,
            "normal",
            Some(&attribution),
            Some(card),
            DeviceFilter::default(),
            None,
        )
        .await;
    sender.deliver(ordinary, 7005, &HashSet::new()).await;
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    let mut ordinary_text = open(&submissions[1]);
    assert_eq!(ordinary_text.get("quiet"), None);
    ordinary_text["eventAtMs"] = quiet_text["eventAtMs"].clone();
    let mut stripped = quiet_text.clone();
    stripped.as_object_mut().unwrap().remove("quiet");
    assert_eq!(stripped, ordinary_text);
    assert_eq!(submissions[1].collapse_id, collapse_id);
    assert_eq!(submissions[1].interruption_level, interruption_level);
    assert_eq!(submissions[1].kind, kind);
}

struct MultiPhoneLookup {
    targets: Vec<PushTarget>,
    machine_id: Option<String>,
}
impl PushTargetsLookup for MultiPhoneLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        let targets = self.targets.clone();
        Box::pin(async move { Ok(targets) })
    }

    fn machine_id(&self) -> Option<String> {
        self.machine_id.clone()
    }
}

#[tokio::test]
async fn elicitation_push_seals_quiet_text_only_for_named_phones() {
    let phones = [
        ("phone-quiet", "22".repeat(32)),
        ("phone-other", "33".repeat(32)),
        ("phone-quiet-two", "44".repeat(32)),
    ];
    let targets = phones
        .iter()
        .map(|(fingerprint, target_hex)| PushTarget {
            fingerprint: (*fingerprint).into(),
            name: (*fingerprint).into(),
            target_x25519_pubkey_hex: target_hex.clone(),
            push: ready_read(),
        })
        .collect();
    let transport = RecordingTransport::default();
    let authority = Arc::new(TestSealAuthority::default());
    let sender = PushSender::with_authority(
        transport.clone(),
        Arc::new(MultiPhoneLookup {
            targets,
            machine_id: Some(MACHINE_ID.into()),
        }),
        authority.clone(),
    );
    let card = Some(ElicitationCard {
        card_kind: "consent",
        subject: "Grace in project CortexKit",
        via_worker: false,
    });
    let quiet = HashSet::from(["phone-quiet".to_owned(), "phone-quiet-two".to_owned()]);

    let prepared = sender
        .prepare_elicitation(
            "el_chain_next",
            PushKind::Delivery,
            0,
            10_000,
            10_000,
            "normal",
            None,
            card,
            DeviceFilter::default(),
            Some(&quiet),
        )
        .await;
    sender.deliver(prepared, 10_000, &HashSet::new()).await;

    // A retraction never carries `quiet`, even when quiet phones are passed.
    let retraction = sender
        .prepare_elicitation(
            "el_chain_retract",
            PushKind::Retraction,
            0,
            10_100,
            10_100,
            "normal",
            None,
            None,
            DeviceFilter::default(),
            Some(&quiet),
        )
        .await;
    sender.deliver(retraction, 10_100, &HashSet::new()).await;

    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(
        submissions.len(),
        6,
        "three deliveries and three retractions"
    );
    let mut base_plaintext: Option<Value> = None;
    for submission in &submissions[..3] {
        assert_eq!(submission.kind, PushKind::Delivery);
        assert_eq!(submission.interruption_level, "active");
        assert_eq!(submission.collapse_id, "el_chain_next.a033b79e34025474");
        let mut plaintext = open(submission);
        let target = &submission.target_x25519_pubkey_hex;
        if target == &phones[0].1 || target == &phones[2].1 {
            assert_eq!(plaintext["quiet"], json!(true));
            assert!(open_plaintext(submission).len() <= 2048);
            plaintext.as_object_mut().unwrap().remove("quiet");
        } else {
            assert_eq!(target, &phones[1].1);
            assert!(plaintext.get("quiet").is_none());
        }
        if let Some(base) = &base_plaintext {
            assert_eq!(plaintext, *base);
        } else {
            base_plaintext = Some(plaintext);
        }
    }
    for submission in &submissions[3..] {
        assert_eq!(submission.kind, PushKind::Retraction);
        assert_eq!(open(submission).get("quiet"), None);
    }
    assert_eq!(
        authority
            .stamps
            .lock()
            .unwrap()
            .get("el_chain_next")
            .copied(),
        Some(10_000),
        "both variants of one card share a single event stamp"
    );
}

#[tokio::test]
async fn review_reply_sealed_push_matches_plaintext_vectors() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let attribution = PushAgentAttribution {
        agent_id: "agent-ada".into(),
        agent_name: "Ada".into(),
    };
    for (replied_notes, at) in [(1, 5000), (3, 5001)] {
        let prepared = sender
            .prepare_review_reply(
                "rv_reply",
                at,
                at,
                Some(&attribution),
                "plan.md",
                replied_notes,
            )
            .await;
        sender.deliver(prepared, at, &HashSet::new()).await;
    }

    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    for (submission, vector) in submissions
        .iter()
        .zip(["review-reply-one-note", "review-reply-multi-note"])
    {
        assert_sealed_plaintext_vector(vector, submission);
        assert_eq!(submission.kind, PushKind::Delivery);
        assert_eq!(submission.collapse_id, "rv_reply");
    }
}

#[tokio::test]
async fn room_mention_sealed_push_matches_plaintext_vectors() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let mentions = [
        (
            PlannedRoomMentionPush {
                room_id: "rm_mention".into(),
                room_title: "Release planning".into(),
                post_seq: 4,
                post_text: "Deploy window moved @operator, please confirm".into(),
                author_agent_id: Some("agent-host".into()),
                author_name: "Host".into(),
                event_at_ms: 6000,
                reason: None,
            },
            "room-mention",
        ),
        (
            PlannedRoomMentionPush {
                room_id: "rm_mention".into(),
                room_title: "Release planning".into(),
                post_seq: 5,
                post_text: "You have the floor".into(),
                author_agent_id: Some("agent-host".into()),
                author_name: "Host".into(),
                event_at_ms: 6001,
                reason: Some("floor"),
            },
            "room-mention-floor",
        ),
        (
            PlannedRoomMentionPush {
                room_id: "rm_mention".into(),
                room_title: "Release planning".into(),
                post_seq: 6,
                post_text: "Deploy window moved @operator, please confirm".into(),
                author_agent_id: None,
                author_name: "Host".into(),
                event_at_ms: 6002,
                reason: None,
            },
            "room-mention-unregistered",
        ),
    ];
    for (mention, _) in &mentions {
        let prepared = sender
            .prepare_room_mention(mention, mention.event_at_ms, DeviceFilter::default())
            .await;
        sender
            .deliver(prepared, mention.event_at_ms, &HashSet::new())
            .await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 3);
    for (submission, (mention, vector)) in submissions.iter().zip(&mentions) {
        assert_sealed_plaintext_vector(vector, submission);
        assert_eq!(submission.kind, PushKind::RoomMention);
        assert_eq!(
            submission.collapse_id,
            format!("{}:{}", mention.room_id, mention.post_seq)
        );
        let plaintext = open(submission);
        assert_eq!(plaintext["kind"], "room_mention");
        assert_eq!(plaintext["roomId"], mention.room_id);
        assert_eq!(plaintext["postSeq"], mention.post_seq);
        assert_eq!(plaintext["machineId"], MACHINE_ID);
        assert_eq!(plaintext["eventAtMs"], mention.event_at_ms);
        assert!(open_plaintext(submission).len() <= 2048);
        assert_eq!(
            submission.request().unwrap()["params"]["kind"],
            "room_mention"
        );
        assert_eq!(
            submission.request().unwrap()["params"]["interruption_level"],
            "active"
        );
        if mention.reason.is_some() {
            assert_eq!(plaintext["reason"], "floor");
            assert_eq!(plaintext["excerpt"], "You have the floor");
        } else {
            assert!(plaintext.get("reason").is_none());
        }
        if mention.author_agent_id.is_some() {
            assert_eq!(plaintext["agentId"], "agent-host");
        } else {
            assert!(plaintext.get("agentId").is_none());
        }
        assert_eq!(plaintext["agentName"], "Host");
    }
}

#[tokio::test]
async fn sealed_push_machine_id_matches_callosum_source() {
    let (sender, transport) =
        sender_with_machine_id(ready_read(), Value::Null, Some("daemon-hello-machine-id"));
    sender
        .send_ask(
            &ask("ask_machine_id", AskUrgency::High, false),
            PushKind::Delivery,
            1000,
            1000,
        )
        .await;

    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    assert_eq!(
        open(&submissions[0])["machineId"],
        "daemon-hello-machine-id"
    );
}

#[tokio::test]
async fn sealed_push_omits_machine_id_when_callosum_source_is_unavailable() {
    let (sender, transport) = sender(ready_read(), Value::Null);
    let ask = ask("ask_no_machine_id", AskUrgency::High, false);
    let mut results = Vec::new();
    for kind in [
        PushKind::Delivery,
        PushKind::ThreadUpdate,
        PushKind::AskResolved,
        PushKind::Retraction,
    ] {
        results.extend(sender.send_ask(&ask, kind, 1000, 1000).await);
    }
    for kind in [PushKind::Delivery, PushKind::Retraction] {
        results.extend(
            sender
                .send_elicitation_attributed("el_no_machine_id", kind, 1000, 1000, "high", None)
                .await,
        );
    }

    // A missing id never blocks the push: every kind is still sealed and sent.
    assert_eq!(
        results
            .iter()
            .map(|result| result.apns_status.as_str())
            .collect::<Vec<_>>(),
        vec!["200"; 6]
    );
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 6);
    for submission in submissions.iter() {
        assert!(open(submission).get("machineId").is_none());
    }
}

/// Lets a test take the machine id away and give it back between sends.
struct ChangingMachineIdLookup {
    machine_id: Mutex<Option<String>>,
}
impl PushTargetsLookup for ChangingMachineIdLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async { Ok(vec![target(ready_read())]) })
    }

    fn machine_id(&self) -> Option<String> {
        self.machine_id.lock().unwrap().clone()
    }
}

#[test]
fn missing_machine_id_logs_one_line_per_outage() {
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args([
            "--exact",
            "push_sender::tests::missing_machine_id_logging_fixture",
            "--ignored",
            "--nocapture",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    let lines: Vec<_> = stderr
        .lines()
        .filter(|line| line.starts_with("[push]"))
        .collect();
    // Two outages separated by a send that had the id: one line each.
    assert_eq!(
        lines,
        vec![
            "[push] daemon supplied no machine id; sealing pushes without machineId",
            "[push] daemon supplied no machine id; sealing pushes without machineId",
        ]
    );
}

#[tokio::test]
#[ignore = "subprocess fixture for stderr assertions"]
async fn missing_machine_id_logging_fixture() {
    let lookup = Arc::new(ChangingMachineIdLookup {
        machine_id: Mutex::new(None),
    });
    let transport = RecordingTransport::default();
    let sender = PushSender::new(transport.clone(), lookup.clone());
    let ask = ask("logging_machine_id", AskUrgency::High, false);
    for kind in [PushKind::Delivery, PushKind::ThreadUpdate] {
        sender.send_ask(&ask, kind, 1000, 1000).await;
    }
    *lookup.machine_id.lock().unwrap() = Some(MACHINE_ID.into());
    sender
        .send_ask(&ask, PushKind::Retraction, 2000, 2000)
        .await;
    *lookup.machine_id.lock().unwrap() = None;
    for kind in [PushKind::AskResolved, PushKind::Retraction] {
        sender.send_ask(&ask, kind, 3000, 3000).await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 5);
    assert_eq!(open(&submissions[2])["machineId"], MACHINE_ID);
}

#[test]
fn agent_append_on_pending_user_ask_plans_thread_update_push() {
    let ask = ask("ask_update", AskUrgency::High, false);
    let plans = append_plans(&ask, "agent", 2000);
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].kind, PushKind::ThreadUpdate);
    assert_eq!(plans[0].event_at_ms, 2000);
    assert_eq!(
        plans[0].thread_update_text.as_deref(),
        Some("The launch is ready.\nChecks passed.")
    );
    assert!(append_plans(&ask, "user", 2000).is_empty());
    let mut parent = ask.clone();
    parent.recipient_kind = AskRecipientKind::ParentSession;
    assert!(append_plans(&parent, "agent", 2000).is_empty());
}
#[test]
fn low_urgency_asks_skip_thread_update_banners() {
    assert!(append_plans(&ask("low", AskUrgency::Low, false), "agent", 2000).is_empty());
}
#[test]
fn repeated_append_that_wrote_nothing_plans_no_thread_update_push() {
    let ask = ask("ask_repeat", AskUrgency::High, false);
    let plans = plan_ask_push_transitions(
        "ask.append_context",
        &json!({"requestID":ask.request_id}),
        &json!({"requestID":ask.request_id,"duplicate_of_recent":true,
            "thread":[{"who":"agent","atMs":2000,"text":"The launch is ready."}]}),
        |_| Some(ask.clone()),
        |_, _| false,
    );
    assert!(plans.is_empty());
}
#[test]
fn every_end_of_a_question_resolves_a_visible_banner_with_one_push() {
    let ask = ask("ask_terminal", AskUrgency::High, false);
    for method in [
        "ask.persist_answer",
        "ask.resolve_user_ask",
        "ask.resolve_user_ask_checked",
    ] {
        let plans = terminal_plans(method, &ask, true);
        assert_eq!(plans.len(), 1, "{method}");
        assert_eq!(plans[0].kind, PushKind::AskResolved);
        assert_eq!(plans[0].event_at_ms, 2000);
        assert!(terminal_plans(method, &ask, false).is_empty());
    }
    let mut settled = ask.clone();
    settled.answered_at = Some(2000);
    assert_eq!(
        plan_ask_push_transitions(
            "ask.persist_answer",
            &Value::Null,
            &json!({"ok":true,"request":settled}),
            |_| None,
            |_, kind| kind == PushKind::ThreadUpdate
        )
        .len(),
        1
    );

    assert!(settlement_transition(ask.clone()).is_none());
    let ends: [fn(&mut AskRequest); 3] = [
        |ask| ask.answered_at = Some(3000),
        |ask| ask.canceled_at = Some(3000),
        |ask| ask.auto_proceeded_at = Some(3000),
    ];
    for end in ends {
        let mut settled = ask.clone();
        end(&mut settled);
        let push = settlement_transition(settled).unwrap();
        assert_eq!((push.kind, push.event_at_ms), (PushKind::AskResolved, 3000));
    }
}
#[test]
fn settlement_without_a_timestamp_skips_pushes_when_no_banner_was_accepted() {
    let missing_timestamp_ask = ask("ask_missing_timestamp", AskUrgency::High, false);
    let plans = plan_ask_push_transitions(
        "ask.resolve_user_ask",
        &Value::Null,
        &json!({"ok": true, "request": missing_timestamp_ask}),
        |_| None,
        |_, _| false,
    );
    assert!(plans.is_empty());
}
#[test]
fn urgency_gate_low_or_non_user_ask_sends_nothing() {
    assert!(record_plans(&ask("low", AskUrgency::Low, false)).is_empty());
    let mut parent = ask("parent", AskUrgency::High, true);
    parent.recipient_kind = AskRecipientKind::ParentSession;
    assert!(record_plans(&parent).is_empty());
    for (urgency, blocking) in [
        (AskUrgency::Normal, false),
        (AskUrgency::High, false),
        (AskUrgency::Low, true),
    ] {
        assert_eq!(record_plans(&ask("eligible", urgency, blocking)).len(), 1);
    }
}
#[tokio::test]
async fn device_read_states_do_not_submit_or_conflate_failures() {
    for (state, expected_kind, expected_status) in [
        (PushDeviceReadResult::NoDevice, "delivery", "no_device"),
        (
            PushDeviceReadResult::NeedsReenrollment,
            "delivery",
            "needs_reenrollment",
        ),
        (
            PushDeviceReadResult::NoRoute,
            "no_route_wait",
            "no_route_wait",
        ),
        (
            PushDeviceReadResult::Ready {
                push_seal_pubkey: PUBLIC.into(),
                routes: vec![],
            },
            "no_route_wait",
            "no_route_wait",
        ),
        (
            PushDeviceReadResult::Unavailable("subc transport error".into()),
            "delivery",
            "subc transport error",
        ),
    ] {
        let (sender, transport) = sender(state, Value::Null);
        let results = sender
            .send_ask(
                &ask("ask_read", AskUrgency::High, false),
                PushKind::Delivery,
                1000,
                1000,
            )
            .await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].accounting_kind, expected_kind);
        assert!(results[0].apns_status.contains(expected_status));
        assert!(transport.submissions.lock().unwrap().is_empty());
    }
}
#[tokio::test]
async fn non_ascii_sealing_key_is_rejected_without_panicking_or_submitting() {
    let ready = PushDeviceReadResult::Ready {
        push_seal_pubkey: "€€".into(),
        routes: vec![PushDeviceRoute {
            environment: PushRouteEnvironment::Sandbox,
            platform_token: "token-from-callosum".into(),
        }],
    };
    let (sender, transport) = sender(ready, Value::Null);
    let results = sender
        .send_ask(
            &ask("ask_bad_key", AskUrgency::High, false),
            PushKind::Delivery,
            1000,
            1000,
        )
        .await;
    assert_eq!(results.len(), 1);
    assert!(results[0].apns_status.starts_with("payload_error:"));
    assert!(results[0].apns_status.contains("ASCII hex"));
    assert!(transport.submissions.lock().unwrap().is_empty());
}
#[tokio::test]
async fn route_environments_are_passed_through_without_sender_config() {
    let mut ready = ready_read();
    if let PushDeviceReadResult::Ready { routes, .. } = &mut ready {
        routes.push(PushDeviceRoute {
            environment: PushRouteEnvironment::Production,
            platform_token: "prod-token".into(),
        });
        routes.push(PushDeviceRoute {
            environment: PushRouteEnvironment::Other("fcm".into()),
            platform_token: "installation-id".into(),
        });
    }
    let (sender, transport) = sender(ready, Value::Null);
    let results = sender
        .send_ask(
            &ask("ask_routes", AskUrgency::High, false),
            PushKind::Delivery,
            1000,
            1000,
        )
        .await;
    assert_eq!(results.len(), 3);
    assert_ne!(results[0].device, results[1].device);
    let submissions = transport.submissions.lock().unwrap();
    for (submission, name) in submissions.iter().zip(["sandbox", "production", "fcm"]) {
        assert_eq!(submission.request().unwrap()["params"]["environment"], name);
    }
}
#[tokio::test]
async fn module_config_refuses_push_and_discovery_needs_no_push_setting() {
    // `push` is not a module setting: stored rows lost it in migration 312.
    assert!(ModuleConfig::from_value(Some(&json!({"push":{"enabled":false}}))).is_err());
    let (sender, transport) = sender(ready_read(), Value::Null);
    let results = sender
        .send_ask(
            &ask("discovered", AskUrgency::High, false),
            PushKind::Delivery,
            1000,
            1000,
        )
        .await;
    assert_eq!(results[0].apns_status, "200");
    assert_eq!(
        transport.submissions.lock().unwrap()[0].target_x25519_pubkey_hex,
        TARGET
    );
}

#[test]
fn agent_name_sanitization_strips_controls_collapses_whitespace_and_bounds_scalars() {
    assert_eq!(
        sanitize_agent_name("  Ada\n\tLovelace\u{0001}  Assistant  "),
        "Ada Lovelace Assistant"
    );

    let hundred = "x".repeat(100);
    let truncated = sanitize_agent_name(&hundred);
    assert_eq!(truncated, "x".repeat(64));
    assert_eq!(truncated.chars().count(), 64);

    let multibyte = format!("{}🧠tail", "a".repeat(63));
    let boundary = sanitize_agent_name(&multibyte);
    assert_eq!(boundary.chars().count(), 64);
    assert!(boundary.ends_with('🧠'));
}

#[tokio::test]
async fn oversized_agent_id_is_omitted_without_blocking_delivery() {
    let (sender, transport) = sender(ready_read(), Value::Null);
    let attribution = PushAgentAttribution {
        agent_id: "a".repeat(65),
        agent_name: "Ada".into(),
    };
    let results = sender
        .send_ask_attributed(
            &ask("ask_pointer_only", AskUrgency::High, false),
            PushKind::Delivery,
            1000,
            1000,
            Some(&attribution),
            None,
        )
        .await;
    assert_eq!(results.len(), 1);
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    let plaintext = open(&submissions[0]);
    assert_eq!(plaintext["agentName"], "Ada");
    assert!(plaintext.get("agentId").is_none());
    assert!(open_plaintext(&submissions[0]).len() <= 2048);
}

#[test]
fn elicitation_push_plaintext_identifies_card_and_retraction() {
    for (kind, bytes, at) in [
        (
            PushKind::Delivery,
            include_str!("../../../test-vectors/elicitation-records-v1/push-new.json"),
            1000,
        ),
        (
            PushKind::Retraction,
            include_str!("../../../test-vectors/elicitation-records-v1/push-retraction.json"),
            2000,
        ),
    ] {
        let pinned: serde_json::Value = serde_json::from_str(bytes).unwrap();
        assert_eq!(
            super::elicitation_push_plaintext("el_head", kind, 0, at),
            pinned["reply"]
        );
    }
}

#[tokio::test]
async fn reopened_card_pushes_seal_rounds_and_strictly_increasing_stamps() {
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    for (round, kind) in [
        (0, PushKind::Delivery),
        (0, PushKind::Retraction),
        (1, PushKind::Delivery),
        (1, PushKind::Retraction),
    ] {
        let prepared = sender
            .prepare_elicitation(
                "el_reopened",
                kind,
                round,
                8000,
                8000,
                "normal",
                None,
                (kind == PushKind::Delivery).then_some(ElicitationCard {
                    card_kind: "config_plan",
                    subject: "Grace in project CortexKit",
                    via_worker: false,
                }),
                DeviceFilter::default(),
                None,
            )
            .await;
        sender.deliver(prepared, 8000, &HashSet::new()).await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 4);
    for (index, (submission, name)) in submissions
        .iter()
        .zip([
            "card-round-0-delivery",
            "card-round-0-retraction",
            "card-round-1-delivery",
            "card-round-1-retraction",
        ])
        .enumerate()
    {
        assert_sealed_plaintext_vector(name, submission);
        let plaintext = open(submission);
        assert_eq!(plaintext["eventAtMs"], 8000 + index as i64);
        assert_eq!(plaintext["elicitationId"], "el_reopened");
        if index < 2 {
            assert!(plaintext.get("round").is_none());
        } else {
            assert_eq!(plaintext["round"], 1);
        }
    }
}

#[tokio::test]
async fn form_push_seals_only_envelope_and_bounded_summary() {
    use prefrontal_core::ask::form::{AskForm, FormRound};
    use prefrontal_core::ask::{AskSilencePolicy, SilencePolicyMode};
    let (sender, transport) = sender_with_machine_id(ready_read(), Value::Null, Some(MACHINE_ID));
    let mut ask = ask("ask_form", AskUrgency::Normal, false);
    ask.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(9000),
        effective_autonomy: 0.5,
    });
    let attribution = PushAgentAttribution {
        agent_id: "a".repeat(64),
        agent_name: "😀".repeat(64),
    };
    for (index, length) in [150, 151].into_iter().enumerate() {
        let form = AskForm { title: "😀".repeat(length), revision: 2, round: 2, rounds: vec![FormRound { round: 1, questions: vec![serde_json::from_value(json!({"id":"old","kind":"text","title":"Earlier private question","recommended":"earlier default"})).unwrap()], answers: None }, FormRound { round: 2, questions: vec![serde_json::from_value(json!({"id":"private","kind":"text","title":"Private question","recommended":"private default"})).unwrap()], answers: None }] };
        let at = 1000 + index as i64;
        sender
            .send_ask_attributed(
                &ask,
                PushKind::Delivery,
                at,
                at,
                Some(&attribution),
                Some(&form),
            )
            .await;
    }
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 2);
    for (index, submission) in submissions.iter().enumerate() {
        let expected_title = if index == 0 {
            "😀".repeat(150)
        } else {
            "😀".repeat(149) + "…"
        };
        assert_eq!(
            open(submission),
            json!({"askId":"ask_form","kind":"delivery","eventAtMs":1000 + index as i64,"machineId":MACHINE_ID,"agentName":"😀".repeat(64),"agentId":"a".repeat(64),"answerKind":"form","title":expected_title,"questionCount":1,"round":2,"deadlineAtMs":9000})
        );
        assert!(open_plaintext(submission).len() <= 2048);
    }
    drop(submissions);
    let mut form = AskForm {
        title: "Line\n\r\t\u{0001}end".into(),
        revision: 1,
        round: 1,
        rounds: vec![],
    };
    ask.silence_policy.as_mut().unwrap().mode = SilencePolicyMode::Fyi;
    sender
        .send_ask_attributed(&ask, PushKind::ThreadUpdate, 3000, 3000, None, Some(&form))
        .await;
    let submissions = transport.submissions.lock().unwrap();
    let value = open(submissions.last().unwrap());
    assert_eq!(value["title"], "Line    end");
    assert!(value.get("deadlineAtMs").is_none());
    drop(submissions);

    form.title = "Line\u{2028}Break\u{2029}Next".into();
    sender
        .send_ask_attributed(&ask, PushKind::ThreadUpdate, 4000, 4000, None, Some(&form))
        .await;
    let submissions = transport.submissions.lock().unwrap();
    assert_eq!(
        open(submissions.last().unwrap())["title"],
        "Line Break Next"
    );
}

#[test]
fn follow_up_plans_one_delivery_under_the_record_gate() {
    for (urgency, blocking, count) in [
        (AskUrgency::Normal, false, 1),
        (AskUrgency::Low, false, 0),
        (AskUrgency::Low, true, 1),
    ] {
        let ask = ask("follow_up", urgency, blocking);
        let mut request = serde_json::to_value(&ask).unwrap();
        request["updatedAtMs"] = json!(9000);
        let plans = plan_ask_push_transitions(
            "ask.update_user_ask",
            &Value::Null,
            &json!({"status":"updated","followUp":true,"request":request}),
            |_| None,
            // Keyed deliveries are planned whatever the receipts say; the
            // sender filters per device.
            |_, _| true,
        );
        assert_eq!(plans.len(), count);
        if count == 1 {
            assert_eq!(plans[0].kind, PushKind::Delivery);
            assert_eq!(plans[0].event_at_ms, 9000);
        }
        for result in [
            json!({"status":"updated","request":request}),
            json!({"status":"unchanged","followUp":true,"request":request}),
        ] {
            assert!(plan_ask_push_transitions(
                "ask.update_user_ask",
                &Value::Null,
                &result,
                |_| None,
                |_, _| true
            )
            .is_empty());
        }
    }
    let mut parent = ask("parent", AskUrgency::High, true);
    parent.recipient_kind = AskRecipientKind::ParentSession;
    assert!(plan_ask_push_transitions(
        "ask.update_user_ask",
        &Value::Null,
        &json!({"status":"updated","followUp":true,"request":parent}),
        |_| None,
        |_, _| true
    )
    .is_empty());
}

#[test]
fn undecodable_ask_kind_logs_id_and_decode_error_once() {
    let mut request =
        serde_json::to_value(ask("ask_undecodable_push_kind", AskUrgency::Normal, true)).unwrap();
    request["answerKind"] = json!("future_answer_kind");
    let mut messages = Vec::new();
    for _ in 0..2 {
        let plans = plan_ask_push_transitions_with_log(
            "ask.record",
            &Value::Null,
            &json!({"request": request}),
            |_| None,
            |_, _| false,
            |message| messages.push(message),
        );
        assert!(plans.is_empty());
    }
    assert_eq!(messages.len(), 1);
    assert!(
        messages[0].contains("ask_undecodable_push_kind"),
        "{messages:?}"
    );
    assert!(
        messages[0].contains("unknown variant `future_answer_kind`"),
        "{messages:?}"
    );
    assert!(messages[0].contains("revision:1:round:1"), "{messages:?}");
    assert!(
        messages[0].contains("reason=record_decode_failed"),
        "{messages:?}"
    );
    request["revision"] = json!(2);
    plan_ask_push_transitions_with_log(
        "ask.record",
        &Value::Null,
        &json!({"request": request}),
        |_| None,
        |_, _| false,
        |message| messages.push(message),
    );
    assert_eq!(messages.len(), 2, "a new revision has its own diagnostic");
    assert!(messages[1].contains("revision:2:round:1"), "{messages:?}");
}

#[test]
fn missing_record_request_logs_identity_and_reason() {
    let mut messages = Vec::new();
    for _ in 0..2 {
        assert!(plan_ask_push_transitions_with_log(
            "ask.record",
            &json!({"requestID": "ask_missing_record_request"}),
            &json!({}),
            |_| None,
            |_, _| false,
            |line| messages.push(line),
        )
        .is_empty());
    }
    assert_eq!(messages, ["[push] delivery ask_missing_record_request:revision:1:round:1 reason=record_decode_failed: missing request"]);
}

#[test]
fn delivery_issue_log_is_one_line_per_revision_and_round() {
    let mut messages = Vec::new();
    for (revision, round) in [(1, 1), (1, 1), (2, 1), (2, 2)] {
        log_delivery_issue_once(
            &ask_delivery_key("ask_log_identity", revision, round),
            "seal_unavailable:temporary\nsecond line\rthird line",
            |line| messages.push(line),
        );
    }
    assert_eq!(messages.len(), 3);
    for line in &messages {
        assert_eq!(line.lines().count(), 1, "{line}");
        assert!(line.contains("reason=seal_unavailable:temporary second line third line"));
    }
    assert!(messages[2].contains("revision:2:round:2"));
}
#[test]
fn notice_payload_budget_handles_multibyte_names_and_escapes() {
    let mut value = serde_json::json!({"kind":"notice","noticeId":i64::MAX,"title":"\"界".repeat(60),
        "body":"界".repeat(2000),"sender":{"kind":"agent","id":"agent-id","name":"界".repeat(2000)},
        "severity":"urgent","machineId":"machine-id","eventAtMs":i64::MAX});
    super::fit_user_notice_plaintext(&mut value);
    assert!(value.to_string().len() <= 2048);
    assert_eq!(value["body"], "");
    assert_eq!(value["title"], "");
    let mut summary = serde_json::json!({"kind":"notice_summary","count":500,
        "senderNames":(0..500).map(|i|format!("{i}{}","界".repeat(120))).collect::<Vec<_>>(),
        "noticeIds":(1..=1000).collect::<Vec<_>>(),"eventAtMs":i64::MAX,"machineId":MACHINE_ID});
    super::fit_user_notice_plaintext(&mut summary);
    assert!(summary.to_string().len() <= 2048);
    assert_eq!(summary["count"], 500);
    assert_eq!(summary["senderNames"], serde_json::json!([]));
    assert!(summary["noticeIds"].as_array().unwrap().len() < 1000);
    assert_eq!(summary["machineId"], MACHINE_ID);
    assert_eq!(value["sender"]["kind"], "agent");
}

#[test]
fn notice_words_fit_at_the_seal_limit_and_go_first_over_it() {
    let budget = cortexkit_push_seal::MAX_PLAINTEXT_BYTES;
    let mut at_limit = json!({"kind":"notice","noticeId":7,"title":"Mara can’t run.",
        "body":"", "sender":{"kind":"system","name":"Alfonso","id":"system"},
        "severity":"attention","machineId":MACHINE_ID,"eventAtMs":1,
        "words":{"title":{"code":"fonso_without_account","values":{"fonso":{"id":"head-a","name":"Mara"}}},
                 "body":{"code":"fonso_without_account_more"}}});
    let padding = budget - at_limit.to_string().len();
    at_limit["body"] = json!("x".repeat(padding));
    assert_eq!(at_limit.to_string().len(), budget);
    let mut fits = at_limit.clone();
    fit_user_notice_plaintext(&mut fits);
    assert_eq!(fits, at_limit);

    let mut over = at_limit;
    over["body"] = json!("x".repeat(padding + 1));
    assert_eq!(over.to_string().len(), budget + 1);
    let mut english = over.clone();
    english.as_object_mut().unwrap().remove("words");
    fit_user_notice_plaintext(&mut over);
    assert_eq!(over, english);
}

#[test]
fn notice_refusal_logging_has_its_own_hourly_window() {
    assert!(super::notice_issue_due("notice-test", 100));
    assert!(!super::notice_issue_due("notice-test", 3_600_099));
    assert!(super::notice_issue_due("notice-test", 3_600_100));
    assert!(super::notice_issue_due("notice-summary-test", 100));
}

// Back-to-back reply pushes for one review can reach the phone out of order,
// and the phone refuses a push whose eventAtMs is older than one it already
// showed, so a burst must send only its newest.
#[test]
fn a_later_review_reply_push_supersedes_a_waiting_one() {
    let lookup = Arc::new(RosterLookup {
        reply: Mutex::new(Ok(Vec::new())),
        reads: Default::default(),
    });
    let sender = PushSender::new(RecordingTransport::default(), lookup);
    let first = sender.begin_review_reply_push("rv_one");
    let second = sender.begin_review_reply_push("rv_one");
    let other = sender.begin_review_reply_push("rv_two");
    assert!(!sender.finish_review_reply_push("rv_one", first));
    assert!(sender.finish_review_reply_push("rv_one", second));
    assert!(sender.finish_review_reply_push("rv_two", other));
    // Each review's entry is cleared once its newest push is sent, and a reply
    // after that starts a fresh push.
    assert!(sender.review_reply_pushes.lock().unwrap().is_empty());
    let later = sender.begin_review_reply_push("rv_one");
    assert!(!sender.finish_review_reply_push("rv_one", second));
    assert!(sender.finish_review_reply_push("rv_one", later));
}

#[test]
fn bounded_sets_forget_their_oldest_entries_past_the_cap() {
    let mut set = BoundedSet::with_cap(2);
    assert!(set.insert("a".to_owned()));
    assert!(!set.insert("a".to_owned()));
    assert!(set.insert("b".to_owned()));
    assert!(set.insert("c".to_owned()));
    assert_eq!(set.len(), 2);
    assert!(!set.contains(&"a".to_owned()));
    assert!(set.contains(&"b".to_owned()) && set.contains(&"c".to_owned()));
    // Push memory and log-once sets use the default cap.
    let mut default = BoundedSet::default();
    for n in 0..=BOUNDED_SET_CAP {
        default.insert(n);
    }
    assert_eq!(default.len(), BOUNDED_SET_CAP);
}

#[test]
fn notice_text_is_trimmed_to_the_seal_budget_in_a_few_measurements() {
    let body: String = "\u{1}é\"a".repeat(1_000);
    let notice = json!({"kind":"notice","noticeId":7,"title":"Build failed",
        "sender":{"kind":"agent","name":"ALF","id":"agent-a"},"severity":"urgent",
        "eventAtMs":1,"body":body});
    // The result must match removing one character at a time.
    let mut expected = notice.clone();
    while expected.to_string().len() > cortexkit_push_seal::MAX_PLAINTEXT_BYTES {
        let mut text = expected["body"].as_str().unwrap().to_owned();
        text.pop();
        expected["body"] = json!(text);
    }
    let mut trimmed = notice;
    PAYLOAD_MEASUREMENTS.with(|count| count.set(0));
    fit_user_notice_plaintext(&mut trimmed);
    assert_eq!(trimmed, expected);
    let measurements = PAYLOAD_MEASUREMENTS.with(|count| count.get());
    assert!(measurements <= 8, "{measurements} serializations");
}

/// App authors read the kinds and their fields from the contract page. A field
/// the sender adds, as its recorded samples show it, must be on the page too.
#[test]
fn the_contract_page_names_every_field_of_every_recorded_text() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let page = std::fs::read_to_string(root.join("docs/contracts/phone-notifications.md")).unwrap();
    let (_, kinds) = page.split_once("\n## The kinds\n").unwrap();
    let (kinds, _) = kinds.split_once("\n## The sender's key\n").unwrap();

    let mut texts = Vec::new();
    let mut files = vec![
        root.join("test-vectors/user-notice-push-v1/user-notice-push-samples.json"),
        root.join("test-vectors/agent-message-push-v1/agent-message-push-samples.json"),
        root.join("test-vectors/push-confirmation-waiting-v1/samples.json"),
    ];
    for entry in std::fs::read_dir(root.join("test-vectors/push-plaintext-v1")).unwrap() {
        let path = entry.unwrap().path();
        if path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            files.push(path);
        }
    }
    for file in files {
        let recorded = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        collect_sealed_texts(&recorded, &mut texts);
    }

    let mut seen = std::collections::BTreeSet::new();
    for text in &texts {
        let kind = text["kind"].as_str().unwrap();
        let heading = format!("\n### `{kind}`\n");
        let (_, section) = kinds
            .split_once(&heading)
            .unwrap_or_else(|| panic!("the page has no section for `{kind}`"));
        let section = section.split("\n### ").next().unwrap();
        for field in text.as_object().unwrap().keys() {
            assert!(
                ["kind", "eventAtMs", "machineId"].contains(&field.as_str())
                    || section.contains(&format!("`{field}`")),
                "the page doesn't name `{field}` of `{kind}`"
            );
        }
        seen.insert(kind.to_owned());
    }
    let described = kinds.matches("\n### `").count();
    assert_eq!(seen.len(), described, "recorded kinds: {seen:?}");
}

/// Every object with a `kind` and an `eventAtMs` in a recorded sample.
fn collect_sealed_texts(value: &Value, texts: &mut Vec<Value>) {
    match value {
        Value::Object(map) => {
            if map.contains_key("kind") && map.contains_key("eventAtMs") {
                texts.push(value.clone());
            }
            map.values()
                .for_each(|value| collect_sealed_texts(value, texts));
        }
        Value::Array(values) => values
            .iter()
            .for_each(|value| collect_sealed_texts(value, texts)),
        _ => {}
    }
}

/// Counts how many submissions are under way at once.
#[derive(Default)]
struct CountingTransport {
    running: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
}

impl PushTransport for CountingTransport {
    fn submit<'a>(&'a self, _submission: PushSubmission) -> PushFuture<'a, Value> {
        use std::sync::atomic::Ordering::SeqCst;
        Box::pin(async {
            let running = self.running.fetch_add(1, SeqCst) + 1;
            self.most.fetch_max(running, SeqCst);
            tokio::task::yield_now().await;
            self.running.fetch_sub(1, SeqCst);
            json!({"ok":true})
        })
    }
}

#[tokio::test]
async fn submissions_of_all_alerts_share_one_bound() {
    let sender = PushSender::new(
        CountingTransport::default(),
        Arc::new(StaticLookup {
            result: ready_read(),
            machine_id: None,
        }),
    );
    let mut pushes = Vec::new();
    for post_seq in 0..2 * MAX_SUBMISSIONS as i64 {
        let mention = PlannedRoomMentionPush {
            room_id: "rm_release".into(),
            room_title: "Release".into(),
            post_seq,
            post_text: "@operator".into(),
            author_agent_id: None,
            author_name: "Host".into(),
            event_at_ms: 1_000,
            reason: None,
        };
        pushes.push(
            sender
                .prepare_room_mention(&mention, 1_000, DeviceFilter::default())
                .await,
        );
    }
    let accepted = HashSet::new();
    let sent = futures_util::future::join_all(
        pushes
            .into_iter()
            .map(|push| sender.deliver(push, 1_000, &accepted)),
    )
    .await;
    assert!(sent.iter().all(|results| results[0].apns_status == "200"));
    assert_eq!(
        sender
            .transport
            .most
            .load(std::sync::atomic::Ordering::SeqCst),
        MAX_SUBMISSIONS
    );
}
