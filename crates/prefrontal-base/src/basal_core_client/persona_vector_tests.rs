//! Basal's `package-persona-v1` exchanges, copied byte for byte into
//! `test-vectors/basal-package-persona-v1-1130`. Each file holds the params Basal's real
//! handler received from `reserved:prefrontal` and the reply or refusal it gave. These tests
//! send the same calls through this client and check that prefrontal shapes each request the
//! same way, decodes every reply and refusal, and reads Basal's persona outcome from it.
//!
//! `test-vectors/basal-reader-checks/package-persona-v1.1` adds the replies Basal sends when a
//! version is already approved by something other than this persona.

use super::*;
use crate::flow_package_resolve::PERSONA_SOURCE;
use crate::log_capture::LogCapture;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// SHA-256 of the producer's `SHA256SUMS`, recorded when the samples were copied.
const SUMS_DIGEST: &str = "cbcdfae63b15b4f9d06cf0234eb4685b3c4bdc736e98c1d1a24fd71fb2a85929";

/// The phrase of the warning `call_with_persona` logs for a binding Basal did not approve.
const PERSONA_LOG: &str = "persona binding as refused or deferred";

macro_rules! sample {
    ($name:literal) => {
        (
            $name,
            include_bytes!(concat!(
                "../../../../test-vectors/basal-package-persona-v1-1130/",
                $name,
                ".json"
            )) as &[u8],
        )
    };
}

const SAMPLES: [(&str, &[u8]); 8] = [
    sample!("register-first-persona"),
    sample!("register-second-persona"),
    sample!("register-same-id-again"),
    sample!("register-same-id-new-digest"),
    sample!("ensure-alfonso"),
    sample!("ensure-alfonso-say"),
    sample!("register-outside-bound"),
    sample!("ensure-source-mismatch"),
];

#[derive(Debug, Clone, Copy, PartialEq)]
enum Expect {
    /// Basal approved the binding, whether it is new or kept.
    Bound,
    /// Basal accepted the registration but filed a card instead of approving it.
    CardRaised(&'static str),
    /// Basal refused the call with this error code.
    Refused(&'static str),
}

fn expected(name: &str) -> Expect {
    match name {
        "register-first-persona"
        | "register-second-persona"
        | "register-same-id-again"
        | "ensure-alfonso"
        | "ensure-alfonso-say" => Expect::Bound,
        "register-outside-bound" => Expect::CardRaised("bound_break_through"),
        "register-same-id-new-digest" => Expect::Refused("persona_conflict"),
        "ensure-source-mismatch" => Expect::Refused("persona_source_mismatch"),
        name => panic!("no expectation for {name}.json"),
    }
}

#[test]
fn package_persona_samples_match_their_sha256sums() {
    let sums = include_bytes!("../../../../test-vectors/basal-package-persona-v1-1130/SHA256SUMS");
    assert_eq!(format!("{:x}", Sha256::digest(sums)), SUMS_DIGEST);
    let sums = std::str::from_utf8(sums).unwrap();
    let listed: Vec<&str> = sums
        .lines()
        .map(|line| line.split_once("  ").unwrap().1)
        .collect();
    let mut names: Vec<String> = SAMPLES
        .iter()
        .map(|(name, _)| format!("{name}.json"))
        .collect();
    names.sort();
    assert_eq!(
        listed, names,
        "SHA256SUMS must cover exactly the eight exchanges"
    );
    for (name, bytes) in SAMPLES {
        let line = format!("{:x}  {name}.json", Sha256::digest(bytes));
        assert!(
            sums.lines().any(|listed| listed == line),
            "{name}.json does not match SHA256SUMS"
        );
    }
}

/// Answers every call with the sample's reply or refusal and records what the client sent.
struct SampleRoute {
    answer: Result<Value, ErrorBody>,
    requests: std::sync::Mutex<Vec<Value>>,
}

struct SampleDialer(Arc<SampleRoute>);

impl BasalCoreDialer for SampleDialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        let route = Arc::clone(&self.0);
        Box::pin(async move { Ok(route as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for SampleRoute {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            self.requests
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            match &self.answer {
                Ok(reply) => Ok(serde_json::to_vec(&json!({ "result": reply })).unwrap()),
                Err(error) => Err(FlowCallFailure::Refused(error.clone())),
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Builds the persona prefrontal would send. Prefrontal only claims its own module as the
/// source, so the one sample that claims `magic-context` gets a source built for the test.
fn flow_persona(name: &str, persona: &Value) -> FlowPersona {
    let source = if persona["source"] == serde_json::to_value(PERSONA_SOURCE).unwrap() {
        PERSONA_SOURCE
    } else {
        assert_eq!(
            name, "ensure-source-mismatch",
            "{name}.json: unexpected source"
        );
        assert_eq!(
            persona["source"],
            json!({"kind": "module", "module": "magic-context"})
        );
        FlowPersonaSource {
            kind: "module",
            module: Some("magic-context"),
        }
    };
    FlowPersona {
        id: persona["id"].as_str().unwrap().into(),
        digest: persona["digest"].as_str().unwrap().into(),
        source,
        title: persona["title"].as_str().map(str::to_owned),
    }
}

fn pick(reply: &Value, fields: &[&str]) -> Value {
    fields
        .iter()
        .map(|field| (field.to_string(), reply[*field].clone()))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

#[tokio::test]
async fn package_persona_samples_read_through_the_real_client() {
    for (name, bytes) in SAMPLES {
        let sample: Value = serde_json::from_slice(bytes).unwrap();
        let expect = expected(name);
        let params = &sample["params"];
        let persona = flow_persona(name, &params["persona"]);
        let answer = match sample.get("error") {
            Some(error) => {
                let decoded: ErrorBody = serde_json::from_value(error.clone()).unwrap();
                assert_eq!(
                    serde_json::to_value(&decoded).unwrap(),
                    *error,
                    "{name}.json"
                );
                Err(decoded)
            }
            None => Ok(sample["reply"].clone()),
        };
        let route = Arc::new(SampleRoute {
            answer: answer.clone(),
            requests: Default::default(),
        });
        let client = BasalCoreClient::new(Arc::new(SampleDialer(Arc::clone(&route))));
        let captured = LogCapture::default();
        let _subscriber = tracing::subscriber::set_default(captured.clone());

        let result = match sample["method"].as_str().unwrap() {
            "package.register" => register(&client, params, &persona).await.map(|reply| {
                assert_eq!(
                    prefrontal_core_store::flow_install::code_hash(
                        params["script"].as_str().unwrap(),
                        params["manifest"].as_str().unwrap(),
                    ),
                    reply.code_hash,
                    "{name}.json: Basal's code hash must match the hash prefrontal computes"
                );
                let mut expected = pick(
                    &sample["reply"],
                    &[
                        "package",
                        "version",
                        "code_hash",
                        "new",
                        "outcome",
                        "state",
                        "card_id",
                    ],
                );
                expected
                    .as_object_mut()
                    .unwrap()
                    .retain(|_, value| !value.is_null());
                (json!(reply), expected)
            }),
            "flow.instance.ensure" => client
                .instance_ensure_with_persona(
                    &serde_json::from_value(json!({
                        "package": params["package"],
                        "version": params["version"],
                        "agent_id": params["agent_id"],
                        "generation": params["generation"],
                    }))
                    .unwrap(),
                    Some(&persona),
                )
                .await
                .map(|reply| {
                    (
                        json!(reply),
                        pick(
                            &sample["reply"],
                            &["flow_id", "generation", "new", "previous_version"],
                        ),
                    )
                }),
            method => panic!("{name}.json: unexpected method {method}"),
        };

        // Prefrontal sends exactly the sample's params: the persona object and every other
        // field, with nothing added.
        assert_eq!(
            *route.requests.lock().unwrap(),
            vec![json!({"method": sample["method"], "params": params})],
            "{name}.json"
        );

        let persona_logs = || {
            captured
                .entries()
                .into_iter()
                .filter(|(_, line)| line.contains(PERSONA_LOG))
                .map(|(_, line)| line)
                .collect::<Vec<_>>()
        };
        match (expect, result) {
            (Expect::Bound, Ok((reply, sent))) => {
                assert_eq!(reply, sent, "{name}.json");
                assert_eq!(sample["reply"]["persona"]["approved"], true, "{name}.json");
                assert!(
                    persona_logs().is_empty(),
                    "{name}.json: {:?}",
                    persona_logs()
                );
            }
            (Expect::CardRaised(reason), Ok((reply, sent))) => {
                assert_eq!(reply, sent, "{name}.json");
                assert_eq!(sample["reply"]["outcome"], "card_raised", "{name}.json");
                let logs = persona_logs();
                assert_eq!(logs.len(), 1, "{name}.json: {logs:?}");
                assert!(logs[0].contains(reason), "{name}.json: {logs:?}");
            }
            (Expect::Refused(code), Err(BasalCoreError::Refused(error))) => {
                assert_eq!(Err(&error), answer.as_ref(), "{name}.json");
                assert_eq!(error.code, code, "{name}.json");
                // The reconciler treats a refusal that carries a persona outcome as final.
                assert_eq!(
                    persona_refusal(&error),
                    Some(&sample["error"]["detail"]["persona"]),
                    "{name}.json"
                );
                assert_eq!(persona_logs().len(), 1, "{name}.json: {:?}", persona_logs());
                if sample["method"] == "package.register" {
                    // The same bytes and persona are not sent to Basal again, and the
                    // refusal is not logged again.
                    assert!(matches!(
                        register(&client, params, &persona).await,
                        Err(BasalCoreError::Refused(again)) if again == error
                    ));
                    assert_eq!(route.requests.lock().unwrap().len(), 1, "{name}.json");
                    assert_eq!(persona_logs().len(), 1, "{name}.json");
                }
            }
            (expect, result) => panic!("{name}.json: expected {expect:?}, got {result:?}"),
        }
    }
}

async fn register(
    client: &BasalCoreClient,
    params: &Value,
    persona: &FlowPersona,
) -> Result<PackageRegisterReply, BasalCoreError> {
    client
        .package_register_with_persona(
            &PackageRegisterParams {
                script: params["script"].as_str().unwrap().into(),
                manifest: params["manifest"].as_str().unwrap().into(),
            },
            Some(persona),
            crate::clock::now_ms(),
        )
        .await
}

fn builtin_persona(title: Option<&str>) -> FlowPersona {
    FlowPersona {
        id: "alfonso".into(),
        digest: "a".repeat(64),
        source: PERSONA_SOURCE,
        title: title.map(str::to_owned),
    }
}

fn answer_for(method: &str) -> (Value, Value) {
    match method {
        "package.register" => (
            json!({"script": "return 1;", "manifest": "{}"}),
            json!({"package": "persona-sample", "version": 1,
                "code_hash": "f3e0d74dba6069da454bc80043ff9e331c3ce377da381ac074326e6e027ff",
                "new": false}),
        ),
        "flow.instance.ensure" => (
            json!({"package": "persona-sample", "version": 1,
                "agent_id": "agent_00000001", "generation": 1}),
            json!({"flow_id": "flow_00000001", "generation": 1,
                "new": false, "previous_version": null}),
        ),
        method => panic!("unexpected method {method}"),
    }
}

async fn sent_persona(method: &str, persona: &FlowPersona) -> Value {
    let (params, answer) = answer_for(method);
    let route = Arc::new(SampleRoute {
        answer: Ok(answer),
        requests: Default::default(),
    });
    let client = BasalCoreClient::new(Arc::new(SampleDialer(Arc::clone(&route))));
    match method {
        "package.register" => {
            register(&client, &params, persona).await.unwrap();
        }
        "flow.instance.ensure" => {
            client
                .instance_ensure_with_persona(
                    &serde_json::from_value(params.clone()).unwrap(),
                    Some(persona),
                )
                .await
                .unwrap();
        }
        method => panic!("unexpected method {method}"),
    }
    let requests = route.requests.lock().unwrap();
    assert_eq!(requests.len(), 1, "{method}");
    assert_eq!(requests[0]["method"], method, "{method}");
    requests[0]["params"]["persona"].clone()
}

#[tokio::test]
async fn both_calls_carry_the_builtin_title_and_omit_it_when_absent() {
    for method in ["package.register", "flow.instance.ensure"] {
        let sent = sent_persona(method, &builtin_persona(Some("Alfonso"))).await;
        assert_eq!(sent["title"], json!("Alfonso"), "{method}");
        assert_eq!(sent["id"], json!("alfonso"), "{method}");
        assert_eq!(
            sent["source"],
            serde_json::to_value(PERSONA_SOURCE).unwrap(),
            "{method}"
        );
        let sent = sent_persona(method, &builtin_persona(None)).await;
        assert!(
            sent.get("title").is_none(),
            "{method}: untitled persona must omit the field, got {sent}"
        );
        assert_eq!(sent["id"], json!("alfonso"), "{method}");
    }
}

#[test]
fn flow_persona_serializes_title_last_and_omits_it_when_absent() {
    assert_eq!(
        serde_json::to_string(&builtin_persona(Some("Alfonso"))).unwrap(),
        format!(
            "{{\"id\":\"alfonso\",\"digest\":\"{}\",\"source\":{{\"kind\":\"module\",\"module\":\"prefrontal\"}},\"title\":\"Alfonso\"}}",
            "a".repeat(64)
        )
    );
    let untitled = serde_json::to_string(&builtin_persona(None)).unwrap();
    assert!(
        !untitled.contains("title"),
        "untitled persona must omit the field, got {untitled}"
    );
}

#[test]
fn persona_title_keeps_only_what_basal_accepts() {
    assert_eq!(basal_persona_title("Alfonso").as_deref(), Some("Alfonso"));
    let full = "é".repeat(64);
    assert_eq!(basal_persona_title(&full).as_deref(), Some(full.as_str()));
    for invalid in [
        String::new(),
        " Alfonso".into(),
        "Alfonso ".into(),
        "a".repeat(65),
        "é".repeat(65),
        "Al\nfonso".into(),
        "Hidden\u{85}control".into(),
    ] {
        assert_eq!(
            basal_persona_title(&invalid),
            None,
            "display name must be omitted, got {invalid:?}"
        );
    }
}

/// SHA-256 of `package-persona-v1.1/SHA256SUMS`, recorded when the samples were copied.
const V11_SUMS_DIGEST: &str = "f3ce4747cb198d599265b3da184f7494d6ba5417af035f54a403c75fcb7dd48f";

macro_rules! v11_sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../test-vectors/basal-reader-checks/package-persona-v1.1/",
            $name,
            ".json"
        )) as &[u8]
    };
}

fn v11_samples() -> [(&'static str, &'static [u8]); 2] {
    [
        (
            "register-card-approved",
            v11_sample!("register-card-approved"),
        ),
        (
            "register-persona-approved",
            v11_sample!("register-persona-approved"),
        ),
    ]
}

#[test]
fn package_persona_v1_1_samples_match_their_sha256sums() {
    let sums = include_bytes!(
        "../../../../test-vectors/basal-reader-checks/package-persona-v1.1/SHA256SUMS"
    );
    assert_eq!(format!("{:x}", Sha256::digest(sums)), V11_SUMS_DIGEST);
    let sums = std::str::from_utf8(sums).unwrap();
    let listed: Vec<&str> = sums
        .lines()
        .map(|line| line.split_once("  ").unwrap().1)
        .collect();
    assert_eq!(
        listed,
        vec![
            "register-card-approved.json",
            "register-persona-approved.json",
        ],
        "SHA256SUMS must cover exactly the two v1.1 exchanges"
    );
    for (name, bytes) in v11_samples() {
        let line = format!("{:x}  {name}.json", Sha256::digest(bytes));
        assert!(
            sums.lines().any(|listed| listed == line),
            "{name}.json does not match SHA256SUMS"
        );
    }
}

fn persona_object(approved: bool, card: &str, reason: Option<&str>) -> Value {
    json!({"approved": approved, "card": card, "grew": [], "reason": reason})
}

#[test]
fn persona_binding_should_warn_only_for_refusals_and_unapproved_versions() {
    for (name, bytes) in v11_samples() {
        let sample: Value = serde_json::from_slice(bytes).unwrap();
        assert!(
            !persona_binding_should_warn(&Ok(sample["reply"].clone())),
            "{name}.json"
        );
    }

    // Basal can report a card-approved version on `state` and omit `outcome`.
    let card: Value = serde_json::from_slice(v11_sample!("register-card-approved")).unwrap();
    let mut state_only = card["reply"].clone();
    state_only.as_object_mut().unwrap().remove("outcome");
    assert!(state_only.get("outcome").is_none());
    assert_eq!(state_only["state"], "approved");
    assert_eq!(state_only["persona"]["approved"], false);
    assert!(!persona_binding_should_warn(&Ok(state_only)));

    for reason in [
        "approved_by_card",
        "approved_by_import",
        "approved_by_policy",
        "approved_by_unknown",
    ] {
        // An ensure success may carry only the persona reason, with no outcome or state.
        let ensure = json!({
            "flow_id": "persona-sample_d1750bd60dea56e4",
            "generation": 1,
            "new": false,
            "previous_version": null,
            "persona": persona_object(false, "none", Some(reason)),
        });
        assert!(
            !persona_binding_should_warn(&Ok(ensure)),
            "{reason} on an ensure reply"
        );
        // The same reason suppresses the warning even when the other fields still look pending.
        let pending_fields = json!({
            "outcome": "card_raised",
            "state": "pending",
            "persona": persona_object(false, "none", Some(reason)),
        });
        assert!(
            !persona_binding_should_warn(&Ok(pending_fields)),
            "{reason} must not warn"
        );
    }

    let pending_card = json!({
        "outcome": "card_raised",
        "state": "pending",
        "persona": persona_object(false, "filed", Some("bound_template")),
    });
    assert!(persona_binding_should_warn(&Ok(pending_card)));
    assert!(!persona_binding_should_warn(&Ok(json!({
        "outcome": "card_raised",
        "state": "pending",
        "persona": persona_object(true, "none", Some("bound_template")),
    }))));
    assert!(!persona_binding_should_warn(&Ok(
        json!({"outcome": "card_raised", "state": "pending"})
    )));

    let mut refusal = ErrorBody::new("persona_conflict", "binding refused");
    refusal.detail =
        Some(json!({"persona": persona_object(false, "none", Some("approved_by_card"))}));
    assert!(persona_binding_should_warn(&Err(BasalCoreError::Refused(
        refusal
    ))));
    assert!(!persona_binding_should_warn(&Err(BasalCoreError::Refused(
        ErrorBody::new("package_unregistered", "no persona")
    ))));
    assert!(!persona_binding_should_warn(&Err(
        BasalCoreError::RouteLost("route lost".into())
    )));
}

async fn replay_register(
    params: &Value,
    answer: Result<Value, ErrorBody>,
) -> (Result<PackageRegisterReply, BasalCoreError>, Vec<String>) {
    let persona = flow_persona("package-persona-v1.1", &params["persona"]);
    let route = Arc::new(SampleRoute {
        answer,
        requests: Default::default(),
    });
    let client = BasalCoreClient::new(Arc::new(SampleDialer(Arc::clone(&route))));
    let captured = LogCapture::default();
    let _subscriber = tracing::subscriber::set_default(captured.clone());
    let result = register(&client, params, &persona).await;
    assert_eq!(
        *route.requests.lock().unwrap(),
        vec![json!({"method": "package.register", "params": params})],
        "prefrontal must send the sample params"
    );
    let logs = captured
        .entries()
        .into_iter()
        .filter(|(_, line)| line.contains(PERSONA_LOG))
        .map(|(_, line)| line)
        .collect();
    (result, logs)
}

fn register_reply(base: &Value, persona: Value, outcome: Option<&str>, state: &str) -> Value {
    let mut reply = json!({
        "package": base["package"],
        "version": base["version"],
        "code_hash": base["code_hash"],
        "new": base["new"],
        "state": state,
        "persona": persona,
    });
    if let Some(outcome) = outcome {
        reply["outcome"] = json!(outcome);
    }
    reply
}

#[tokio::test]
async fn package_persona_v1_1_approved_replies_do_not_log_and_a_pending_card_does() {
    let mut card_params = None;
    let mut card_reply = None;
    for (name, bytes) in v11_samples() {
        let sample: Value = serde_json::from_slice(bytes).unwrap();
        let (result, logs) = replay_register(&sample["params"], Ok(sample["reply"].clone())).await;
        let reply = result.expect(name);
        assert_eq!(reply.package, sample["reply"]["package"], "{name}.json");
        assert_eq!(
            json!(reply.version),
            sample["reply"]["version"],
            "{name}.json"
        );
        assert!(
            logs.is_empty(),
            "{name}.json must not warn about an approved version: {logs:?}"
        );
        if name == "register-card-approved" {
            card_params = Some(sample["params"].clone());
            card_reply = Some(sample["reply"].clone());
        }
    }
    let params = card_params.unwrap();
    let card_reply = card_reply.unwrap();

    let pending = register_reply(
        &card_reply,
        persona_object(false, "filed", Some("bound_template")),
        Some("card_raised"),
        "pending",
    );
    let (result, logs) = replay_register(&params, Ok(pending)).await;
    result.expect("pending card reply must decode");
    assert_eq!(logs.len(), 1, "a pending card must warn: {logs:?}");
    assert!(
        logs[0].contains("bound_template"),
        "warning must include the persona outcome: {}",
        logs[0]
    );

    // The card-approved sample also carries `outcome: approved`. Drop that field so this is the
    // reply Basal sends when only `state` says the version is approved.
    let mut state_only = card_reply.clone();
    state_only.as_object_mut().unwrap().remove("outcome");
    let (result, logs) = replay_register(&params, Ok(state_only)).await;
    result.expect("state-approved reply must decode");
    assert!(
        logs.is_empty(),
        "state approved, with no outcome, is not a refusal or a deferral: {logs:?}"
    );

    let approved_by_reason = register_reply(
        &card_reply,
        persona_object(false, "none", Some("approved_by_import")),
        Some("card_raised"),
        "pending",
    );
    let (result, logs) = replay_register(&params, Ok(approved_by_reason)).await;
    result.expect("approved_by_import reply must decode");
    assert!(
        logs.is_empty(),
        "a persona reason of approved_by_* means the version is approved: {logs:?}"
    );
}
