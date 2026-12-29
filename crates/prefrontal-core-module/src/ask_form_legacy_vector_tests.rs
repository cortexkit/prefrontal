use super::*;
use prefrontal_core_module::inbox::{
    runner_head::{RunnerHeadAdapter, RunnerHeadSender},
    scheduler::{InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind},
};
use prefrontal_core_store::inbox::{InboxResidence, InboxTarget, RUNNER_HEAD_ADAPTER};
use subc_protocol::ErrorBody;

#[derive(Default)]
pub(crate) struct Runner(std::sync::Mutex<Vec<Value>>);
#[async_trait::async_trait]
impl RunnerHeadSender for Runner {
    async fn send(&self, _: &str, request: Value) -> Result<Value, ErrorBody> {
        self.0.lock().unwrap().push(request);
        Ok(json!({"state":"active","run_id":"legacy-answer"}))
    }
}
struct NoActivity;
impl InboxObserver for NoActivity {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

fn vector_directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/ask-form-v1")
}

/// Pretty-printed JSON with a final newline: the byte form every file in
/// `test-vectors/ask-form-v1/` is stored in.
fn vector_bytes(value: &Value) -> String {
    format!("{}\n", serde_json::to_string_pretty(value).unwrap())
}

#[tokio::test]
async fn ask_form_legacy_single_vectors_are_read_only() {
    assert_legacy_vectors_unchanged(&capture_legacy_vectors().await);
}

const REVISED_LEGACY_FILE: &str = "persist-answer-revised-legacy-conflict.json";

fn revised_legacy_conflict() -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(vector_directory().join(REVISED_LEGACY_FILE)).unwrap(),
    )
    .unwrap()
}

#[test]
fn ask_form_revised_legacy_conflict_is_read_only() {
    let reply = revised_legacy_conflict();
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["code"], "conflict");
    assert_eq!(reply["request"]["requestID"], "ask_form_v1_two_round");
    assert_eq!(reply["request"]["round"], 2);
    assert!(reply["request"]["answeredAt"].is_null());
    assert!(reply["request"]["answer"].is_null());
    assert!(reply.get("delivery").is_none());
}

/// Fields that ask replies gained after the legacy files were frozen. A reader that
/// predates them ignores them. The oracle compares every other byte, so a change to
/// any frozen field still fails.
const FIELDS_ADDED_AFTER_FREEZE: &[&str] = &[
    "askerAgentID",
    "deliver",
    "answerPhotos",
    "reopenable",
    "revision",
];

fn without_later_fields(value: &mut Value) {
    match value {
        Value::Object(object) => {
            for field in FIELDS_ADDED_AFTER_FREEZE {
                object.remove(*field);
            }
            object.values_mut().for_each(without_later_fields);
        }
        Value::Array(items) => items.iter_mut().for_each(without_later_fields),
        _ => {}
    }
}

/// Legacy bytes are an independent pre-form oracle. Nothing writes these
/// files; in particular UPDATE_ASK_FORM_VECTOR never enables writes to them.
fn assert_legacy_vectors_unchanged(vectors: &[(&'static str, String)]) {
    for (name, actual) in vectors {
        let mut value: Value = serde_json::from_str(actual).unwrap();
        without_later_fields(&mut value);
        assert_eq!(
            std::fs::read_to_string(vector_directory().join(name)).unwrap(),
            vector_bytes(&value),
            "legacy ask bytes differ from {name}; legacy vectors must never be regenerated"
        );
    }
}

/// Runs today's single-with-options ask through the real store, dispatch
/// and answered-ask delivery pass, and returns each legacy file name with
/// the bytes current code produces for it.
async fn capture_legacy_vectors() -> Vec<(&'static str, String)> {
    const ASK_ID: &str = "ask_form_legacy_single_v1";
    const SESSION: &str = "ses_ask_form_legacy";
    let scratch = prefrontal_test_support::ScratchDir::new("ask-form-legacy-vector");
    let root = scratch.path().to_path_buf();
    let sqlite_path = root.join("core.db");
    let store: SharedStore = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "ask-form-legacy-vector",
            sqlite_path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    );
    store
        .register_inbox_test_head("legacy-vector-head", "pi", SESSION)
        .unwrap();
    // Seed the silence policy through the store so the operator's local autonomy
    // configuration cannot change these phone-facing legacy bytes.
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": ASK_ID,
        "recipientKind": "user",
        "askerSessionID": SESSION,
        "question": "Which route should I use?",
        "whyItMatters": "The route decides who owns the endpoint.",
        "options": [
            {"label": "Use the admin route"},
            {"label": "Use the project route", "recommended": true}
        ],
        "defaultDecision": "Use the project route",
        "urgency": "normal",
        "blocking": false,
        "silencePolicy": {"mode": "block", "effectiveAutonomy": 0.0},
        "askedAt": 1_000
    }))
    .unwrap();
    store.record(&input).unwrap();
    let get = dispatch::dispatch("ask.get", json!({"requestID": ASK_ID}), &store, None).unwrap();
    assert_eq!(get["answerKind"], "single");
    let pending = dispatch::dispatch("ask.list_pending_for_user", json!({}), &store, None).unwrap();
    assert_eq!(pending.as_array().unwrap().len(), 1);
    let reply = dispatch::dispatch(
        "ask.persist_answer",
        json!({
            "requestID": ASK_ID,
            "answer": "Use the project route",
            "callerOperatorAuthenticated": true,
            "answeredAt": 2_000
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["alreadyAnswered"], false);
    let answered =
        dispatch::dispatch("ask.get", json!({"requestID": ASK_ID}), &store, None).unwrap();

    store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "legacy-vector-head".into(),
                runner_module: "thalamus-harness".into(),
                harness: "pi".into(),
                native_session: SESSION.into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({}),
                plan: json!({}),
                plan_identity: "legacy-answer".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(store
        .mark_runner_head_adopted("legacy-vector-head", "legacy-answer", 1)
        .unwrap());
    let runner = Arc::new(Runner::default());
    let scheduler = InboxScheduler::new(
        store.clone(),
        Arc::new(NoActivity),
        Arc::new(prefrontal_core_module::inbox::family_a::CoreTemplates::new(
            store.clone(),
        )),
        Arc::new(NoFamilyRules),
    )
    .with_adapter(
        TargetKind::Head,
        RUNNER_HEAD_ADAPTER,
        Arc::new(RunnerHeadAdapter::new(store.clone(), runner.clone())),
    );
    store.set_cadence_silence_loops_enabled(2_000).unwrap();
    scheduler.run_pass(2_001).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while runner.0.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the answered user ask must queue an agent notification");
    let deliveries = runner.0.lock().unwrap();
    assert_eq!(deliveries.len(), 1);
    let delivery = deliveries[0]["prompt"].as_str().unwrap();
    // The legacy body bytes remain pinned; only the inbox attribution line
    // is new protocol framing, not part of the sender's answer text.
    let prefix = "<system-reminder>\nInbox wake notice from user via user_answer (user_answer)\n";
    let legacy_answer = format!(
        "<system-reminder>\n{}",
        delivery
            .strip_prefix(prefix)
            .expect("inbox attribution framing")
    );

    let vectors = [
        (
            "legacy-records.json",
            json!({"get": get, "list_pending_for_user": pending, "answered_get": answered}),
        ),
        ("legacy-replies.json", json!({"persist_answer": reply})),
        ("legacy-answer-text.json", json!({"answer": legacy_answer})),
    ];
    vectors
        .into_iter()
        .map(|(name, value)| (name, vector_bytes(&value)))
        .collect()
}

const FORM_SESSION: &str = "ses_ask_form_v1";
const FORM_FILES: [&str; 4] = [
    "records.json",
    "replies.json",
    "answer-text.json",
    "push.json",
];
const LEGACY_FILES: [&str; 3] = [
    "legacy-records.json",
    "legacy-replies.json",
    "legacy-answer-text.json",
];
// The X25519 key pair from RFC 7748 section 6.1, used only to open the
// sealed form pushes this test captures.
const PUSH_PRIVATE_KEY: &str = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
const PUSH_PUBLIC_KEY: &str = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";

fn block_policy() -> Value {
    json!({"mode": "block", "effectiveAutonomy": 0.0})
}

fn veto_policy(wait_until: i64) -> Value {
    json!({"mode": "veto_window", "waitUntil": wait_until, "effectiveAutonomy": 0.6})
}

/// Record a form through the store with a fixed silence policy, so the
/// operator's local autonomy configuration cannot change these bytes.
fn record_form(
    store: &SharedStore,
    id: &str,
    title: &str,
    questions: Value,
    policy: Value,
    asked_at: i64,
) {
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": id,
        "recipientKind": "user",
        "askerSessionID": FORM_SESSION,
        "question": title,
        "whyItMatters": "The release plan sets what ships first.",
        "reversibility": 0.5,
        "urgency": "normal",
        "blocking": false,
        "silencePolicy": policy,
        "askedAt": asked_at
    }))
    .unwrap();
    store
        .record_form_with_attachments_and_artifacts(
            &input,
            &json!(title),
            &questions,
            &[],
            &[],
            ASK_ATTACHMENT_TOTAL_BYTES,
        )
        .unwrap_or_else(|error| panic!("recording {id} failed: {error:?}"));
}

fn get_ask(store: &SharedStore, id: &str) -> Value {
    let ask = dispatch::dispatch("ask.get", json!({"requestID": id}), store, None);
    dispatch::ask::with_fixed_clock(ask.unwrap())
}

fn persist_answers(store: &SharedStore, id: &str, answers: Value, revision: i64, at: i64) -> Value {
    dispatch::dispatch(
        "ask.persist_answer",
        json!({
            "requestID": id,
            "answers": answers,
            "expectedRevision": revision,
            "callerOperatorAuthenticated": true,
            "answeredAt": at
        }),
        store,
        None,
    )
    .unwrap()
}

fn hex_bytes(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
        .collect()
}

struct ReadyPhone;

impl prefrontal_core_module::callosum_consumer::PushTargetsLookup for ReadyPhone {
    fn read(&self) -> prefrontal_core_module::callosum_consumer::PushTargetsLookupFuture<'_> {
        use prefrontal_core_module::callosum_consumer::{
            PushDeviceReadResult, PushDeviceRoute, PushRouteEnvironment, PushTarget,
        };
        Box::pin(async {
            Ok(vec![PushTarget {
                fingerprint: "ask-form-v1-fingerprint".into(),
                name: "ask-form-v1-phone".into(),
                target_x25519_pubkey_hex: "11".repeat(32),
                push: PushDeviceReadResult::Ready {
                    push_seal_pubkey: PUSH_PUBLIC_KEY.into(),
                    routes: vec![PushDeviceRoute {
                        environment: PushRouteEnvironment::Sandbox,
                        platform_token: "ask-form-v1-token".into(),
                    }],
                },
            }])
        })
    }

    fn machine_id(&self) -> Option<String> {
        Some("machine-ask-form-v1".into())
    }
}

/// Keeps every sealed submission so the test can open the exact plaintext
/// the push sender built.
#[derive(Default)]
struct CapturingTransport(
    std::sync::Mutex<Vec<prefrontal_core_module::push_sender::PushSubmission>>,
);

impl prefrontal_core_module::push_sender::PushTransport for CapturingTransport {
    fn submit<'a>(
        &'a self,
        submission: prefrontal_core_module::push_sender::PushSubmission,
    ) -> prefrontal_core_module::push_sender::PushFuture<'a, Value> {
        self.0.lock().unwrap().push(submission);
        Box::pin(async { json!({"ok": true}) })
    }
}

struct FormPushVault;

impl prefrontal_core_module::push_auth::SenderKeyVault for FormPushVault {
    fn public_key<'a>(
        &'a self,
        _record_id: &'a str,
    ) -> prefrontal_core_module::push_sender::PushFuture<
        'a,
        Result<cortexkit_claustrum_client::CredentialPublicKey, String>,
    > {
        Box::pin(async {
            Ok(cortexkit_claustrum_client::CredentialPublicKey {
                algorithm: cortexkit_claustrum_client::PublicKeyAlgorithm::X25519,
                key_id: push_sender_key_id(),
                public_key_hex: PUSH_PUBLIC_KEY.into(),
            })
        })
    }

    fn seal<'a>(
        &'a self,
        request: cortexkit_claustrum_client::SealRequest<'a>,
    ) -> prefrontal_core_module::push_sender::PushFuture<
        'a,
        Result<
            cortexkit_claustrum_client::CredentialSeal,
            cortexkit_claustrum_client::CredentialResolverError,
        >,
    > {
        Box::pin(async move {
            let envelope = cortexkit_push_seal::seal_auth(
                &hex_bytes(PUSH_PRIVATE_KEY),
                &hex_bytes(PUSH_PUBLIC_KEY),
                request.recipient_public_key,
                request.plaintext,
            )
            .unwrap();
            Ok(cortexkit_claustrum_client::CredentialSeal {
                key_id: push_sender_key_id(),
                enc: envelope[9..41].to_vec(),
                ciphertext: envelope[41..].to_vec(),
            })
        })
    }
}

fn push_sender_key_id() -> String {
    cortexkit_push_seal::sender_key_id(&hex_bytes(PUSH_PUBLIC_KEY))
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Push one form through the manager's real delivery path and return the
/// opened plaintext: the exact sealed string and its decoded object.
async fn capture_form_push(
    manager: &ManagerRuntime,
    transport: &CapturingTransport,
    store: &SharedStore,
    id: &str,
) -> Value {
    let ask = store.get(id).unwrap().unwrap();
    let projection = store.ask_wire_projection(&ask).unwrap();
    let event_at = if projection["round"].as_i64().unwrap_or(1) > 1 {
        projection["updatedAtMs"].as_i64().unwrap()
    } else {
        ask.asked_at
    };
    manager
        .push_ask(
            &ask,
            prefrontal_core_module::push_sender::PushKind::Delivery,
            event_at,
            event_at,
        )
        .await;
    let submission = transport
        .0
        .lock()
        .unwrap()
        .pop()
        .expect("a ready phone must receive the form delivery push");
    let wire = String::from_utf8(
        cortexkit_push_seal::open_auth(
            &hex_bytes(PUSH_PRIVATE_KEY),
            &hex_bytes(PUSH_PUBLIC_KEY),
            &submission.sealed_payload,
        )
        .unwrap(),
    )
    .unwrap();
    assert!(
        wire.len() < 2_048,
        "{id} push exceeds the sealed cap: {wire}"
    );
    let plaintext: Value = serde_json::from_str(&wire).unwrap();
    json!({"plaintext": plaintext, "wire": wire})
}

/// `<sha256>  <name>` lines for every legacy and form vector, sorted by
/// name, in the format `shasum -a 256 -c SHA256SUMS` reads. The digests are
/// taken from the files on disk.
fn expected_sha256sums() -> String {
    use sha2::{Digest, Sha256};
    let mut names = LEGACY_FILES
        .iter()
        .chain(FORM_FILES.iter())
        .copied()
        .chain(std::iter::once(REVISED_LEGACY_FILE))
        .collect::<Vec<_>>();
    names.sort_unstable();
    names
        .into_iter()
        .map(|name| {
            let bytes = std::fs::read(vector_directory().join(name)).unwrap();
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect()
}

/// Producer for the `ask-form-v1` form files. Every record, reply, answer
/// block and push comes from real store, dispatch and push code with fixed
/// ids and timestamps; only the unknown-kind definition is written through
/// the store's test helper, because today's validator refuses that kind.
/// `UPDATE_ASK_FORM_VECTOR=1` rewrites the four form files and SHA256SUMS,
/// but only after the legacy bytes still match, so a changed legacy result
/// fails here before anything is written.
#[tokio::test]
async fn ask_form_v1_form_vectors_are_produced_from_real_code() {
    assert_legacy_vectors_unchanged(&capture_legacy_vectors().await);

    let scratch = prefrontal_test_support::ScratchDir::new("ask-form-v1-vector");
    let root = scratch.path().to_path_buf();
    let sqlite_path = root.join("core.db");
    let store: SharedStore = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "ask-form-v1-vector",
            sqlite_path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    );

    let mut manager = ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        root.join("subc.json"),
        sqlite_path,
        root.clone(),
    );
    let transport = Arc::new(CapturingTransport::default());
    manager
        .push_auth()
        .replace_vault_for_test(Arc::new(FormPushVault));
    manager
        .push_auth()
        .serve_phone_op(
            prefrontal_core_module::push_auth::OP_SENDER_KEY_ACK,
            &json!({"keyIds": [push_sender_key_id()]}),
            Some("ask-form-v1-fingerprint"),
            1,
        )
        .await
        .unwrap();
    manager.configure_push_sender_transport_for_test(Arc::new(ReadyPhone), transport.clone());

    // An open form using every question kind, with and without a subtitle.
    // Its silence policy is a veto window (it resolves to the recommended
    // answers at waitUntil unless the person answers first), so the
    // delivery push captured below carries that time as deadlineAtMs.
    record_form(
        &store,
        "ask_form_v1_kinds",
        "Plan the release",
        json!([
            {"id": "route", "kind": "single", "title": "Choose the endpoint route",
             "subtitle": "The route decides who owns the endpoint.",
             "options": [
                {"id": "admin", "label": "Use the admin route"},
                {"id": "project", "label": "Use the project route",
                 "detail": "Keeps the change inside the project scope."}
             ],
             "recommended": "project"},
            {"id": "platforms", "kind": "multi", "title": "Pick the platforms to ship",
             "options": [
                {"id": "ios", "label": "Ship on iOS"},
                {"id": "mac", "label": "Ship on Mac"},
                {"id": "web", "label": "Ship on the web"}
             ],
             "recommended": ["ios", "mac"]},
            {"id": "codename", "kind": "text", "title": "Name the release",
             "recommended": "Harbor"},
            {"id": "notes", "kind": "long_text", "title": "Write the tester notes",
             "subtitle": "Testers read these before they start.", "recommended": ""},
            {"id": "retry_window", "kind": "number", "title": "Set the retry window",
             "min": 5, "max": 60, "integer": true, "step": 5, "unit": "minutes",
             "recommended": 15},
            {"id": "rollout", "kind": "number", "title": "Set the first rollout share",
             "min": 0, "max": 1, "step": 0.25, "recommended": 0.5}
        ]),
        veto_policy(601_000),
        1_000,
    );
    let kinds = get_ask(&store, "ask_form_v1_kinds");
    let pending = dispatch::dispatch("ask.list_pending_for_user", json!({}), &store, None).unwrap();
    let pending = json!([dispatch::ask::with_fixed_clock(pending[0].clone())]);
    assert_eq!(pending, json!([kinds.clone()]));

    // An answered form with mixed sources: a multiline option label and a
    // multiline text value chosen by the person, an empty multi choice, and
    // one question left to its recommended value.
    record_form(
        &store,
        "ask_form_v1_answered",
        "Confirm the release plan",
        json!([
            {"id": "route", "kind": "single", "title": "Choose the endpoint route",
             "options": [
                {"id": "admin", "label": "Use the admin route"},
                {"id": "split", "label": "Split the route\nbetween two owners"}
             ],
             "recommended": "admin"},
            {"id": "codename", "kind": "text", "title": "Name the release",
             "recommended": "Harbor"},
            {"id": "platforms", "kind": "multi", "title": "Pick the platforms to ship",
             "options": [
                {"id": "ios", "label": "Ship on iOS"},
                {"id": "mac", "label": "Ship on Mac"}
             ],
             "recommended": ["ios"]},
            {"id": "retry_window", "kind": "number", "title": "Set the retry window",
             "min": 5, "max": 60, "step": 5, "unit": "minutes", "recommended": 15}
        ]),
        block_policy(),
        2_000,
    );
    let invalid_answers = persist_answers(
        &store,
        "ask_form_v1_answered",
        json!({"retry_window": 17, "route": "nowhere", "ghost": 1}),
        1,
        2_500,
    );
    assert_eq!(
        invalid_answers["code"], "invalid_answers",
        "{invalid_answers}"
    );
    let persisted = persist_answers(
        &store,
        "ask_form_v1_answered",
        json!({"route": "split", "codename": "Harbor\nsecond line", "platforms": []}),
        1,
        3_000,
    );
    assert_eq!(persisted["ok"], true, "{persisted}");
    assert_eq!(persisted["alreadyAnswered"], false, "{persisted}");
    let conflict = persist_answers(
        &store,
        "ask_form_v1_answered",
        json!({"route": "admin"}),
        1,
        3_500,
    );
    assert_eq!(conflict["code"], "conflict", "{conflict}");
    let answered = get_ask(&store, "ask_form_v1_answered");

    // A form resolved on silence when its veto window elapsed.
    record_form(
        &store,
        "ask_form_v1_silence",
        "Pick the rollout defaults",
        json!([
            {"id": "route", "kind": "single", "title": "Choose the endpoint route",
             "options": [
                {"id": "admin", "label": "Use the admin route"},
                {"id": "project", "label": "Use the project route"}
             ],
             "recommended": "project"},
            {"id": "retry_window", "kind": "number", "title": "Set the retry window",
             "min": 5, "max": 60, "step": 5, "unit": "minutes", "recommended": 15}
        ]),
        veto_policy(64_000),
        4_000,
    );
    assert!(store
        .mark_auto_proceeded_at_revision("ask_form_v1_silence", 64_000, Some(1))
        .unwrap()
        .is_some());
    let silence = get_ask(&store, "ask_form_v1_silence");

    // A two-round form: round 1 answered, a follow-up round opened, then
    // the round-2 submit that also revises one round-1 answer.
    record_form(
        &store,
        "ask_form_v1_two_round",
        "Schedule the launch",
        json!([
            {"id": "codename", "kind": "text", "title": "Name the release",
             "recommended": "Harbor"},
            {"id": "route", "kind": "single", "title": "Choose the endpoint route",
             "options": [
                {"id": "admin", "label": "Use the admin route"},
                {"id": "project", "label": "Use the project route"}
             ],
             "recommended": "project"}
        ]),
        block_policy(),
        5_000,
    );
    let round_one = persist_answers(
        &store,
        "ask_form_v1_two_round",
        json!({"codename": "Lighthouse"}),
        1,
        6_000,
    );
    assert_eq!(round_one["ok"], true, "{round_one}");
    let round_one_revision = round_one["request"]["revision"].as_i64().unwrap();
    let input_policy: prefrontal_core::ask::types::AskSilencePolicy =
        serde_json::from_value(block_policy()).unwrap();
    store
        .follow_up_user_ask_form(
            "ask_form_v1_two_round",
            FORM_SESSION,
            &json!([
                {"id": "launch_day", "kind": "single", "title": "Pick the launch day",
                 "options": [
                    {"id": "monday", "label": "Launch on Monday"},
                    {"id": "friday", "label": "Launch on Friday"}
                 ],
                 "recommended": "monday"},
                {"id": "beta_seats", "kind": "number", "title": "Set the beta seat count",
                 "min": 10, "max": 500, "integer": true, "recommended": 100}
            ]),
            Some(round_one_revision),
            Some(input_policy),
            7_000,
        )
        .unwrap_or_else(|error| panic!("follow-up failed: {error:?}"));
    let two_round_open = get_ask(&store, "ask_form_v1_two_round");
    assert_eq!(two_round_open["round"], 2, "{two_round_open}");
    let revised = persist_answers(
        &store,
        "ask_form_v1_two_round",
        json!({"codename": "Lighthouse"}),
        round_one_revision,
        7_500,
    );
    assert_eq!(revised["code"], "ask_revised", "{revised}");
    assert!(revised["request"]["answeredAt"].is_null(), "{revised}");
    assert_eq!(revised["request"], two_round_open);
    let mut legacy_revised = revised_legacy_conflict();
    legacy_revised["code"] = json!("ask_revised");
    assert_eq!(revised, legacy_revised);
    // Deliver the follow-up while it is open. A settled ask no longer
    // sends a delivery push, even when the event time predates settlement.
    let round_push = capture_form_push(&manager, &transport, &store, "ask_form_v1_two_round").await;
    assert_eq!(round_push["plaintext"]["round"], 2);
    assert_eq!(round_push["plaintext"]["questionCount"], 2);
    let round_two = persist_answers(
        &store,
        "ask_form_v1_two_round",
        json!({"launch_day": "friday", "route": "admin"}),
        two_round_open["revision"].as_i64().unwrap(),
        8_000,
    );
    assert_eq!(round_two["ok"], true, "{round_two}");
    let two_round_answered = get_ask(&store, "ask_form_v1_two_round");

    // A question kind from a newer client. Today's validator refuses it, so
    // the definition is inserted through the store's test helper.
    record_form(
        &store,
        "ask_form_v1_unknown_kind",
        "Style the release card",
        json!([{"id": "note", "kind": "text", "title": "Add a note", "recommended": ""}]),
        block_policy(),
        9_000,
    );
    store
        .set_ask_form_for_tests(
            "ask_form_v1_unknown_kind",
            &prefrontal_core::ask::form::AskForm {
                title: "Style the release card".into(),
                revision: 1,
                round: 1,
                rounds: vec![prefrontal_core::ask::form::FormRound {
                    round: 1,
                    answers: None,
                    questions: vec![
                        prefrontal_core::ask::form::FormQuestion(json!({
                            "id": "shade", "kind": "color", "title": "Pick the card colour",
                            "recommended": {"hex": "#336699"}
                        })),
                        prefrontal_core::ask::form::FormQuestion(json!({
                            "id": "note", "kind": "text", "title": "Add a note",
                            "recommended": ""
                        })),
                    ],
                }],
            },
        )
        .unwrap();
    let unknown_kind_open = get_ask(&store, "ask_form_v1_unknown_kind");
    let unknown_kind_sent = persist_answers(
        &store,
        "ask_form_v1_unknown_kind",
        json!({"shade": "#000000"}),
        1,
        9_500,
    );
    assert_eq!(
        unknown_kind_sent["errors"],
        json!([{"question_id": "shade", "reason": "wrong_type"}])
    );
    let unknown_kind_answer = persist_answers(
        &store,
        "ask_form_v1_unknown_kind",
        json!({"note": "Keep it calm"}),
        1,
        10_000,
    );
    assert_eq!(unknown_kind_answer["ok"], true, "{unknown_kind_answer}");
    let unknown_kind_answered = get_ask(&store, "ask_form_v1_unknown_kind");

    // A title longer than the push keeps: 32 ASCII scalars plus 140
    // four-byte scalars, 172 in all.
    let long_title = format!(
        "Approve the staged rollout plan {}",
        "\u{1D11E}".repeat(140)
    );
    record_form(
        &store,
        "ask_form_v1_long_title",
        &long_title,
        json!([{"id": "note", "kind": "text", "title": "Add a note", "recommended": ""}]),
        block_policy(),
        11_000,
    );

    // The `ask.record` refusal a direct caller gets for an invalid form.
    let invalid_form = dispatch::dispatch(
        "ask.record",
        json!({
            "requestID": "ask_form_v1_invalid",
            "recipientKind": "user",
            "askerSessionID": FORM_SESSION,
            "title": "Plan the release",
            "questions": [
                {"kind": "text", "title": "Name the release", "recommended": ""},
                {"id": "route", "kind": "single", "title": "Choose the endpoint route",
                 "options": [{"id": "admin", "label": "Use the admin route"}],
                 "recommended": "project"},
                {"id": "retry_window", "kind": "number", "title": "Set the retry window",
                 "min": 60, "max": 5, "unit": "minutes", "recommended": 15},
                {"id": "route", "kind": "color", "title": "Pick the card colour",
                 "recommended": "blue"}
            ]
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(invalid_form["code"], "invalid_form", "{invalid_form}");
    assert!(get_ask(&store, "ask_form_v1_invalid").is_null());

    let delivery_push = capture_form_push(&manager, &transport, &store, "ask_form_v1_kinds").await;
    assert_eq!(delivery_push["plaintext"]["deadlineAtMs"], 601_000);
    let long_title_push =
        capture_form_push(&manager, &transport, &store, "ask_form_v1_long_title").await;
    let pushed_title = long_title_push["plaintext"]["title"].as_str().unwrap();
    assert_eq!(pushed_title.chars().count(), 150);
    assert!(pushed_title.ends_with('…'), "{pushed_title}");
    let blocks = json!({
        "answered": answered["answer"],
        "silence": silence["answer"],
        "two_round": two_round_answered["answer"],
        "unknown_kind": unknown_kind_answered["answer"],
    });
    let answered_block = blocks["answered"].as_str().unwrap();
    assert!(
        answered_block.contains("Split the route\n    between two owners (answered)"),
        "{answered_block}"
    );
    assert!(
        answered_block.contains("Harbor\n    second line (answered)"),
        "{answered_block}"
    );
    assert!(
        blocks["unknown_kind"]
            .as_str()
            .unwrap()
            .contains("{\"hex\":\"#336699\"} (recommended default)"),
        "{blocks}"
    );

    let vectors = [
        (
            "records.json",
            json!({
                "kinds_get": kinds,
                "list_pending_for_user": pending,
                "answered_get": answered,
                "silence_resolved_get": silence,
                "two_round_open_get": two_round_open,
                "two_round_answered_get": two_round_answered,
                "unknown_kind_get": unknown_kind_open,
                "unknown_kind_answered_get": unknown_kind_answered,
            }),
        ),
        (
            "replies.json",
            json!({
                "record_invalid_form": invalid_form,
                "persist_answer_success": persisted,
                "persist_answer_conflict": conflict,
                "persist_answer_revised": revised,
                "persist_answer_invalid_answers": invalid_answers,
                "persist_answer_unknown_kind_sent": unknown_kind_sent,
            }),
        ),
        ("answer-text.json", blocks),
        (
            "push.json",
            json!({"delivery": delivery_push, "long_title_delivery": long_title_push, "round_delivery": round_push}),
        ),
    ];
    assert_eq!(
        vectors.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        FORM_FILES
    );
    let directory = vector_directory();
    let regenerate = std::env::var_os("UPDATE_ASK_FORM_VECTOR").is_some();
    for (name, value) in &vectors {
        let actual = vector_bytes(value);
        if regenerate {
            std::fs::write(directory.join(name), &actual).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(directory.join(name)).unwrap(),
            actual,
            "form ask bytes differ from {name}; regenerate with UPDATE_ASK_FORM_VECTOR=1"
        );
    }
    let sums = directory.join("SHA256SUMS");
    if regenerate {
        std::fs::write(&sums, expected_sha256sums()).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(&sums).unwrap(),
        expected_sha256sums(),
        "SHA256SUMS must list every legacy and form file with its current digest"
    );
}
