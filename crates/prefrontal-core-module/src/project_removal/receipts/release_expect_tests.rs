use std::{future::Future, pin::Pin, sync::Mutex};

use cortexkit_role_llm_runner::session_retention::ReleaseState;
use prefrontal_base::{
    llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport, THALAMUS_MODULE_ID},
    test_support::runner::consumer_with_raw_call_transport,
};
use sha2::{Digest, Sha256};
use subc_client_rs::CallOptions;
use subc_protocol::{BindIdentity, RouteTarget};

use super::super::tests::{add_mason, add_quick_on, COMPUTER, NOW, PROJECT};
use super::*;
use crate::bind_identity_tests::initialized_handler_at;

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-reader-checks/release-expect-v1"
);
const OPENCODE: &str = "opencode2";
const CLAUDE: &str = "claude-code";

#[derive(Clone, Deserialize)]
struct Pair {
    request: Value,
    response: Value,
}

impl Pair {
    fn with_answer(method: &str, answer: Value) -> Self {
        Self {
            request: json!({"method": method, "params": {}}),
            response: json!({"answer": answer}),
        }
    }

    fn reply(&self) -> Result<Vec<u8>, CallError> {
        if let Some(refusal) = self.response.get("refusal") {
            return Err(CallError::Module(
                serde_json::from_value(refusal.clone()).unwrap(),
            ));
        }
        Ok(serde_json::to_vec(&json!({"result": self.response["answer"]})).unwrap())
    }
}

fn samples() -> BTreeMap<String, Pair> {
    let sums = std::fs::read(Path::new(ROOT).join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "32d12d0f9936b247842e7f4c9d60accbcb0f64af69cd14371b66b0f640d51bc2"
    );
    let pairs: BTreeMap<_, _> = std::str::from_utf8(&sums)
        .unwrap()
        .lines()
        .map(|line| {
            let (digest, name) = line.split_once("  ./").unwrap();
            let bytes = std::fs::read(Path::new(ROOT).join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
            let pair = serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
            (name.strip_suffix(".json").unwrap().to_owned(), pair)
        })
        .collect();
    assert_eq!(pairs.len(), 46);
    pairs
}

struct Replay {
    harness: String,
    // A description is harness-wide. Heads/releases are keyed by bound session.
    scripts: BTreeMap<(String, String), (String, Pair)>,
    seen: Mutex<Vec<String>>,
}

impl Replay {
    fn start(
        harness: &str,
        script: impl IntoIterator<Item = (String, String, Pair)>,
    ) -> (Arc<LlmRunnerConsumer>, Arc<Self>) {
        let transport = Arc::new(Self {
            harness: harness.into(),
            scripts: script
                .into_iter()
                .map(|(session, case, pair)| {
                    let method = pair.request["method"].as_str().unwrap().to_owned();
                    ((session, method), (case, pair))
                })
                .collect(),
            seen: Mutex::default(),
        });
        let runner = Arc::new(
            consumer_with_raw_call_transport(transport.clone()).with_worker_placement_for_test(
                WorkerPlacement::new(THALAMUS_MODULE_ID, Some(harness)),
            ),
        );
        (runner, transport)
    }
}

impl RawCallTransport for Replay {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            assert_eq!(
                target,
                RouteTarget::ManagementSurface {
                    module_id: THALAMUS_MODULE_ID.into()
                }
            );
            assert_eq!(identity.harness, self.harness);
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            let session = if method == "role.describe" {
                String::new()
            } else {
                identity.session
            };
            let (name, pair) = self
                .scripts
                .get(&(session.clone(), method.into()))
                .unwrap_or_else(|| {
                    panic!("unexpected {} call for {session}: {request}", self.harness)
                });
            assert_eq!(request, pair.request, "{name}.json:2");
            self.seen.lock().unwrap().push(name.clone());
            pair.reply()
        })
    }
}

fn fixture_harness(name: &str) -> &str {
    ["antigravity", CLAUDE, "pi"]
        .into_iter()
        .find(|harness| name.starts_with(&format!("{harness}-")))
        .unwrap_or(OPENCODE)
}

#[tokio::test]
async fn thalamus_release_expect_wire_readers_replay_all_pairs() {
    let root = Path::new("/example");
    let session = "alfonso:bg_release_example";
    let mut counts = [0; 3];
    for (name, pair) in samples() {
        let method = pair.request["method"].as_str().unwrap();
        let harness = fixture_harness(&name);
        let bound = if method == "role.describe" {
            ""
        } else {
            session
        };
        let (runner, replay) = Replay::start(harness, [(bound.into(), name.clone(), pair.clone())]);
        let answer = &pair.response["answer"];
        let at = format!("{name}.json:6");
        match method {
            "role.describe" => {
                counts[0] += 1;
                let description = runner
                    .role_description_fresh(runner.connection_epoch())
                    .await
                    .unwrap_or_else(|e| panic!("{at}: {e}"));
                assert_eq!(&*description, answer, "{at}");
                assert_eq!(
                    release_expect_declared(&description),
                    matches!(
                        name.as_str(),
                        "opencode2-on-describe" | "claude-code-on-describe"
                    ),
                    "{at}"
                );
            }
            "session.head" => {
                counts[1] += 1;
                let head = runner
                    .session_head(root, session)
                    .await
                    .unwrap_or_else(|e| panic!("{at}: {e}"));
                assert_eq!(&head, answer, "{at}");
                let revision = Revision::idle_head(head);
                assert_eq!(
                    revision.map(|rev| rev.last_ordinal),
                    match name.as_str() {
                        "on-idle-head" | "on-before-racing-send" => Some(2),
                        "on-after-racing-send" | "on-empty-head" => None,
                        _ => panic!("unrecognized head: {at}"),
                    },
                    "{at}"
                );
            }
            "session.release" => {
                counts[2] += 1;
                // Requests without `expect` are reader controls, never a project-removal fallback.
                let result = if let Some(expect) = pair.request["params"].get("expect") {
                    runner
                        .release_session_expecting(root, session, expect.clone())
                        .await
                } else {
                    runner.release_session(root, session).await
                };
                if let Some(refusal) = pair.response.get("refusal") {
                    let error = result.expect_err(&at);
                    let LlmRunnerConsumerError::Module {
                        method,
                        code,
                        message,
                        detail,
                        ..
                    } = error
                    else {
                        panic!("{at}: expected module refusal, got {error:?}");
                    };
                    assert_eq!(method, "session.release", "{at}");
                    assert_eq!(code, refusal["code"], "{at}");
                    assert_eq!(message, refusal["message"], "{at}");
                    assert_eq!(detail.as_ref(), refusal.get("detail"), "{at}");
                    let expected = match code.as_str() {
                        "revision_changed" | "run_active" | "invalid_params" => Release::Changed,
                        "scope_owner_mismatch" => Release::Failed,
                        _ => panic!("{at}: unexpected refusal code {code}"),
                    };
                    assert_eq!(Release::refused(&code), expected, "{at}");
                    if let Some(head) = refusal.pointer("/detail/head") {
                        assert_eq!(
                            decode_head_reply(head.clone()).unwrap_or_else(|e| panic!("{at}: {e}")),
                            *head,
                            "{at}"
                        );
                    }
                } else {
                    let state = match answer["state"].as_str().unwrap() {
                        "absent" => ReleaseState::Absent,
                        "deleted" => ReleaseState::Deleted,
                        "pending" => ReleaseState::Pending,
                        _ => panic!("{at}: unexpected release state"),
                    };
                    let result = result.unwrap_or_else(|e| panic!("{at}: {e}"));
                    assert_eq!(result, state, "{at}");
                    let expected_release = if answer["state"] == "absent" {
                        Release::Absent
                    } else {
                        Release::Released
                    };
                    assert_eq!(Release::from(result), expected_release, "{at}");
                    assert_eq!(
                        Release::quick_answer(&json!({"result":answer})),
                        expected_release,
                        "{at}"
                    );
                }
            }
            _ => panic!("{at}: unexpected method {method}"),
        }
        assert_eq!(*replay.seen.lock().unwrap(), [name]);
    }
    assert_eq!(counts, [8, 4, 34]);
}

struct Harnesses(BTreeMap<&'static str, Arc<LlmRunnerConsumer>>);

#[subc_client_rs::async_trait]
impl ReviewPort for Harnesses {
    fn now_ms(&self) -> i64 {
        NOW
    }

    async fn worker_erase_supported(&self) -> bool {
        true
    }

    async fn description(&self, candidate: &Candidate) -> Option<Value> {
        let runner = &self.0[candidate.chat.harness.as_str()];
        runner
            .role_description(runner.connection_epoch())
            .await
            .as_deref()
            .cloned()
    }

    async fn head(&self, candidate: &Candidate) -> Option<Value> {
        let runner = &self.0[candidate.chat.harness.as_str()];
        runner
            .session_head(Path::new("/example"), &candidate.chat.session_id)
            .await
            .ok()
    }
}

fn receipt(digest: &Value, selected: &[&str]) -> Receipt {
    serde_json::from_value(json!({
        "removal_id": "31".repeat(16), "project_id": PROJECT,
        "owners": [{"module": MODULE, "computer": COMPUTER, "scope": SCOPE,
                    "review_digest": digest, "selected": selected}]
    }))
    .unwrap()
}

#[tokio::test]
async fn thalamus_release_expect_review_and_receipt_keep_unsupported_harnesses() {
    let pairs = samples();
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let mut harnesses = BTreeMap::new();
    let mut replays = Vec::new();
    for (harness, supported) in [
        (OPENCODE, true),
        (CLAUDE, true),
        ("pi", false),
        ("antigravity", false),
    ] {
        let worker = format!("bg_{harness}");
        let quick = format!("quick-{harness}");
        let describe = format!("{harness}-on-describe");
        add_mason(
            &state,
            &worker,
            "completed",
            true,
            json!({"module":THALAMUS_MODULE_ID,"harness":harness}),
        );
        add_quick_on(&state, &quick, THALAMUS_MODULE_ID, harness);
        let mut script = vec![(String::new(), describe.clone(), pairs[&describe].clone())];
        // A held harness should only receive a role description request.
        if supported {
            for session in [worker, quick] {
                script.push((
                    format!("alfonso:{session}"),
                    "on-idle-head".into(),
                    pairs["on-idle-head"].clone(),
                ));
            }
        }
        let (consumer, replay) = Replay::start(harness, script);
        harnesses.insert(harness, consumer);
        replays.push((replay, describe, supported));
    }

    let reviewed = review(
        &state,
        &Harnesses(harnesses),
        json!({"project_id": PROJECT}),
    )
    .await
    .unwrap();
    assert_eq!(
        reviewed["held"],
        json!({"quick_sessions":2,"worker_chats":2})
    );
    let receipt = receipt(
        &reviewed["review_digest"],
        &["quick_sessions", "worker_chats"],
    );
    let planned = plan(&state.store, &receipt, COMPUTER, NOW).unwrap();
    let plan: Value = serde_json::from_str(&planned.json()).unwrap();
    for group in plan["groups"].as_array().unwrap() {
        let chats = group["chats"].as_array().unwrap();
        assert_eq!(chats.len(), 2, "{group}");
        assert_eq!(
            chats
                .iter()
                .map(|chat| chat["chat"]["harness"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [CLAUDE, OPENCODE]
        );
        assert!(chats.iter().all(|chat| chat["state"] == "pending"));
    }
    assert_eq!(planned.groups.len(), 2);
    for (replay, describe, supported) in replays {
        let seen = replay.seen.lock().unwrap();
        let expected = if supported {
            vec![describe, "on-idle-head".into(), "on-idle-head".into()]
        } else {
            vec![describe]
        };
        assert_eq!(*seen, expected, "{}", replay.harness);
    }
}

struct WorkerQueue {
    live: LiveRemoval,
    digest: Value,
    erased: Mutex<Vec<String>>,
}

#[subc_client_rs::async_trait]
impl ReviewPort for WorkerQueue {
    fn now_ms(&self) -> i64 {
        NOW
    }

    async fn worker_erase_supported(&self) -> bool {
        true
    }

    async fn description(&self, candidate: &Candidate) -> Option<Value> {
        LiveReview(&self.live.manager).description(candidate).await
    }

    async fn head(&self, candidate: &Candidate) -> Option<Value> {
        LiveReview(&self.live.manager).head(candidate).await
    }
}

#[subc_client_rs::async_trait]
impl RemovalPort for WorkerQueue {
    fn now_ms(&self) -> i64 {
        NOW
    }

    async fn receipts(&self) -> Result<Vec<Receipt>, ErrorBody> {
        Ok(vec![receipt(&self.digest, &["worker_chats"])])
    }

    async fn worker_erase_supported(&self) -> bool {
        true
    }

    async fn release_quick(&self, _: &StoredSession, _: &Revision) -> Release {
        panic!("this receipt only selects workers")
    }

    async fn release_worker(&self, chat: &ChatRef, workdir: &str, expect: &Revision) -> Release {
        self.live.release_worker(chat, workdir, expect).await
    }

    async fn erase_worker(&self, chat: &ChatRef) -> Result<(), ErrorBody> {
        self.erased.lock().unwrap().push(chat.session_id.clone());
        Ok(())
    }

    fn cleanup_quick(&self, _: String) {
        panic!("this receipt only selects workers")
    }
}

#[tokio::test]
async fn thalamus_release_expect_receipt_queue_keeps_changed_or_busy_chats() {
    let pairs = samples();
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let mut script = vec![(
        String::new(),
        "opencode2-on-describe".into(),
        pairs["opencode2-on-describe"].clone(),
    )];
    let mut expected = BTreeMap::new();
    let mut release_calls = Vec::new();
    for (index, (name, head, outcome)) in [
        (
            "on-exact-idle-deleted",
            Some("on-idle-head"),
            ChatState::Deleted,
        ),
        (
            "on-raced-revision-changed",
            Some("on-before-racing-send"),
            ChatState::KeptChanged,
        ),
        ("on-ordinal-on-empty", None, ChatState::KeptChanged),
        ("on-run-active", None, ChatState::KeptChanged),
        ("on-run-paused", None, ChatState::KeptChanged),
        ("on-run-queued", None, ChatState::KeptChanged),
        (
            "on-selected-steer-pending-after-run-end",
            None,
            ChatState::KeptChanged,
        ),
        ("on-stale-history_version", None, ChatState::KeptChanged),
        ("on-stale-incarnation", None, ChatState::KeptChanged),
    ]
    .into_iter()
    .enumerate()
    {
        let worker = format!("bg_release_{index}");
        let session = format!("alfonso:{worker}");
        add_mason(
            &state,
            &worker,
            "completed",
            true,
            json!({"module":THALAMUS_MODULE_ID,"harness":OPENCODE}),
        );
        let pair = &pairs[name];
        // Where no earlier head was captured, construct the reviewed idle
        // head from the request's revision so the queue sends that exact request.
        let (head_label, h) = head.map_or_else(
            || {
                (
                    format!("review before {name}"),
                    Pair::with_answer("session.head", pair.request["params"]["expect"].clone()),
                )
            },
            |h| (h.into(), pairs[h].clone()),
        );
        script.push((session.clone(), head_label, h));
        script.push((session.clone(), name.into(), pair.clone()));
        expected.insert(session, outcome);
        release_calls.push(name.to_owned());
    }
    for (worker, head) in [
        ("bg_empty", "on-empty-head"),
        ("bg_already_running", "on-after-racing-send"),
    ] {
        add_mason(
            &state,
            worker,
            "completed",
            true,
            json!({"module":THALAMUS_MODULE_ID,"harness":OPENCODE}),
        );
        script.push((
            format!("alfonso:{worker}"),
            head.into(),
            pairs[head].clone(),
        ));
    }

    let (runner, replay) = Replay::start(OPENCODE, script);
    state.manager.work.set_llm_runner_consumer_for_test(runner);
    let quick = quick_sessions::service(&state).clone();
    let mut queue = WorkerQueue {
        live: LiveRemoval {
            manager: state.manager.clone(),
            quick: quick.clone(),
            entorhinal: SubcSessionService {
                catalog_consumer: state.manager.catalog_consumer(),
                project_root: Path::new("/example").into(),
                connection_file: state.manager.connection_file().into(),
            },
        },
        digest: Value::Null,
        erased: Mutex::default(),
    };
    let reviewed = review(&state, &queue, json!({"project_id": PROJECT}))
        .await
        .unwrap();
    assert_eq!(
        reviewed["held"],
        json!({"quick_sessions":0, "worker_chats":2})
    );
    queue.digest = reviewed["review_digest"].clone();
    let (removal_id, before) = (
        receipt(&queue.digest, &[]).removal_id,
        replay.seen.lock().unwrap().len(),
    );
    let port = Arc::new(queue);
    let removals = Removals {
        store: state.store.clone(),
        quick,
        port: port.clone(),
    };

    assert!(
        !removals.pass().await,
        "all selected cases settled in one pass"
    );
    let outcome = state
        .store
        .project_removal_outcome(&removal_id)
        .unwrap()
        .unwrap();
    let removal: Removal = serde_json::from_str(&outcome).unwrap();
    assert_eq!(removal.groups.len(), 1);
    let chats = &removal.groups[0].chats;
    let actual = chats
        .iter()
        .map(|chat| (chat.chat.session_id.clone(), chat.state))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected);
    assert_eq!(chats.len(), expected.len());
    assert_eq!(*port.erased.lock().unwrap(), ["alfonso:bg_release_0"]);
    let status = super::super::status::status(&state, json!({"removal_id": removal_id})).unwrap();
    assert_eq!(
        status["groups"],
        json!([{"group":"worker_chats","scope":SCOPE,"status":"done","deleted":1,"kept_changed":8}])
    );

    assert!(
        !removals.pass().await,
        "the duplicate receipt cannot release again"
    );
    let mut seen = replay.seen.lock().unwrap()[before..].to_vec();
    seen.sort();
    release_calls.sort();
    assert_eq!(seen, release_calls);
    assert_eq!(*port.erased.lock().unwrap(), ["alfonso:bg_release_0"]);
}
