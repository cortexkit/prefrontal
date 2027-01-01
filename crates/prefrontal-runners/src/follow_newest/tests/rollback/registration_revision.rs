use super::*;
use crate::entorhinal_sessions::{
    register_head_and_record, register_imported_head, register_switched_head_and_record,
    registration_revision::HEAD_RECORDING, Registration, REGISTER,
};
use prefrontal_core_store::entorhinal_head_registration::HeadRegistration;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Compare,
    Legacy,
    Downgraded,
}

struct Registry {
    mode: Mode,
    rows: Mutex<Vec<Value>>,
    writes: Mutex<Vec<Value>>,
    reads: Fake,
    concurrent_head: Option<Value>,
    recorded_conflict: Option<ErrorBody>,
}

impl Registry {
    fn new(mode: Mode, rows: Vec<Value>) -> Self {
        Self {
            mode,
            rows: Mutex::new(rows),
            writes: Mutex::default(),
            reads: Fake::default(),
            concurrent_head: None,
            recorded_conflict: None,
        }
    }

    fn expectations(&self) -> Vec<Option<i64>> {
        self.writes
            .lock()
            .unwrap()
            .iter()
            .map(|params| params["expected_registration_revision"].as_i64())
            .collect()
    }

    fn current(rows: &[Value]) -> Option<&Value> {
        rows.iter()
            .filter(|row| row["role"].is_null() || row["role"] == "head")
            .max_by_key(|row| row["registration_revision"].as_i64().unwrap())
    }
}

#[async_trait::async_trait]
impl SessionService for Registry {
    async fn registration_revision_advertised(&self) -> bool {
        self.mode != Mode::Legacy
    }

    async fn runner_head(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<Value, ErrorBody> {
        self.reads.runner_head(runner, harness, session).await
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        match method {
            "agent.sessions" => {
                let rows = self.rows.lock().unwrap();
                let open: Vec<_> = rows
                    .iter()
                    .filter(|row| row["ended_at_ms"].is_null())
                    .collect();
                Ok(
                    serde_json::to_vec(&json!({"result":{"sessions":open,"next_cursor":null}}))
                        .unwrap(),
                )
            }
            REGISTER => {
                let write_number = {
                    let mut writes = self.writes.lock().unwrap();
                    writes.push(params.clone());
                    writes.len()
                };
                let mut rows = self.rows.lock().unwrap();
                if write_number == 2 {
                    rows.extend(self.concurrent_head.clone());
                }
                if let Some(expected) = params["expected_registration_revision"].as_i64() {
                    if self.mode != Mode::Compare {
                        return Err(ErrorBody::new(
                            "invalid_request",
                            "unknown field `expected_registration_revision`, expected `agent_id`",
                        ));
                    }
                    let current = Self::current(&rows);
                    let latest =
                        current.map_or(0, |row| row["registration_revision"].as_i64().unwrap());
                    if expected != latest {
                        if let Some(recorded) = &self.recorded_conflict {
                            return Err(recorded.clone());
                        }
                        return Err(ErrorBody {
                            code: "registration_changed".into(),
                            message: "The session binding changed since it was read.".into(),
                            detail: Some(json!({"current":current})),
                        });
                    }
                }
                let mut acknowledged = params;
                let revision = rows
                    .iter()
                    .map(|row| row["registration_revision"].as_i64().unwrap())
                    .max()
                    .unwrap_or(0)
                    + 1;
                rows.retain(|row| {
                    row["ref"] != acknowledged["ref"] || row["ref_kind"] != acknowledged["ref_kind"]
                });
                rows.push(
                    json!({"ref":acknowledged["ref"], "ref_kind":acknowledged["ref_kind"],
                    "session":acknowledged["session_id"],"harness":acknowledged["harness"],
                    "runner":acknowledged["runner"],"project_root":acknowledged["project_root"],
                    "registered_at_ms":NOW,"registration_revision":revision,"role":"head"}),
                );
                if self.mode == Mode::Compare {
                    acknowledged["registration_revision"] = json!(revision);
                }
                Ok(serde_json::to_vec(&json!({"result":acknowledged})).unwrap())
            }
            _ => self.reads.call(method, params).await,
        }
    }
}

fn remote_head(session: &str, revision: i64) -> Value {
    json!({"ref":session,"ref_kind":"claude-code-session","harness":B_HARNESS,"session":session,
        "runner":"thalamus-harness","project_root":ROOT,"registered_at_ms":REGISTERED,
        "registration_revision":revision,"role":"head","ended_at_ms":null})
}

fn seed_receipt(f: &Fixture, revision: i64) {
    let binding = f.binding();
    let head = HeadRegistration {
        agent_id: AGENT.into(),
        harness: binding.harness,
        native_session: binding.native_session,
        project_root: prefrontal_test_support::test_absolute_path!("/before-folder-change").into(),
        runner: Some(binding.runner_module),
        residence_epoch: f
            .store
            .get_agent_row(AGENT)
            .unwrap()
            .unwrap()
            .residence
            .unwrap()
            .epoch,
        attempts: 0,
    };
    assert_ne!(head.project_root, binding.project_root);
    f.store
        .record_entorhinal_head_registration_with_revision(&head, NOW - 1, None, Some(revision))
        .unwrap();
}

async fn sync(f: &Fixture, registry: &Registry, now: i64) {
    entorhinal_session_sync::sync_head_bindings(&f.store, registry, true, now, Some(AGENT)).await;
}

#[tokio::test]
async fn retries_when_current_head_does_not_compete() {
    let request = Registration::head(AGENT, "opencode2", ROOT, A);
    let mut own = remote_head(A, 12);
    own["ref"] = json!(request.session_ref);
    own["ref_kind"] = json!(request.ref_kind);
    let mut ended = remote_head(B, 12);
    ended["ended_at_ms"] = json!(111);
    let mut moved = remote_head(B, 12);
    moved["harness"] = Value::Null;
    moved["session"] = Value::Null;
    for current in [None, Some(own), Some(ended), Some(moved)] {
        let expected = if current.is_some() { 12 } else { 0 };
        let mut delegated = remote_head(C, 22);
        delegated["role"] = json!("delegated");
        let f = Fixture::new();
        seed_receipt(&f, 4);
        let registry = Registry::new(
            Mode::Compare,
            current.into_iter().chain([delegated]).collect(),
        );
        sync(&f, &registry, NOW).await;
        assert_eq!(registry.expectations(), [Some(4), Some(expected)]);
        assert_eq!(
            f.store.entorhinal_registration_revision(AGENT).unwrap(),
            Some(23)
        );
        assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
        assert_eq!(
            registry
                .reads
                .registration_head_checks
                .lock()
                .unwrap()
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn retries_another_open_chat_when_no_receipt_has_a_revision() {
    let f = Fixture::new();
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    sync(&f, &registry, NOW).await;
    assert_eq!(registry.expectations(), [Some(0), Some(12)]);
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(13)
    );
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
}

#[tokio::test]
async fn a_second_refusal_leaves_the_concurrent_registration_untouched() {
    let f = Fixture::new();
    let mut registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    registry.concurrent_head = Some(remote_head(C, 13));
    sync(&f, &registry, NOW).await;
    assert_eq!(registry.expectations(), [Some(0), Some(12)]);
    assert_eq!(
        Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
        C
    );
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        None
    );
}

#[tokio::test]
async fn served_head_conflict_retries_its_own_chat_but_checks_a_different_chat() {
    let recording: Vec<Value> = serde_json::from_str(HEAD_RECORDING).unwrap();
    let reply = &recording[2]["reply"];
    for (sample, runner, own_chat) in [(0, "broca", false), (1, "thalamus-harness", true)] {
        let params = &recording[sample]["request"]["params"];
        let harness = params["harness"].as_str().unwrap();
        let session = params["session_id"].as_str().unwrap();
        let f = Fixture::with_chat(
            json!({"provider":"test","model":"a"}),
            harness,
            session,
            runner,
        );
        seed_receipt(&f, 100);
        let mut request = Registration::runner_head(&f.binding());
        request.session_ref = params["ref"].as_str().unwrap().into();

        let mut registry = Registry::new(Mode::Compare, vec![reply["detail"]["current"].clone()]);
        registry.recorded_conflict = Some(serde_json::from_value(reply.clone()).unwrap());
        let result = register_head_and_record(&f.store, &registry, &request).await;
        let attempt = f.store.follow_newest_attempt(AGENT).unwrap();
        let revision = f.store.entorhinal_registration_revision(AGENT).unwrap();
        if own_chat {
            result.unwrap();
            assert_eq!(registry.expectations(), [Some(100), Some(101)]);
            assert!(attempt.is_none());
            assert_eq!(revision, Some(102));
        } else {
            assert_eq!(result.unwrap_err().code, "registration_changed");
            assert_eq!(registry.expectations(), [Some(100)]);
            assert_eq!(attempt.unwrap().phase, Phase::CheckRollback);
            assert_eq!(revision, Some(100));
            assert_eq!(
                Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
                "second-chat"
            );
        }
    }
}

#[tokio::test]
async fn competing_chat_with_a_known_revision_starts_a_check_and_stay_uses_the_seen_revision() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    registry
        .reads
        .registration_head_replies
        .lock()
        .unwrap()
        .push_back(a_head(Some(REGISTERED + 1), "completed"));
    sync(&f, &registry, NOW).await;
    let attempt = f.store.follow_newest_attempt(AGENT).unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::CheckRollback);
    assert!(attempt.holds_delivery());
    sync(&f, &registry, NOW + 1).await;
    assert_eq!(registry.expectations(), [Some(4)]);
    assert_eq!(
        Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
        B
    );

    let f = f.reopen();
    let runner = TestRunner::default();
    runner
        .a_heads
        .lock()
        .unwrap()
        .push_back(a_head(Some(REGISTERED + 1), "completed"));
    f.pass(&registry, &runner, NOW + 1).await;
    let ask = choice(&f);
    assert_eq!(registry.expectations(), [Some(4)]);
    assert!(matches!(
        f.store
            .persist_answer_by(
                &ask.request_id,
                &ask.options.unwrap()[1].label,
                NOW + 2,
                None,
            )
            .unwrap(),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(12)
    );
    sync(&f, &registry, NOW + 3).await;
    assert_eq!(registry.expectations(), [Some(4), Some(12)]);
    assert_eq!(
        Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
        A
    );
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(13)
    );
}

#[tokio::test]
async fn unusable_newer_chat_completes_the_check_using_the_seen_revision() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    sync(&f, &registry, NOW).await;
    let runner = TestRunner {
        head: Mutex::new(Some(ErrorBody::new("session_left", "left"))),
        ..Default::default()
    };
    f.pass(&registry, &runner, NOW + 1).await;
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    assert_eq!(f.binding().native_session, A);
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(12)
    );
    sync(&f, &registry, NOW + 2).await;
    assert_eq!(registry.expectations(), [Some(4), Some(12)]);
}

#[tokio::test]
async fn binding_the_newer_chat_discards_the_old_comparison_number() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    sync(&f, &registry, NOW).await;
    let runner = TestRunner::default();
    runner.a_heads.lock().unwrap().extend([
        a_head(Some(REGISTERED), "completed"),
        a_head(Some(REGISTERED), "completed"),
    ]);
    f.pass(&registry, &runner, NOW + 1).await;
    assert_eq!(f.binding().native_session, B);
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        None
    );
    f.pass(&registry, &runner, NOW + 2).await;
    f.pass(&registry, &runner, NOW + 3).await;
    sync(&f, &registry, NOW + 4).await;
    assert_eq!(registry.expectations(), [Some(4), Some(0), Some(12)]);
}

#[tokio::test]
async fn a_missing_source_keeps_looking_without_approving_a_registration() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    sync(&f, &registry, NOW).await;
    let runner = TestRunner::default();
    runner
        .a_heads
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("session_left", "left")));
    f.pass(&registry, &runner, NOW + 1).await;
    assert_eq!(
        f.store.follow_newest_attempt(AGENT).unwrap().unwrap().phase,
        Phase::Find
    );
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(4)
    );
    sync(&f, &registry, NOW + 2).await;
    assert_eq!(registry.expectations(), [Some(4)]);
}

#[tokio::test]
async fn legacy_and_downgrade_send_the_same_legacy_registration_bytes() {
    for mode in [Mode::Legacy, Mode::Downgraded] {
        let f = Fixture::new();
        seed_receipt(&f, 4);
        let registry = Registry::new(mode, vec![]);
        sync(&f, &registry, NOW).await;
        let expected = if mode == Mode::Legacy {
            vec![None]
        } else {
            vec![Some(4), None]
        };
        assert_eq!(registry.expectations(), expected);
        let last = registry.writes.lock().unwrap().last().unwrap().clone();
        let legacy = json!({"agent_id":AGENT,"harness":"opencode2","project_root":ROOT,
            "ref":A,
            "ref_kind":"opencode2-session","runner":"thalamus-harness","session_id":A});
        assert_eq!(
            crate::entorhinal_sessions::request_bytes(REGISTER, last),
            crate::entorhinal_sessions::request_bytes(REGISTER, legacy)
        );
    }
}

#[tokio::test]
async fn adopted_switch_retries_over_a_competing_open_chat_without_staging_a_check() {
    use prefrontal_core_store::runner_head::switch_harness::{
        app::AppSwitchPostpoint, StartSwitch,
    };

    let f = Fixture::new();
    seed_receipt(&f, 4);
    let source = f.binding();
    let destination = RunnerHeadBinding {
        harness: B_HARNESS.into(),
        native_session: B.into(),
        plan_identity: "b-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        ..source.clone()
    };
    let id = "switch-revision";
    assert!(matches!(
        f.store
            .seed_legacy_copy_switch(id, AGENT, Some(&source), B_HARNESS, &source.model, NOW)
            .unwrap(),
        StartSwitch::Held
    ));
    assert!(f
        .store
        .mark_runner_head_switch_drained(id, NOW + 1)
        .unwrap());
    assert!(f
        .store
        .stage_runner_head_switch(id, &destination, NOW + 2)
        .unwrap());
    assert_eq!(
        f.store
            .enter_app_runner_head_switch_postpoint(id, NOW + 3)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(f
        .store
        .record_runner_head_switch_host_start(id, &json!({}), NOW + 4)
        .unwrap());
    assert!(f
        .store
        .adopt_runner_head_switch(id, NOW + 5)
        .unwrap()
        .unwrap());
    assert!(f.store.runner_head_switch_open(AGENT).unwrap());

    let registry = Registry::new(Mode::Compare, vec![remote_head(C, 12)]);
    register_switched_head_and_record(
        &f.store,
        &registry,
        &Registration::runner_head(&destination),
    )
    .await
    .unwrap();
    assert_eq!(registry.expectations(), [Some(4), Some(12)]);
    assert_eq!(
        Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
        B
    );
    assert!(f.store.follow_newest_attempt(AGENT).unwrap().is_none());
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(13)
    );
}

#[tokio::test]
async fn imported_head_compares_and_saves_the_accepted_revision_without_a_claim_read() {
    let f = Fixture::new();
    let registry = Registry::new(Mode::Compare, vec![]);
    let request = Registration::runner_head(&f.binding());
    register_imported_head(&f.store, &registry, &request)
        .await
        .unwrap();
    assert_eq!(registry.expectations(), [Some(0)]);
    assert!(registry.reads.calls("agent.where").is_empty());
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn imported_head_sends_the_original_single_request_on_older_entorhinal() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Legacy, vec![]);
    let request = Registration::runner_head(&f.binding());
    register_imported_head(&f.store, &registry, &request)
        .await
        .unwrap();
    let writes = registry.writes.lock().unwrap();
    assert!(&*writes == &[request.params()]);
    assert!(registry.reads.calls.lock().unwrap().is_empty());
    assert_eq!(
        f.store.entorhinal_registration_revision(AGENT).unwrap(),
        Some(4)
    );
}

#[tokio::test]
async fn imported_head_finishes_its_step_and_leaves_a_competing_chat_to_the_check() {
    let f = Fixture::new();
    seed_receipt(&f, 4);
    let registry = Registry::new(Mode::Compare, vec![remote_head(B, 12)]);
    let request = Registration::runner_head(&f.binding());
    register_imported_head(&f.store, &registry, &request)
        .await
        .unwrap();
    assert_eq!(registry.expectations(), [Some(4)]);
    assert!(registry.reads.calls("agent.where").is_empty());
    assert_eq!(
        Registry::current(&registry.rows.lock().unwrap()).unwrap()["session"],
        B
    );
    let attempt = f.store.follow_newest_attempt(AGENT).unwrap().unwrap();
    assert_eq!(attempt.phase, Phase::CheckRollback);
    assert!(attempt.holds_delivery());
}
