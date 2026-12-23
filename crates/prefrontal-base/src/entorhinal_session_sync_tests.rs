use std::collections::VecDeque;
use std::sync::Mutex;

use prefrontal_core::manager::store::{ManagerTaskStore, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::entorhinal_session_sync::{EntorhinalSyncOp, EntorhinalSyncRecord};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use prefrontal_test_support::test_absolute_path;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::*;
use crate::entorhinal_sessions::{request_bytes, runner_reference_advertised, END, REGISTER};

const NOW: i64 = 1_000_000;
const HEAD_SESSION: &str = "ses_head_native";
const ROOT: &str = test_absolute_path!("/tmp/project/");

fn store(label: &str) -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new(label);
    let store = open_migrated_for_tests(&dev_descriptor(
        label,
        scratch.path().join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

/// A live head agent whose residence session is [`HEAD_SESSION`], so workers
/// launched from that session are attributed to it.
fn head_agent(store: &AlfonsoCoreStore) -> String {
    store
        .create_agent_row(&head_input(store, "SyncHead", HEAD_SESSION))
        .unwrap()
        .agent_id
}

fn disposable_head(store: &AlfonsoCoreStore, name: &str, session: &str) -> String {
    let mut input = head_input(store, name, session);
    input.project_id = Some(format!("project-{name}"));
    store
        .claim_for_create(&input, Some("workspace-sync"))
        .unwrap()
        .agent_id
}

fn head_input(store: &AlfonsoCoreStore, name: &str, session: &str) -> CreateAgentRow {
    let machine = store.ensure_local_machine_binding().unwrap();
    CreateAgentRow {
        name: name.into(),
        tag: "synchead".into(),
        role: AgentRole::Head,
        project_id: Some("project-sync".into()),
        workspace_id: None,
        persona_ref: None,
        residence: AgentResidence {
            machine_id: machine.machine_id,
            harness: ResidenceHarness::OpenCode,
            address_json: format!(r#"{{"server":"server","session":"{session}","version":1}}"#),
            epoch: 0,
            state: ResidenceState::Live,
        },
        created_at_ms: 1,
    }
}

#[derive(Clone, Copy, Default)]
struct Worker<'a> {
    state: &'a str,
    terminal_reason: Option<&'a str>,
    /// Settled, discarded or rejected: all stamp `finalized_at`.
    finalized: bool,
    reclaimed: bool,
    not_broca: bool,
    bind_root: Option<&'a str>,
    /// The fetch plan the session's first send carried, recorded as the
    /// request of the run it admitted.
    plan: Option<&'a Value>,
}

fn worker(store: &AlfonsoCoreStore, id: &str, spec: Worker<'_>) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                parent_session_id: Some(HEAD_SESSION.into()),
                substrate: (!spec.not_broca).then(|| "broca".into()),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            NOW - 10,
        )
        .unwrap();
    let version = |store: &AlfonsoCoreStore| store.get_task(id).unwrap().unwrap().row_version;
    store
        .set_task_session(id, id, version(store), NOW - 9)
        .unwrap();
    store
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some(spec.state.into()),
                status_snapshot: Some(spec.state.into()),
                terminal_reason: spec.terminal_reason.map(Into::into),
                ..Default::default()
            },
            version(store),
            NOW - 8,
        )
        .unwrap();
    if let Some(root) = spec.bind_root {
        let mut run = json!({"last_send":{"send_id":"s1","request":{},"project_root":root}});
        if let Some(plan) = spec.plan {
            run["run_sends"] =
                json!({"run-1":{"send_id":"s0","request":{"plan":plan},"project_root":root}});
        }
        store
            .set_task_substrate_run_json(id, Some(&run.to_string()), NOW - 7)
            .unwrap();
    }
    if spec.finalized {
        assert!(store.mark_finalized(id, NOW - 6).unwrap());
    }
    if spec.reclaimed {
        let task = store.get_task(id).unwrap().unwrap();
        store
            .mark_worktree_reclaimed(id, task.worktree_version, NOW - 5)
            .unwrap();
    }
}

#[derive(serde::Deserialize)]
struct Sample<'a> {
    #[serde(borrow)]
    reply: &'a serde_json::value::RawValue,
}

const END_SAMPLES: &str = include_str!("../../../test-vectors/agent-sessions-v1/end-session.json");
const GUARDED_END_SAMPLES: &str = include_str!(
    "../tests/fixtures/entorhinal-agent-sessions-v1.21/end-session-if-runnerless.json"
);
const HEAD_SAMPLE: &str =
    include_str!("../../../test-vectors/broca-session-head-v1/session_head.json");
const PAGE_SAMPLES: &str = include_str!("../../../test-vectors/agent-sessions-v1/sessions.json");
const OPEN_SAMPLES: &str =
    include_str!("../../../test-vectors/agent-sessions-v1/sessions-open.json");
const HELD_SAMPLES: &str =
    include_str!("../../../test-vectors/agent-sessions-v1/sessions-held-on.json");

fn sample_reply(index: usize) -> Result<Vec<u8>, ErrorBody> {
    served_end_reply(END_SAMPLES, index)
}

/// A served end-session reply as the transport hands it over: result bytes,
/// or the refusal body.
fn served_end_reply(samples: &str, index: usize) -> Result<Vec<u8>, ErrorBody> {
    let samples: Vec<Sample<'_>> = serde_json::from_str(samples).unwrap();
    let reply: Value = serde_json::from_str(samples[index].reply.get()).unwrap();
    if reply.get("code").is_some() {
        Err(serde_json::from_value(reply).unwrap())
    } else {
        Ok(samples[index].reply.get().as_bytes().to_vec())
    }
}

/// Records every call. `agent.end_session` answers from `ends` in order, then
/// with the sample's first `found` reply; registrations echo their binding.
#[derive(Default)]
struct Fake {
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    ends: Mutex<VecDeque<Result<Vec<u8>, ErrorBody>>>,
    registration_failures: Mutex<VecDeque<ErrorBody>>,
    lookup_failure: Option<(&'static str, &'static str, &'static str)>,
    held_elsewhere: bool,
    where_reply: Option<Vec<u8>>,
    /// Whether this Entorhinal accepts `network` on registrations.
    network_advertised: bool,
    session_role_advertised: bool,
    pages: Mutex<VecDeque<Result<Vec<u8>, ErrorBody>>>,
    heads: Mutex<VecDeque<Result<Value, ErrorBody>>>,
    opencode2_head_checks: Mutex<Vec<String>>,
    opencode2_head_held: Option<Result<bool, ErrorBody>>,
    other_head_checks: Mutex<Vec<(String, String, String)>>,
    other_head_held: Option<Result<bool, ErrorBody>>,
    binding_root: Option<String>,
    binding_harness: Option<String>,
    finished_workers: Mutex<Vec<EndSession>>,
    missing_root: bool,
    busy_root: Option<String>,
    held_on: Option<Value>,
    binding_machine: Option<Value>,
    open_advertised: bool,
    open_advertisement_reads: std::sync::atomic::AtomicUsize,
    /// Whether this Entorhinal re-keys a live binding in place (0.1.43 and
    /// later), the gate on the re-registration pass.
    runner_reference_advertised: bool,
}

impl Fake {
    fn calls(&self, method: &str) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m == method)
            .map(|(_, bytes)| String::from_utf8(bytes.clone()).unwrap())
            .collect()
    }
}

#[async_trait::async_trait]
impl SessionService for Fake {
    async fn runner_head_held(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<bool, ErrorBody> {
        if harness != "opencode2" {
            self.other_head_checks.lock().unwrap().push((
                runner.into(),
                harness.into(),
                session.into(),
            ));
            return self
                .other_head_held
                .clone()
                .expect("unexpected runner read");
        }
        assert_eq!(runner, "thalamus-harness");
        self.opencode2_head_checks
            .lock()
            .unwrap()
            .push(session.into());
        self.opencode2_head_held
            .clone()
            .expect("unexpected runner read")
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), request_bytes(method, params.clone())));
        if let Some((failed_method, code, message)) = self.lookup_failure {
            if method == failed_method {
                return Err(ErrorBody::new(code, message));
            }
        }
        match method {
            REGISTER => {
                if let Some(error) = self.registration_failures.lock().unwrap().pop_front() {
                    return Err(error);
                }
                let mut binding = params;
                binding.as_object_mut().unwrap().remove("runner");
                Ok(serde_json::to_vec(&json!({ "result": binding })).unwrap())
            }
            END => self
                .ends
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| sample_reply(0)),
            "agent.sessions" => self.pages.lock().unwrap().pop_front().unwrap_or_else(|| {
                Ok(
                    serde_json::to_vec(&json!({"result":{"sessions":[],"next_cursor":null}}))
                        .unwrap(),
                )
            }),
            "agent.where" if self.where_reply.is_some() => Ok(self.where_reply.clone().unwrap()),
            "agent.where" => Ok(serde_json::to_vec(&json!({"result":{
                "known":true, "status":if self.held_elsewhere {"held_elsewhere"} else {"held_here"},
                "epoch":1, "holder":if self.held_elsewhere {"remote"} else {"local"}, "stale":false,
            }}))
            .unwrap()),
            // Synthetic lookup replies retain the requested session and exact root.
            "agent.for_session" if params["session_id"].as_str().unwrap().len() > 256 => Err(
                ErrorBody::new("invalid_request", "session_id must be 1 to 256 bytes"),
            ),
            "agent.for_session" => Ok(serde_json::to_vec(&json!({"result":{
                "ref_kind":"broca-session", "ref":params["session_id"],
            }}))
            .unwrap()),
            "agent.session_for_ref" => {
                let mut binding = json!({
                "harness":self.binding_harness.as_deref().unwrap_or("broca"), "session_id":params["ref"],
                "project_root": if self.missing_root {None} else {Some(self.binding_root.as_deref().unwrap_or(ROOT))},
                });
                if let Some(held) = &self.held_on {
                    binding["heldOn"] = held.clone();
                }
                if let Some(machine) = &self.binding_machine {
                    binding["machine"] = machine.clone();
                }
                Ok(serde_json::to_vec(&json!({"result":binding})).unwrap())
            }
            other => panic!("unexpected Entorhinal call {other}"),
        }
    }

    async fn network_advertised(&self) -> bool {
        self.network_advertised
    }

    async fn session_role_advertised(&self) -> bool {
        self.session_role_advertised
    }

    async fn runner_reference_advertised(&self) -> bool {
        self.runner_reference_advertised
    }

    async fn open_sessions_advertised(&self) -> bool {
        self.open_advertisement_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.open_advertised
    }

    async fn worker_session_finished(
        &self,
        root: &str,
        request: &EndSession,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        self.finished_workers.lock().unwrap().push(request.clone());
        self.broca_session_finished(root, &request.session).await
    }

    async fn broca_session_finished(
        &self,
        root: &str,
        session: &str,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        self.calls.lock().unwrap().push((
            "session.head".into(),
            request_bytes("session.head", json!({"session":session,"root":root})),
        ));
        let head = self.heads.lock().unwrap().pop_front().unwrap_or_else(|| {
            if let Some(busy) = &self.busy_root {
                // Synthetic: a different root returns an empty head and falsely looks unwritten.
                return Ok(if root == busy {
                    json!({"last_run_state":{"state":"active"}})
                } else {
                    json!({})
                });
            }
            Ok(serde_json::from_str(HEAD_SAMPLE).unwrap())
        })?;
        crate::entorhinal_sessions::broca_head_finished(&head)
    }
}

fn runner_head_binding(store: &AlfonsoCoreStore, agent: &str) {
    let residence = store
        .get_agent_row(agent)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let address: Value = serde_json::from_str(&residence.address_json).unwrap();
    let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: crate::entorhinal_sessions::hosting_runner(residence.harness.as_str())
            .unwrap_or("thalamus-harness")
            .into(),
        harness: residence.harness.as_str().into(),
        native_session: address["session"].as_str().unwrap().into(),
        project_root: ROOT.into(),
        model: json!({}),
        plan: json!({}),
        plan_identity: "head-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, NOW - 3).unwrap();
    store
        .mark_runner_head_host_started(agent, "head-plan", NOW - 2)
        .unwrap();
    store
        .mark_runner_head_adopted(agent, "head-plan", NOW - 1)
        .unwrap();
}

#[tokio::test]
async fn already_adopted_runner_head_is_registered_on_the_next_sync_pass() {
    let (_scratch, store) = store("entorhinal-adopted-head");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    // The next pass refreshes an already-adopted head without another adopt event.
    let service = Fake {
        pages: Mutex::new(VecDeque::from([Ok(serde_json::to_vec(&json!({"result":{
            "sessions":[{
                "harness":"opencode", "session":HEAD_SESSION, "runner":null,
                "registered_at_ms":NOW - 10, "project_root":ROOT,
            }],
            "next_cursor":null,
        }}))
        .unwrap())])),
        ..Default::default()
    };
    let report = run_pass(&store, &service, true, NOW, 100).await;
    assert_eq!(report.registered, 1);
    let calls = service.calls(REGISTER);
    assert_eq!(calls.len(), 1);
    let request: Value = serde_json::from_str(&calls[0]).unwrap();
    assert_eq!(
        request["params"],
        json!({
            "agent_id":agent, "ref_kind":"opencode-session", "ref":HEAD_SESSION,
            "harness":"opencode", "session_id":HEAD_SESSION,
            "project_root":ROOT, "runner":"thalamus-harness",
        })
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 100)
            .await
            .registered,
        0
    );
    assert_eq!(service.calls(REGISTER).len(), 1);
}

#[tokio::test]
async fn runner_head_sync_waits_for_lifecycle_and_retries_failed_registration() {
    let (_scratch, store) = store("entorhinal-head-retry");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let service = Fake {
        registration_failures: Mutex::new(VecDeque::from([ErrorBody::new(
            "transport_failure",
            "Entorhinal unavailable",
        )])),
        ..Default::default()
    };
    assert_eq!(
        run_pass(&store, &service, false, NOW, 100).await,
        PassReport::default()
    );
    assert!(service.calls(REGISTER).is_empty());
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 100).await.retried,
        1
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 60_001, 100)
            .await
            .registered,
        1
    );
    assert_eq!(service.calls(REGISTER).len(), 2);
}

#[tokio::test]
async fn runner_head_sync_requires_a_matching_confirmed_binding_to_send_runner() {
    let (_scratch, store) = store("entorhinal-head-binding-fences");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let mut binding = store.runner_head_binding(&agent).unwrap().unwrap();
    binding.plan_identity = "new-plan".into();
    store.record_runner_head_plan(&binding, NOW).unwrap();
    let service = Fake::default();
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 100)
            .await
            .registered,
        0
    );
    assert!(service.calls(REGISTER).is_empty());

    store
        .mark_runner_head_host_started(&agent, "new-plan", NOW + 2)
        .unwrap();
    assert_eq!(
        run_pass(&store, &service, true, NOW + 3, 100)
            .await
            .registered,
        1
    );

    binding.native_session = "ses_old_residence".into();
    store.record_runner_head_plan(&binding, NOW + 4).unwrap();
    let report = run_pass(&store, &service, true, NOW + 5, 100).await;
    assert_eq!((report.registered, report.head_no_runner), (0, 1));
    assert_eq!(
        service.calls(REGISTER).len(),
        1,
        "a stale runner binding cannot register the current head without a runner"
    );
}

fn remember_head_root(store: &AlfonsoCoreStore, agent: &str) {
    assert!(store.get_agent_row(agent).unwrap().is_some());
    store
        .upsert_primary_session_evidence_with_project_identity(
            HEAD_SESSION,
            ROOT,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(ROOT, "project-sync", false, None)
                .unwrap(),
            NOW - 10,
        )
        .unwrap();
}

#[tokio::test]
async fn sync_pass_skips_unhosted_heads_without_registering_until_a_runner_binds() {
    let (_scratch, store) = store("entorhinal-plain-head");
    let agent = head_agent(&store);
    remember_head_root(&store, &agent);
    let service = Fake::default();
    let report = run_pass(&store, &service, true, NOW, 100).await;
    assert_eq!((report.registered, report.head_no_runner), (0, 1));
    assert!(service.calls(REGISTER).is_empty());
    assert!(service.calls(crate::entorhinal_sessions::WHERE).is_empty());
    let report = run_pass(&store, &service, true, NOW + 1, 100).await;
    assert_eq!((report.registered, report.head_no_runner), (0, 1));
    assert!(service.calls(REGISTER).is_empty());

    runner_head_binding(&store, &agent);
    assert_eq!(
        run_pass(&store, &service, true, NOW + 2, 100)
            .await
            .registered,
        1
    );
    assert_eq!(service.calls(REGISTER).len(), 1);
    let request: Value = serde_json::from_str(&service.calls(REGISTER)[0]).unwrap();
    assert_eq!(request["params"]["runner"], "thalamus-harness");
    assert_eq!(request["params"]["session_id"], HEAD_SESSION);
}

#[tokio::test]
async fn disposed_head_registration_is_ended_once_with_its_recorded_runner() {
    let (_scratch, store) = store("entorhinal-disposed-head");
    let agent = disposable_head(&store, "SyncHead", HEAD_SESSION);
    runner_head_binding(&store, &agent);
    let service = Fake::default();
    sync_head_bindings(&store, &service, true, NOW, Some(&agent)).await;
    store.dispose_agent(&agent, NOW + 1).unwrap();
    service
        .ends
        .lock()
        .unwrap()
        .push_back(Ok(serde_json::to_vec(
            &json!({"result":{"found":true, "ended_at_ms":42}}),
        )
        .unwrap()));

    let report = sync_head_bindings(&store, &service, true, NOW + 1, Some(&agent)).await;
    assert_eq!((report.head_end_attempts, report.ended), (1, 1));
    let request: Value = serde_json::from_str(&service.calls(END)[0]).unwrap();
    assert_eq!(
        request["params"],
        json!({
            "harness":"opencode", "session":HEAD_SESSION, "runner":"thalamus-harness",
        })
    );
    assert!(store
        .entorhinal_head_end_candidates(NOW + 1, Some(&agent), 1)
        .unwrap()
        .is_empty());
    run_pass(&store, &service, true, NOW + 120_000, 100).await;
    assert_eq!(service.calls(END).len(), 1);
    assert_eq!(service.calls(REGISTER).len(), 1);
}

#[tokio::test]
async fn retired_head_ends_an_uncertain_registration_but_not_an_explicit_refusal() {
    for (code, expected) in [("transport_failure", 1), ("session_bound_elsewhere", 0)] {
        let (_scratch, store) = store(code);
        let agent = disposable_head(&store, "SyncHead", HEAD_SESSION);
        runner_head_binding(&store, &agent);
        let service = Fake::default();
        service
            .registration_failures
            .lock()
            .unwrap()
            .push_back(ErrorBody::new(code, "Sample registration failure"));
        sync_head_bindings(&store, &service, true, NOW, Some(&agent)).await;
        assert_eq!(service.calls(REGISTER).len(), 1);
        store.dispose_agent(&agent, NOW + 1).unwrap();
        service.ends.lock().unwrap().push_back(Err(ErrorBody::new(
            "not_found",
            "Sample session binding absent",
        )));
        let report = run_pass(&store, &service, true, NOW + 1, 100).await;
        assert_eq!(
            (report.head_end_attempts, report.not_found),
            (expected, expected)
        );
        run_pass(&store, &service, true, NOW + 120_001, 100).await;
        assert_eq!(service.calls(END).len(), expected);
    }
}

fn move_head_session(store: &AlfonsoCoreStore, agent: &str, session: &str) {
    let old = store
        .get_agent_row(agent)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let moved = AgentResidence {
        address_json: json!({"server":"server", "session":session, "version":1}).to_string(),
        epoch: old.epoch + 1,
        ..old.clone()
    };
    store
        .set_runner_head_residence(agent, Some(&old), &moved, NOW + moved.epoch)
        .unwrap();
    store
        .upsert_primary_session_evidence_with_project_identity(
            session,
            ROOT,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(ROOT, "project-sync", false, None)
                .unwrap(),
            NOW + moved.epoch,
        )
        .unwrap();
}

#[tokio::test]
async fn moved_head_registers_new_session_while_old_end_retries_durably() {
    let (_scratch, store) = store("entorhinal-moved-head");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let service = Fake::default();
    sync_head_bindings(&store, &service, true, NOW, Some(&agent)).await;
    move_head_session(&store, &agent, "ses_moved_head");
    runner_head_binding(&store, &agent);
    service
        .ends
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("transport", "Sample transport failure")));

    let report = sync_head_bindings(&store, &service, true, NOW + 1, Some(&agent)).await;
    assert_eq!(
        (report.registered, report.retried, report.head_end_attempts),
        (1, 1, 1)
    );
    let request: Value = serde_json::from_str(&service.calls(END)[0]).unwrap();
    assert_eq!(
        request["params"],
        json!({"harness":"opencode", "session":HEAD_SESSION, "runner":"thalamus-harness"})
    );
    let registration: Value = serde_json::from_str(&service.calls(REGISTER)[1]).unwrap();
    assert_eq!(registration["params"]["session_id"], "ses_moved_head");
    assert!(store
        .entorhinal_head_end_candidates(NOW + 60_000, None, 10)
        .unwrap()
        .is_empty());

    run_pass(&store, &service, true, NOW + 60_001, 100).await;
    run_pass(&store, &service, true, NOW + 120_001, 100).await;
    assert_eq!(service.calls(END).len(), 2);
    assert_eq!(service.calls(REGISTER).len(), 2);
    assert_eq!(service.calls(END)[0], service.calls(END)[1]);
}

#[tokio::test]
async fn terminal_head_backfill_is_bounded_and_leaves_live_heads_open() {
    let (scratch, store) = store("entorhinal-terminal-head-backfill");
    for (id, session, terminal) in [
        ("retired-a", "ses_retired_a", true),
        ("retired-b", "ses_retired_b", true),
        ("live-head", "ses_live_head", false),
    ] {
        let agent = disposable_head(&store, id, session);
        store
            .record_entorhinal_head_registration(
                &prefrontal_core_store::entorhinal_head_registration::HeadRegistration {
                    agent_id: agent.clone(),
                    harness: "opencode".into(),
                    native_session: session.into(),
                    project_root: ROOT.into(),
                    runner: None,
                    residence_epoch: 0,
                    attempts: 0,
                },
                NOW - 10,
                None,
            )
            .unwrap();
        if terminal {
            store.dispose_agent(&agent, NOW - 1).unwrap();
        }
    }
    // Simulate receipts written before durable head-end tracking existed.
    rusqlite::Connection::open(scratch.path().join("store.sqlite"))
        .unwrap()
        .execute("DELETE FROM entorhinal_head_session_end", [])
        .unwrap();
    let service = Fake::default();
    assert_eq!(
        run_pass(&store, &service, false, NOW, 1)
            .await
            .head_end_attempts,
        0
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW, 1)
            .await
            .head_end_attempts,
        1
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 1)
            .await
            .head_end_attempts,
        1
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 2, 1)
            .await
            .head_end_attempts,
        0
    );
    let mut ended: Vec<Value> = service
        .calls(END)
        .iter()
        .map(|call| serde_json::from_str::<Value>(call).unwrap()["params"].clone())
        .collect();
    ended.sort_by_key(|params| params["session"].as_str().unwrap().to_owned());
    assert_eq!(
        ended,
        vec![
            json!({"harness":"opencode", "session":"ses_retired_a"}),
            json!({"harness":"opencode", "session":"ses_retired_b"}),
        ]
    );
}

#[tokio::test]
async fn queued_old_head_end_is_not_sent_after_a_move_back_to_that_session() {
    let (_scratch, store) = store("entorhinal-head-moved-back");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let service = Fake::default();
    sync_head_bindings(&store, &service, true, NOW, Some(&agent)).await;
    move_head_session(&store, &agent, "ses_temporary_head");
    runner_head_binding(&store, &agent);
    service
        .ends
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("transport", "Sample transport failure")));
    sync_head_bindings(&store, &service, true, NOW + 1, Some(&agent)).await;
    move_head_session(&store, &agent, HEAD_SESSION);
    runner_head_binding(&store, &agent);
    sync_head_bindings(&store, &service, true, NOW + 60_001, Some(&agent)).await;
    run_pass(&store, &service, true, NOW + 120_001, 100).await;
    let requests = service.calls(END);
    assert_eq!(requests.len(), 2);
    let last: Value = serde_json::from_str(&requests[1]).unwrap();
    assert_eq!(
        last["params"],
        json!({"harness":"opencode", "session":"ses_temporary_head", "runner":"thalamus-harness"})
    );
}

#[tokio::test]
async fn a_head_held_elsewhere_is_skipped_without_registration() {
    let (_scratch, store) = store("entorhinal-foreign-head");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let service = Fake {
        held_elsewhere: true,
        ..Default::default()
    };
    let report = run_pass(&store, &service, true, NOW, 100).await;
    assert_eq!(report.skipped, 1);
    assert_eq!(report.registered, 0);
    assert!(service.calls(REGISTER).is_empty());
    run_pass(&store, &service, true, NOW + 1, 100).await;
    assert_eq!(
        service.calls("agent.where").len(),
        1,
        "foreign claims are rechecked with backoff"
    );
}

#[tokio::test]
async fn archived_head_is_skipped_without_registration_or_retry() {
    let (_scratch, store) = store("entorhinal-archived-head");
    let agent = "agent_0000000000000042";
    store
        .register_inbox_test_head(agent, "opencode", HEAD_SESSION)
        .unwrap();
    runner_head_binding(&store, agent);
    let [sample]: [Sample<'_>; 1] = serde_json::from_str(include_str!(
        "../../../test-vectors/agent-sessions-v1.18/where-archived.json"
    ))
    .unwrap();
    let service = Fake {
        where_reply: Some(sample.reply.get().as_bytes().to_vec()),
        ..Default::default()
    };
    let report = run_pass(&store, &service, true, NOW, 100).await;
    assert_eq!(
        (report.skipped, report.registered, report.retried),
        (1, 0, 0)
    );
    store
        .record_entorhinal_residence(
            &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                agent_id: agent.into(),
                status: "archived".into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 2,
                observed_at_ms: NOW,
            },
        )
        .unwrap();
    let next = run_pass(&store, &service, true, NOW + 100_000, 100).await;
    assert_eq!((next.registered, next.retried), (0, 0));
    assert_eq!(service.calls("agent.where").len(), 1);
    assert!(service.calls(REGISTER).is_empty());
}

/// The archived location sealed by its move-export cut carries the writer
/// members (`archived_on` and `archived_on_name`) that v1.18 added: `cut_id`
/// equals `archive_id` because this computer sealed the archive at export.
/// The reader ignores them and still skips the head as away, without
/// refusing the reply or registering a session.
#[tokio::test]
async fn archived_head_with_cut_is_skipped_without_registration_or_retry() {
    let (_scratch, store) = store("entorhinal-archived-head-cut");
    let agent = "agent_0000000000000042";
    store
        .register_inbox_test_head(agent, "opencode", HEAD_SESSION)
        .unwrap();
    runner_head_binding(&store, agent);
    let [sample]: [Sample<'_>; 1] = serde_json::from_str(include_str!(
        "../../../test-vectors/agent-sessions-v1.18/where-archived-cut.json"
    ))
    .unwrap();
    let reply: Value = serde_json::from_str(sample.reply.get()).unwrap();
    assert_eq!(
        reply["result"]["archived_on"],
        json!("0123456789abcdef0123456789abcdef")
    );
    assert_eq!(
        reply["result"]["archived_on_name"],
        json!("Workshop machine")
    );
    let service = Fake {
        where_reply: Some(sample.reply.get().as_bytes().to_vec()),
        ..Default::default()
    };
    let report = run_pass(&store, &service, true, NOW, 100).await;
    assert_eq!(
        (report.skipped, report.registered, report.retried),
        (1, 0, 0)
    );
    assert!(service.calls(REGISTER).is_empty());
}

#[tokio::test]
async fn head_backfill_is_bounded_and_resumes_without_resending_receipts() {
    let (_scratch, store) = store("entorhinal-head-budget");
    let machine = store.ensure_local_machine_binding().unwrap();
    for index in 0..3 {
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: format!("PiHead{index}"),
                tag: format!("pihead{index}"),
                role: AgentRole::Head,
                project_id: Some(format!("project-{index}")),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id.clone(),
                    harness: ResidenceHarness::Pi,
                    address_json: json!({
                        "v":1, "route":"runner", "session":format!("ses_pi_{index}"),
                        "registration_id":format!("runner:thalamus-harness:ses_pi_{index}"),
                        "project_root":ROOT, "connection_epoch":1, "generation":1,
                    })
                    .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        runner_head_binding(&store, &agent.agent_id);
    }
    assert_eq!(
        store
            .entorhinal_head_candidates(&machine.machine_id, NOW, None, 100)
            .unwrap()
            .len(),
        3
    );
    let service = Fake::default();
    assert_eq!(run_pass(&store, &service, true, NOW, 2).await.registered, 2);
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 2)
            .await
            .registered,
        1
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 2, 2)
            .await
            .registered,
        0
    );
    assert_eq!(service.calls(REGISTER).len(), 3);
    for call in service.calls(REGISTER) {
        let request: Value = serde_json::from_str(&call).unwrap();
        assert_eq!(request["params"]["harness"], "pi");
        assert_eq!(request["params"]["runner"], "thalamus-harness");
    }
}

// A runner head whose registration failed at start must be retried by the
// session sync pass after a move to OpenCode 2.
#[tokio::test]
async fn opencode2_head_is_retried_by_the_head_sync_pass() {
    assert_runner_head_sync(ResidenceHarness::OpenCode2).await;
}

#[tokio::test]
async fn claude_code_head_is_retried_by_the_head_sync_pass() {
    assert_runner_head_sync(ResidenceHarness::ClaudeCode).await;
}

// Apps find a head's session through Entorhinal before reading it, so a Broca
// head that was never registered cannot be shown at all.
#[tokio::test]
async fn broca_head_is_registered_by_the_head_sync_pass() {
    assert_runner_head_sync(ResidenceHarness::Broca).await;
}

async fn assert_runner_head_sync(harness: ResidenceHarness) {
    let (_scratch, store) = store("entorhinal-head-opencode2");
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Oc2Head".into(),
            tag: "oc2head".into(),
            role: AgentRole::Head,
            project_id: Some("project-oc2".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id.clone(),
                harness,
                address_json: json!({"session":"ses_oc2", "project_root":ROOT}).to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    runner_head_binding(&store, &agent.agent_id);
    let service = Fake::default();
    assert_eq!(
        run_pass(&store, &service, true, NOW, 100).await.registered,
        1
    );
    let call: Value = serde_json::from_str(&service.calls(REGISTER)[0]).unwrap();
    assert_eq!(call["params"]["harness"], harness.as_str());
}

#[tokio::test]
async fn runner_bind_registration_refreshes_a_changed_root_and_records_its_receipt() {
    let (_scratch, store) = store("entorhinal-head-bind");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let service = Fake::default();
    assert_eq!(
        sync_head_bindings(&store, &service, true, NOW, Some(&agent))
            .await
            .registered,
        1
    );
    let mut binding = store.runner_head_binding(&agent).unwrap().unwrap();
    binding.project_root = test_absolute_path!("/tmp/new-project/").into();
    binding.plan_identity = "new-root-plan".into();
    store.record_runner_head_plan(&binding, NOW + 1).unwrap();
    store
        .mark_runner_head_host_started(&agent, "new-root-plan", NOW + 1)
        .unwrap();
    assert_eq!(
        sync_head_bindings(&store, &service, true, NOW + 1, Some(&agent))
            .await
            .registered,
        1
    );
    let calls = service.calls(REGISTER);
    let changed: Value = serde_json::from_str(&calls[1]).unwrap();
    assert_eq!(
        changed["params"]["project_root"],
        test_absolute_path!("/tmp/new-project/")
    );
    assert_eq!(
        run_pass(&store, &service, true, NOW + 2, 100)
            .await
            .registered,
        0
    );
    assert_eq!(service.calls(REGISTER).len(), 2);
}

#[tokio::test]
async fn a_rootless_opencode_head_is_not_registered_with_a_guessed_project_root() {
    let (_scratch, store) = store("entorhinal-rootless-head");
    head_agent(&store);
    let service = Fake::default();
    assert_eq!(
        run_pass(&store, &service, true, NOW, 100).await.registered,
        0
    );
    assert!(service.calls(REGISTER).is_empty());
}

#[tokio::test]
async fn a_pi_runner_change_registers_the_same_session_under_the_new_runner() {
    let (_scratch, store) = store("entorhinal-pi-runner-change");
    let agent = "pi-head";
    store
        .register_inbox_test_head(agent, "pi", HEAD_SESSION)
        .unwrap();
    let mut binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "thalamus-pi".into(),
        harness: "pi".into(),
        native_session: HEAD_SESSION.into(),
        project_root: ROOT.into(),
        model: json!({}),
        plan: json!({}),
        plan_identity: "pi-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let service = Fake::default();
    for (runner, now) in [("thalamus-pi", NOW), ("thalamus-harness", NOW + 10)] {
        binding.runner_module = runner.into();
        let pending = store.record_runner_head_plan(&binding, now - 3).unwrap();
        assert_eq!(
            (pending.host_started_at_ms, pending.adopted_at_ms),
            (None, None)
        );
        store
            .mark_runner_head_host_started(agent, "pi-plan", now - 2)
            .unwrap();
        store
            .mark_runner_head_adopted(agent, "pi-plan", now - 1)
            .unwrap();
        assert_eq!(
            run_pass(&store, &service, true, now, 100).await.registered,
            1
        );
        let request: Value = serde_json::from_str(service.calls(REGISTER).last().unwrap()).unwrap();
        assert_eq!(
            request["params"],
            json!({
                "agent_id":agent, "ref_kind":"pi-session", "ref":HEAD_SESSION,
                "harness":"pi", "session_id":HEAD_SESSION, "project_root":ROOT, "runner":runner,
            })
        );
        assert_eq!(
            run_pass(&store, &service, true, now + 1, 100)
                .await
                .registered,
            0
        );
    }
    assert_eq!(service.calls(REGISTER).len(), 2);
}

#[tokio::test]
async fn a_runner_binding_supersedes_a_legacy_runnerless_registration_receipt() {
    let (_scratch, store) = store("entorhinal-head-new-runner");
    let agent = head_agent(&store);
    remember_head_root(&store, &agent);
    let service = Fake::default();
    let machine = store.ensure_local_machine_binding().unwrap();
    let legacy = store
        .entorhinal_head_candidates(&machine.machine_id, NOW, Some(&agent), 1)
        .unwrap()
        .pop()
        .unwrap();
    store
        .record_entorhinal_head_registration(&legacy, NOW, None)
        .unwrap();
    runner_head_binding(&store, &agent);
    assert_eq!(
        run_pass(&store, &service, true, NOW + 1, 100)
            .await
            .registered,
        1
    );
    let hosted: Value = serde_json::from_str(&service.calls(REGISTER)[0]).unwrap();
    assert_eq!(hosted["params"]["runner"], "thalamus-harness");
    assert_eq!(hosted["params"]["session_id"], HEAD_SESSION);
    assert_eq!(
        run_pass(&store, &service, true, NOW + 2, 100)
            .await
            .registered,
        0
    );
}

fn end_request(task: &str) -> String {
    format!(
        r#"{{"method":"agent.end_session","params":{{"harness":"broca","runner":"broca","session":"alfonso:{task}"}}}}"#
    )
}

#[tokio::test]
async fn completed_but_unsettled_worker_is_not_ended() {
    let (_scratch, store) = store("entorhinal-sync-unsettled");
    worker(
        &store,
        "bg_completed_unsettled",
        Worker {
            state: "completed",
            ..Default::default()
        },
    );
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(
        fake.calls(END).is_empty(),
        "a completed worker can still be revived on its session"
    );
    assert_eq!(
        store
            .entorhinal_sync_record("bg_completed_unsettled", EntorhinalSyncOp::End)
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn hourly_sweep_queues_a_session_ended_by_a_write_that_did_not_queue_it() {
    let (scratch, store) = store("entorhinal-sync-end-sweep");
    worker(
        &store,
        "bg_unqueued",
        Worker {
            state: "completed",
            ..Default::default()
        },
    );
    let fake = Fake::default();
    // The first pass runs the sweep; nothing has ended yet.
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    // Settle the worker the way a writer that skips the end queue would.
    rusqlite::Connection::open(scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE manager_task SET finalized_at=?2 WHERE background_task_id=?1",
            rusqlite::params!["bg_unqueued", NOW + 1],
        )
        .unwrap();
    run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
    assert!(
        fake.calls(END).is_empty(),
        "the minute pass reads queued ends only"
    );
    assert_eq!(
        store
            .entorhinal_sync_record("bg_unqueued", EntorhinalSyncOp::End)
            .unwrap(),
        None
    );
    run_pass(&store, &fake, true, NOW + 3_600_000, PASS_LIMIT).await;
    assert_eq!(fake.calls(END), [end_request("bg_unqueued")]);
    assert!(store
        .entorhinal_sync_record("bg_unqueued", EntorhinalSyncOp::End)
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn settled_discarded_rejected_and_reclaimed_cancelled_workers_are_ended() {
    let (_scratch, store) = store("entorhinal-sync-ended");
    for id in ["bg_e1_settled", "bg_e2_discarded", "bg_e3_rejected"] {
        worker(
            &store,
            id,
            Worker {
                state: "completed",
                finalized: true,
                ..Default::default()
            },
        );
    }
    worker(
        &store,
        "bg_e4_cancelled_reclaimed",
        Worker {
            state: "cancelled",
            terminal_reason: Some("cancelled"),
            reclaimed: true,
            ..Default::default()
        },
    );
    // Still revivable or not a runner-hosted session: none of these may end.
    worker(
        &store,
        "bg_k1_cancelled_kept",
        Worker {
            state: "cancelled",
            terminal_reason: Some("cancelled"),
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_k2_breaker",
        Worker {
            state: "cancelled",
            terminal_reason: Some("circuit_breaker"),
            reclaimed: true,
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_k3_running",
        Worker {
            state: "running",
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_k4_opencode",
        Worker {
            state: "completed",
            finalized: true,
            not_broca: true,
            ..Default::default()
        },
    );
    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let mut sent = fake.calls(END);
    sent.sort();
    assert_eq!(
        sent,
        [
            "bg_e1_settled",
            "bg_e2_discarded",
            "bg_e3_rejected",
            "bg_e4_cancelled_reclaimed"
        ]
        .map(end_request)
    );
    assert_eq!(report.ended, 4);
}

#[tokio::test]
async fn sampled_end_replies_settle_by_name_and_transient_failures_retry_durably() {
    let (_scratch, store) = store("entorhinal-sync-replies");
    let ids = [
        "bg_r1_found",
        "bg_r2_repeat",
        "bg_r3_unknown",
        "bg_r4_mismatch",
        "bg_r5_transient",
    ];
    for id in ids {
        worker(
            &store,
            id,
            Worker {
                state: "completed",
                finalized: true,
                ..Default::default()
            },
        );
    }
    let fake = Fake::default();
    fake.ends.lock().unwrap().extend([
        sample_reply(0),
        sample_reply(1),
        sample_reply(2),
        sample_reply(3),
        Err(ErrorBody::new("transport_failure", "connection reset")),
    ]);
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(fake.calls(END), ids.map(end_request));
    assert_eq!(
        (
            report.ended,
            report.not_found,
            report.runner_mismatch,
            report.retried
        ),
        (2, 1, 1, 1)
    );
    let record = |id| {
        store
            .entorhinal_sync_record(id, EntorhinalSyncOp::End)
            .unwrap()
            .unwrap()
    };
    for id in ["bg_r1_found", "bg_r2_repeat"] {
        assert_eq!(record(id).outcome.as_deref(), Some("ended"));
        assert_eq!(record(id).ended_at_ms, Some(700));
    }
    assert_eq!(
        record("bg_r3_unknown").outcome.as_deref(),
        Some("not_found")
    );
    assert_eq!(
        record("bg_r4_mismatch").outcome.as_deref(),
        Some("runner_mismatch")
    );
    assert_eq!(
        record("bg_r4_mismatch").detail.as_deref(),
        Some("recorded runner: broca")
    );
    let pending = record("bg_r5_transient");
    assert_eq!(pending.outcome, None);
    assert_eq!(pending.attempts, 1);
    let due = pending
        .retry_due_at
        .expect("a failed end waits for a retry");
    assert!(due > NOW);

    // Settled ends are never sent again, and the failed one waits until due.
    let fake = Fake::default();
    run_pass(&store, &fake, true, due - 1, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    run_pass(&store, &fake, true, due, PASS_LIMIT).await;
    assert_eq!(fake.calls(END), [end_request("bg_r5_transient")]);
    assert_eq!(record("bg_r5_transient").outcome.as_deref(), Some("ended"));
}

#[tokio::test]
async fn entorhinal_not_found_errors_settle_without_retrying_broca_not_found() {
    for method in [
        "agent.for_session",
        "agent.session_for_ref",
        END,
        "session.head",
    ] {
        let (_scratch, store) = store("entorhinal-sync-missing-binding");
        worker(
            &store,
            "bg_missing",
            Worker {
                state: "completed",
                finalized: true,
                ..Default::default()
            },
        );
        let fake = Fake {
            lookup_failure: (method != "session.head").then_some((
                method,
                "not_found",
                "no agent session is registered under this harness and session id",
            )),
            ..Default::default()
        };
        if method == "session.head" {
            fake.heads
                .lock()
                .unwrap()
                .push_back(Err(ErrorBody::new("not_found", "Broca log is unavailable")));
        }
        let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
        let record = store
            .entorhinal_sync_record("bg_missing", EntorhinalSyncOp::End)
            .unwrap()
            .unwrap();
        assert_eq!(record.attempts, 1);
        if method == "session.head" {
            assert!(record.outcome.is_none(), "a missing Broca log must retry");
            assert_eq!(report.retried, 1);
            continue;
        }
        assert_eq!(record.outcome.as_deref(), Some("not_found"), "{method}");
        assert_eq!(record.retry_due_at, None);
        assert_eq!((report.not_found, report.retried), (1, 0));
        assert_eq!(fake.calls("session.head").len(), usize::from(method == END));
        let before = fake.calls.lock().unwrap().len();
        run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
        assert_eq!(fake.calls.lock().unwrap().len(), before);
    }
}

#[tokio::test]
async fn never_finished_task_backs_off_until_seven_days_after_finalization_then_settles() {
    let (_scratch, store) = store("entorhinal-sync-unfinished-expiry");
    worker(
        &store,
        "bg_unfinished",
        Worker {
            state: "completed",
            finalized: true,
            ..Default::default()
        },
    );
    let fake = Fake {
        busy_root: Some(ROOT.into()),
        ..Default::default()
    };
    let record = || {
        store
            .entorhinal_sync_record("bg_unfinished", EntorhinalSyncOp::End)
            .unwrap()
            .unwrap()
    };
    let mut now = NOW;
    for delay in [
        60_000, 120_000, 240_000, 480_000, 960_000, 1_920_000, 3_600_000, 3_600_000,
    ] {
        let report = run_pass(&store, &fake, true, now, PASS_LIMIT).await;
        assert_eq!(report.retried, 1);
        assert_eq!(record().outcome, None);
        assert_eq!(record().retry_due_at, Some(now + delay));
        let calls = fake.calls("session.head").len();
        run_pass(&store, &fake, true, now + delay - 1, PASS_LIMIT).await;
        assert_eq!(fake.calls("session.head").len(), calls);
        now += delay;
    }
    // The fixture finalized at NOW - 6, not at the last retry's updated_at.
    let deadline = NOW - 6 + 604_800_000;
    run_pass(&store, &fake, true, deadline - 3_600_000, PASS_LIMIT).await;
    assert_eq!(record().retry_due_at, Some(deadline));
    let calls = fake.calls("session.head").len();
    run_pass(&store, &fake, true, deadline - 1, PASS_LIMIT).await;
    assert_eq!(fake.calls("session.head").len(), calls);
    let report = run_pass(&store, &fake, true, deadline, PASS_LIMIT).await;
    assert_eq!(report.session_not_finished_expired, 1);
    assert_eq!(report.retried, 0);
    assert_eq!(
        record().outcome.as_deref(),
        Some("session_not_finished_expired")
    );
    assert_eq!(record().retry_due_at, None);
    assert!(record().ended_at_ms.is_none());
    assert!(fake.calls(END).is_empty(), "a busy binding was not ended");
    let calls = fake.calls("session.head").len();
    run_pass(&store, &fake, true, deadline + 86_400_000, PASS_LIMIT).await;
    assert_eq!(fake.calls("session.head").len(), calls);
}

#[tokio::test]
async fn old_task_with_a_broca_read_error_still_retries_instead_of_expiring() {
    let (_scratch, store) = store("entorhinal-sync-old-read-error");
    worker(
        &store,
        "bg_unreadable",
        Worker {
            state: "completed",
            finalized: true,
            ..Default::default()
        },
    );
    let fake = Fake::default();
    fake.heads.lock().unwrap().push_back(Err(ErrorBody::new(
        "status_unreadable",
        "index read failed",
    )));
    let now = NOW + 8 * 86_400_000;
    let report = run_pass(&store, &fake, true, now, PASS_LIMIT).await;
    assert_eq!(
        (report.retried, report.session_not_finished_expired),
        (1, 0)
    );
    let receipt = store
        .entorhinal_sync_record("bg_unreadable", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap();
    assert_eq!(receipt.outcome, None);
    assert_eq!(receipt.retry_due_at, Some(now + 60_000));
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn unattempted_backlog_drains_oldest_first_ahead_of_due_retries_within_the_cap() {
    let (_scratch, store) = store("entorhinal-sync-oldest-backlog");
    for (id, age) in [
        ("bg_z_old", 30),
        ("bg_m_middle", 20),
        ("bg_a_new", 10),
        ("bg_retry", 40),
    ] {
        worker(
            &store,
            id,
            Worker {
                state: "completed",
                ..Default::default()
            },
        );
        store.mark_finalized(id, NOW - age).unwrap();
        store
            .discover_entorhinal_task_session(id, NOW - age)
            .unwrap();
    }
    store
        .record_entorhinal_sync_retry(
            "bg_retry",
            EntorhinalSyncOp::End,
            "session_not_finished: busy",
            NOW - 60_000,
        )
        .unwrap();
    let fake = Fake::default();
    let first = run_pass(&store, &fake, true, NOW, 2).await;
    assert_eq!(first.end_attempts, 2);
    assert_eq!(
        fake.calls(END),
        [end_request("bg_z_old"), end_request("bg_m_middle")]
    );
    let pending = store
        .entorhinal_sync_record("bg_a_new", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap();
    assert_eq!((pending.attempts, pending.retry_due_at), (0, None));
    let second = run_pass(&store, &fake, true, NOW + 1, 2).await;
    assert_eq!(second.end_attempts, 2);
    assert_eq!(
        fake.calls(END),
        ["bg_z_old", "bg_m_middle", "bg_a_new", "bg_retry"].map(end_request)
    );
    assert_eq!(
        run_pass(&store, &fake, true, NOW + 2, 2).await.end_attempts,
        0
    );
}

#[tokio::test]
async fn discovered_revivable_tasks_wait_for_finalization_not_a_retry_due_time() {
    let (_scratch, store) = store("entorhinal-sync-discovered-revivable");
    worker(
        &store,
        "bg_live",
        Worker {
            state: "completed",
            ..Default::default()
        },
    );
    store
        .discover_entorhinal_task_session("bg_live", NOW)
        .unwrap();
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(fake.calls("session.head").is_empty());
    let pending = store
        .entorhinal_sync_record("bg_live", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap();
    assert_eq!((pending.attempts, pending.retry_due_at), (0, None));
    store.mark_finalized("bg_live", NOW + 1).unwrap();
    run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    assert_eq!(fake.calls(END), [end_request("bg_live")]);
}

#[tokio::test]
async fn end_budget_is_capped_even_when_the_caller_requests_more() {
    let (_scratch, store) = store("entorhinal-sync-hard-cap");
    for index in 0..=PASS_LIMIT {
        store
            .discover_entorhinal_task_session(&format!("bg_orphan_{index:03}"), NOW)
            .unwrap();
    }
    let fake = Fake::default();
    assert_eq!(
        run_pass(&store, &fake, true, NOW, usize::MAX)
            .await
            .end_attempts,
        PASS_LIMIT
    );
    assert_eq!(fake.calls("session.head").len(), PASS_LIMIT);
    assert_eq!(
        run_pass(&store, &fake, true, NOW + 1, usize::MAX)
            .await
            .end_attempts,
        1
    );
}

#[tokio::test]
async fn future_retry_due_blocks_broca_heads_in_every_end_queue_even_after_rediscovery() {
    for path in ["worker", "orphan", "ephemeral"] {
        let (_scratch, store) = store("entorhinal-sync-future-retry");
        head_agent(&store);
        let session = if path == "ephemeral" {
            "alfonso:sidekick-wait"
        } else {
            "alfonso:bg_wait"
        };
        if path == "worker" {
            worker(
                &store,
                "bg_wait",
                Worker {
                    state: "completed",
                    finalized: true,
                    ..Default::default()
                },
            );
        }
        if path == "ephemeral" {
            record_registration(&store, "sidekick", session, NOW - 5);
            mark_run_finished(&store, session, NOW - 4);
            store
                .record_entorhinal_ephemeral_retry(session, "status_unreadable: read failed", NOW)
                .unwrap();
        } else {
            store
                .record_entorhinal_sync_retry(
                    "bg_wait",
                    EntorhinalSyncOp::End,
                    "status_unreadable: read failed",
                    NOW,
                )
                .unwrap();
        }
        let fake = Fake {
            open_advertised: true,
            ..Default::default()
        };
        for now in [NOW, NOW + 59_999] {
            pages(
                &fake,
                vec![synthetic_page(vec![synthetic_binding(session)], None)],
            );
            assert_eq!(
                run_pass(&store, &fake, true, now, PASS_LIMIT)
                    .await
                    .end_attempts,
                0,
                "{path}"
            );
            assert!(fake.calls("session.head").is_empty(), "{path}");
        }
        run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
        assert_eq!(fake.calls("session.head").len(), 1, "{path}");
        assert_eq!(fake.calls(END), [end_session_request(session)], "{path}");
    }
}

#[tokio::test]
async fn exact_empty_head_reply_and_absent_last_run_end_immediately_as_no_run() {
    let empty: Value = cortexkit_role_llm_runner::wire::read_reply(br#"{"result":{}}"#).unwrap();
    assert_eq!(empty, json!({}));
    for head in [
        empty,
        json!({"lineage_id":"lin-without-a-run"}),
        json!({"last_run_state":null}),
    ] {
        assert_eq!(
            crate::entorhinal_sessions::broca_head_finished(&head).unwrap(),
            BrocaSessionEndState::NoRun
        );
        let (_scratch, store) = store("entorhinal-sync-empty-head");
        worker(
            &store,
            "bg_no_run",
            Worker {
                state: "completed",
                finalized: true,
                ..Default::default()
            },
        );
        let fake = Fake::default();
        fake.heads.lock().unwrap().push_back(Ok(head));
        let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
        assert_eq!((report.no_run, report.ended, report.retried), (1, 1, 0));
        assert_eq!(fake.calls(END), [end_request("bg_no_run")]);
        let receipt = store
            .entorhinal_sync_record("bg_no_run", EntorhinalSyncOp::End)
            .unwrap()
            .unwrap();
        assert_eq!(receipt.outcome.as_deref(), Some("ended"));
        assert_eq!(receipt.detail.as_deref(), Some("no_run"));
        assert_eq!(receipt.retry_due_at, None);
    }
}

#[tokio::test]
async fn nothing_is_sent_or_recorded_before_entorhinal_advertises_session_ends() {
    let (_scratch, store) = store("entorhinal-sync-gate");
    head_agent(&store);
    worker(
        &store,
        "bg_g1_settled",
        Worker {
            state: "completed",
            finalized: true,
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_g2_revivable",
        Worker {
            state: "completed",
            bind_root: Some(ROOT),
            ..Default::default()
        },
    );
    let fake = Fake::default();
    assert_eq!(
        run_pass(&store, &fake, false, NOW, PASS_LIMIT).await,
        PassReport::default()
    );
    assert!(fake.calls.lock().unwrap().is_empty());
    // Finalizing queued the settled worker's end with no attempt; the pass
    // must leave that row as it was.
    assert_eq!(
        store
            .entorhinal_sync_record("bg_g1_settled", EntorhinalSyncOp::End)
            .unwrap(),
        Some(EntorhinalSyncRecord {
            outcome: None,
            ended_at_ms: None,
            detail: None,
            attempts: 0,
            retry_due_at: None,
        })
    );
    assert_eq!(
        store
            .entorhinal_sync_record("bg_g2_revivable", EntorhinalSyncOp::Runner)
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn already_revived_negatively_cached_worker_registers_on_next_sync_and_ends_old_session() {
    use crate::entorhinal_sessions::{Advertised, BrocaRegistrations};
    let (_scratch, store) = store("entorhinal-revived-sync");
    prefrontal_core_store::agent_details_fixtures::seed(&store).unwrap();
    let fresh = "bg_revived-context-revival-run-sid-before-2";
    let bound = format!("alfonso:{fresh}");
    let sessions = BrocaRegistrations::default();
    let fake = Fake {
        binding_root: Some(test_absolute_path!("/fixture").into()),
        ..Default::default()
    };
    let identity = crate::llm_runner_consumer::bind_identity(
        std::path::Path::new(test_absolute_path!("/fixture")),
        fresh,
    );
    sessions
        .before_send_using(
            Some(&store),
            &identity,
            std::path::Path::new(test_absolute_path!("/fixture")),
            &fake,
            Advertised { network: false },
            None,
        )
        .await;
    assert_eq!(sessions.unattributed_counts().get("oneshot"), Some(&1));
    assert!(fake.calls(REGISTER).is_empty());

    prefrontal_core_store::agent_details_fixtures::seed_legacy_revived(&store).unwrap();
    // Keep the legacy row shape, but use the same native root as the fake runner.
    #[cfg(windows)]
    rusqlite::Connection::open(_scratch.path().join("store.sqlite"))
        .unwrap()
        .execute(
            "UPDATE manager_task SET substrate_run_json = json_set(substrate_run_json, '$.last_send.project_root', ?1) WHERE background_task_id = 'bg_revived'",
            [test_absolute_path!("/fixture")],
        )
        .unwrap();
    runner_backfill_done(&store);
    // Reproduce a worker revived before session history and retirement queues
    // were recorded, with a settled runner-backfill receipt for the old task.
    store
        .record_entorhinal_sync_outcome(
            "bg_revived",
            EntorhinalSyncOp::Runner,
            &EntorhinalSyncOutcome::Registered,
            None,
            NOW - 10,
        )
        .unwrap();
    let reply = crate::agent_details::build(
        &store,
        json!({"agentId":"agent_ffffffff"}),
        NOW,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    assert!(reply["running"][0].get("session").is_none());
    sessions
        .before_send_using(
            Some(&store),
            &identity,
            std::path::Path::new(test_absolute_path!("/fixture")),
            &fake,
            Advertised { network: false },
            None,
        )
        .await;
    assert!(
        fake.calls(REGISTER).is_empty(),
        "the send cache is still negative"
    );

    let report = run_pass(&store, &fake, true, NOW, 20).await;
    assert_eq!(report.registered, 1, "{report:?}");
    assert!(store.agent_work_session_registered(&bound).unwrap());
    let reply = crate::agent_details::build(
        &store,
        json!({"agentId":"agent_ffffffff"}),
        NOW,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    for section in ["work", "running"] {
        let row = &reply[section][0];
        assert_eq!(
            row["session"],
            json!({"runner":"broca","harness":"broca","session":bound})
        );
        assert_eq!(
            row["session"]["session"],
            row["executions"].as_array().unwrap().last().unwrap()["session"]
        );
    }
    let ended = fake.calls(END);
    assert!(ended.contains(&end_session_request("alfonso:bg_revived")));
    assert!(!ended.iter().any(|call| call.contains(fresh)));
    assert!(!fake
        .calls("session.head")
        .iter()
        .any(|call| call.contains(fresh)));
    let registered = fake.calls(REGISTER).len();
    run_pass(&store, &fake, true, NOW + 1, 20).await;
    assert_eq!(fake.calls(REGISTER).len(), registered);
    assert_eq!(fake.calls(END).len(), ended.len());
}

#[tokio::test]
async fn runner_backfill_reregisters_only_revivable_workers_and_runs_once() {
    let (_scratch, store) = store("entorhinal-sync-backfill");
    let agent = head_agent(&store);
    worker(
        &store,
        "bg_b1_revivable",
        Worker {
            // Failed but unsettled: a follow-up revives it on the same session.
            state: "error",
            bind_root: Some(ROOT),
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_b2_settled",
        Worker {
            state: "completed",
            finalized: true,
            bind_root: Some(ROOT),
            ..Default::default()
        },
    );
    worker(
        &store,
        "bg_b3_no_root",
        Worker {
            state: "running",
            ..Default::default()
        },
    );
    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let session = "alfonso:bg_b1_revivable";
    let reference = crate::session_ref::broca("broca", session);
    assert_eq!(
        fake.calls(REGISTER),
        [format!(
            r#"{{"method":"agent.register_session","params":{{"agent_id":"{agent}","harness":"broca","project_root":"{ROOT}","ref":"{reference}","ref_kind":"broca-session","runner":"broca","session_id":"{session}"}}}}"#
        )],
        "a registration reopens an ended binding, so the settled worker is never registered"
    );
    // The settled worker is ended instead, and its end request names the runner.
    assert_eq!(fake.calls(END), [end_request("bg_b2_settled")]);
    assert_eq!(
        store
            .entorhinal_sync_record("bg_b3_no_root", EntorhinalSyncOp::Runner)
            .unwrap()
            .unwrap()
            .detail
            .as_deref(),
        Some("no recorded bind root")
    );
    assert!(report.runner_backfill_completed);

    // Once complete, later revivable workers register with the runner on their
    // own sends; the backfill never runs again.
    worker(
        &store,
        "bg_b4_later",
        Worker {
            // Failed but unsettled: a follow-up revives it on the same session.
            state: "error",
            bind_root: Some(ROOT),
            ..Default::default()
        },
    );
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    assert!(fake.calls(REGISTER).is_empty());
}

#[tokio::test]
async fn runner_backfill_registers_the_recorded_plans_network_reach_once_advertised() {
    let (_scratch, store) = store("entorhinal-sync-network");
    head_agent(&store);
    let granting = json!({"composition":{"providers":[
        {"provider":"aft","tools":[{"name":"bash","capabilities":["shell.exec/v1"]}]}
    ]}});
    let confined = json!({"composition":{"providers":[
        {"provider":"aft","tools":[{"name":"read","capabilities":["code.read/v1"]}]}
    ]}});
    for (id, plan) in [
        ("bg_n1_shell", Some(&granting)),
        ("bg_n2_read_only", Some(&confined)),
        ("bg_n3_no_recorded_plan", None),
    ] {
        worker(
            &store,
            id,
            Worker {
                state: "error",
                bind_root: Some(ROOT),
                plan,
                ..Default::default()
            },
        );
    }
    let fake = Fake {
        network_advertised: true,
        ..Default::default()
    };
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let networks: Vec<(String, Value)> = fake
        .calls(REGISTER)
        .iter()
        .map(|bytes| {
            let wire: Value = serde_json::from_str(bytes).unwrap();
            (
                wire["params"]["session_id"].as_str().unwrap().to_owned(),
                wire["params"]["network"].clone(),
            )
        })
        .collect();
    assert_eq!(
        networks,
        [
            ("alfonso:bg_n1_shell".to_owned(), json!("yes")),
            ("alfonso:bg_n2_read_only".to_owned(), json!("no")),
            (
                "alfonso:bg_n3_no_recorded_plan".to_owned(),
                json!("unknown")
            ),
        ]
    );
}

// ---------------------------------------------------------------------------
// Short-lived sessions: sidekick, gather and consult seats.

fn end_session_request(session: &str) -> String {
    format!(
        r#"{{"method":"agent.end_session","params":{{"harness":"broca","runner":"broca","session":"{session}"}}}}"#
    )
}

#[tokio::test]
async fn sidekick_sessions_end_once_their_run_finishes_or_their_process_is_gone() {
    let (_scratch, store) = store("entorhinal-sync-sidekick");
    for session in ["sidekick-running", "sidekick-finished"] {
        record_registration(&store, "sidekick", session, NOW - 5);
    }
    mark_run_finished(&store, "sidekick-finished", NOW - 4);
    // Recorded under another core process's token, so the sync treats its
    // call as over.
    store
        .record_entorhinal_ephemeral_session(
            "alfonso:sidekick-earlier",
            EphemeralSessionKind::Sidekick,
            "earlier-process",
            NOW - 6,
        )
        .unwrap();
    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(
        fake.calls(END),
        [
            end_session_request("alfonso:sidekick-earlier"),
            end_session_request("alfonso:sidekick-finished"),
        ],
        "a sidekick session whose call is still running stays open"
    );
    assert_eq!(report.ended, 2);
    assert_eq!(
        store
            .entorhinal_ephemeral_record("alfonso:sidekick-finished")
            .unwrap()
            .unwrap()
            .outcome
            .as_deref(),
        Some("ended")
    );
    // Settled ends are not sent again.
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn gather_sessions_end_when_their_run_finishes_and_finished_older_gathers_are_backfilled() {
    let (_scratch, store) = store("entorhinal-sync-gather");
    // Earlier gathers, known only from their observation rows.
    store
        .start_observe_run(
            "gather",
            "gather-old-done",
            "alfonso:gather-old-done",
            ROOT,
            "m",
            1,
        )
        .unwrap();
    store
        .finish_observe_run("gather", "gather-old-done", "ok", 2, "{}")
        .unwrap();
    store
        .start_observe_run(
            "gather",
            "gather-old-running",
            "alfonso:gather-old-running",
            ROOT,
            "m",
            1,
        )
        .unwrap();
    for session in ["gather-running", "gather-finished"] {
        record_registration(&store, "gather", session, NOW - 5);
    }
    mark_run_finished(&store, "alfonso:gather-finished", NOW - 4);
    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(
        report.ephemeral_backfilled, 1,
        "only the finished earlier gather"
    );
    let mut sent = fake.calls(END);
    sent.sort();
    assert_eq!(
        sent,
        [
            end_session_request("alfonso:gather-finished"),
            end_session_request("alfonso:gather-old-done"),
        ],
        "running gathers stay open; an earlier gather still marked running is not guessed finished"
    );
}

fn consult_with_seat(store: &AlfonsoCoreStore, consult_id: &str, session: &str) {
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::types::{
        ConsultPhase, CreateConsultInput, PrepareLlmAttemptInput,
    };
    let input = CreateConsultInput {
        consult_id: consult_id.into(),
        caller_kind: "primary".into(),
        caller_session: Some(HEAD_SESSION.into()),
        caller_directory: ROOT.into(),
        prompt_json: json!({ "prompt": "review" }).to_string(),
        panel_context: None,
        resolved_scope_json: json!({ "root": ROOT }).to_string(),
        roster_json: json!([{ "model": "mock/member", "promptParams": {} }]).to_string(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: json!(["mock/member"]).to_string(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        evidence_head_sha: String::new(),
        evidence_ref: None,
        evidence_includes_json: "[]".into(),
        spec_draft_snapshot: None,
    };
    store
        .create_consult_with_project_identity(
            &input,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                ROOT.to_string(),
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
        .unwrap();
    let payload = json!({ "model": { "provider": "mock", "model": "member" } }).to_string();
    store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: format!("{consult_id}-attempt"),
                consult_id: consult_id.into(),
                phase: ConsultPhase::Classify,
                round: -1,
                subject_key: "seat".into(),
                attempt_n: 1,
                input_evidence_watermark: 0,
                payload_digest: prefrontal_core::consult::evidence::payload_digest(&payload)
                    .unwrap(),
                send_payload_json: payload,
                registry_context_json: None,
                session_id: session.into(),
                send_id: format!("send-{consult_id}"),
                next_action_at: 1,
            },
            1,
        )
        .unwrap();
}

fn finish_consult(store: &AlfonsoCoreStore, consult_id: &str) {
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::consult::types::ConsultPhase;
    let consult = store.get_consult(consult_id).unwrap().unwrap();
    let phase = ConsultPhase::parse(consult.phase.token()).unwrap();
    store
        .terminalize_consult_silent(
            consult_id,
            phase,
            consult.phase_epoch,
            ConsultPhase::Failed,
            "test",
            NOW - 1,
        )
        .unwrap();
}

#[tokio::test]
async fn consult_seat_sessions_end_only_when_their_consult_is_over() {
    let (_scratch, store) = store("entorhinal-sync-consult");
    consult_with_seat(&store, "consult-live", "consult-live-seat");
    record_registration(&store, "consult", "consult-live-seat", NOW - 5);
    // An earlier consult that is already over: the backfill takes its seat
    // session from the attempt row.
    consult_with_seat(&store, "consult-over", "consult-over-seat");
    finish_consult(&store, "consult-over");

    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(
        report.ephemeral_backfilled, 1,
        "the live seat was already recorded"
    );
    assert_eq!(
        fake.calls(END),
        [end_session_request("alfonso:consult-over-seat")],
        "a seat whose attempt is still in flight stays open while its consult runs"
    );

    finish_consult(&store, "consult-live");
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    assert_eq!(
        fake.calls(END),
        [end_session_request("alfonso:consult-live-seat")]
    );
}

/// A campaign's consult lives for days and opens new seat sessions every
/// round. A seat's binding ends once its attempt is finished and no later
/// attempt can use the session again: only the next round's seat for the same
/// slot subject may continue an answered fanout session, so an answered
/// round-0 seat stays open only until round 1 has answered for its subject or
/// the consult has moved past round 1.
#[tokio::test]
async fn finished_consult_seat_sessions_end_while_their_consult_still_runs() {
    let (scratch, store) = store("entorhinal-sync-consult-rounds");
    // The long consult is at round 2 and still running.
    consult_with_seat(&store, "consult-long", "long-classify");
    let seats = [
        ("fanout", 0, "slot0:a", "long-r0-slot0", "replied"),
        ("fanout", 0, "slot1:b", "long-r0-slot1", "replied"),
        ("merge", 0, "spec-aggregator", "long-merge-r0", "replied"),
        ("fanout", 1, "slot0:a", "long-r1-slot0", "replied"),
        ("fanout", 1, "slot1:b", "long-r1-slot1", "failed"),
        ("fanout", 2, "slot0:a", "long-r2-slot0", "sent"),
    ];
    // A second consult still at round 1: its round-0 slot0 seat has a round-1
    // answer (in a fresh session), while round 1 has not answered for slot1,
    // so a retry there may still continue the round-0 slot1 session.
    consult_with_seat(&store, "consult-mid", "mid-classify");
    let mid = [
        ("fanout", 0, "slot0:a", "mid-r0-slot0", "replied"),
        ("fanout", 0, "slot1:b", "mid-r0-slot1", "replied"),
        ("fanout", 1, "slot0:a", "mid-r1-slot0", "replied"),
        ("fanout", 1, "slot1:b", "mid-r1-slot1", "failed"),
    ];
    // Later attempts are copies of each consult's classify attempt with their
    // own phase, round, subject and session; preparing them through the store
    // would need each consult to walk through every phase first.
    let db = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
    for (consult, attempts) in [("consult-long", &seats[..]), ("consult-mid", &mid[..])] {
        for (phase, round, subject, session, state) in attempts {
            db.execute(
                "INSERT INTO llm_attempt (attempt_id, consult_id, consult_kind, phase, round,
                   subject_key, attempt_n, phase_epoch, payload_digest,
                   session_id, send_id, state, next_action_at, created_at, settled_at)
                 SELECT ?3, consult_id, consult_kind, ?2, ?4, ?5, 1, phase_epoch,
                    payload_digest, ?3, 'send-' || ?3, ?6,
                    next_action_at, created_at, 1
                 FROM llm_attempt WHERE attempt_id = ?1 || '-attempt'",
                rusqlite::params![consult, phase, session, round, subject, state],
            )
            .unwrap();
            db.execute(
                "INSERT INTO llm_attempt_body (attempt_id, send_payload_json)
                 SELECT ?2, send_payload_json FROM llm_attempt_body WHERE attempt_id = ?1 || '-attempt'",
                rusqlite::params![consult, session],
            )
            .unwrap();
        }
    }
    db.execute(
        "UPDATE llm_attempt SET state='replied', settled_at=1
         WHERE session_id IN ('long-classify', 'mid-classify')",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE consult SET phase='fanout', round=2 WHERE consult_id='consult-long'",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE consult SET phase='fanout', round=1 WHERE consult_id='consult-mid'",
        [],
    )
    .unwrap();
    let sessions = ["long-classify", "mid-classify"]
        .into_iter()
        .chain(seats.iter().chain(mid.iter()).map(|seat| seat.3))
        .collect::<Vec<_>>();
    for session in &sessions {
        record_registration(&store, "consult", session, NOW - 5);
    }

    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let mut ended = fake.calls(END);
    ended.sort();
    let mut expected = [
        "alfonso:long-classify",
        "alfonso:long-r0-slot0",
        "alfonso:long-r0-slot1",
        "alfonso:long-merge-r0",
        "alfonso:long-r1-slot1",
        "alfonso:mid-classify",
        "alfonso:mid-r0-slot0",
        "alfonso:mid-r1-slot1",
    ]
    .map(end_session_request);
    expected.sort();
    assert_eq!(
        ended, expected,
        "finished seats end; the round-1 answer, the in-flight round-2 seat and the \
         round-0 seat a round-1 retry may continue stay open"
    );

    // The consult-over rule still ends the rest once each consult is over.
    finish_consult(&store, "consult-long");
    finish_consult(&store, "consult-mid");
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    let mut ended = fake.calls(END);
    ended.sort();
    let mut expected = [
        "alfonso:long-r1-slot0",
        "alfonso:long-r2-slot0",
        "alfonso:mid-r0-slot1",
        "alfonso:mid-r1-slot0",
    ]
    .map(end_session_request);
    expected.sort();
    assert_eq!(ended, expected);
}

#[tokio::test]
async fn a_failed_ephemeral_end_is_retried_when_due_and_a_new_registration_reopens_it() {
    let (_scratch, store) = store("entorhinal-sync-ephemeral-retry");
    record_registration(&store, "gather", "gather-retry", NOW - 5);
    mark_run_finished(&store, "gather-retry", NOW - 4);
    let fake = Fake::default();
    fake.ends
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("timeout", "slow")));
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let pending = store
        .entorhinal_ephemeral_record("alfonso:gather-retry")
        .unwrap()
        .unwrap();
    assert_eq!((pending.outcome, pending.attempts), (None, 1));
    let due = pending.retry_due_at.unwrap();
    let fake = Fake::default();
    run_pass(&store, &fake, true, due - 1, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    run_pass(&store, &fake, true, due, PASS_LIMIT).await;
    assert_eq!(fake.calls(END).len(), 1);
    // Recording the session again (as a repeat registration does) clears the
    // settled outcome, so it is ended again once the new run is over.
    record_registration(&store, "gather", "gather-retry", due + 1);
    assert_eq!(
        store
            .entorhinal_ephemeral_record("alfonso:gather-retry")
            .unwrap()
            .unwrap()
            .outcome,
        None
    );
}

#[tokio::test]
async fn an_overlong_ephemeral_session_id_settles_on_the_first_lookup_refusal() {
    let (_scratch, store) = store("entorhinal-sync-refused-id");
    let session = format!("alfonso:consult-{}", "k".repeat(300));
    store
        .record_entorhinal_ephemeral_session(
            &session,
            EphemeralSessionKind::Consult,
            "backfill",
            NOW - 1,
        )
        .unwrap();
    let fake = Fake::default();

    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let row = store
        .entorhinal_ephemeral_record(&session)
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.outcome.as_deref(), row.attempts, row.retry_due_at),
        (Some("not_found"), 1, None)
    );
    assert_eq!(
        row.detail.as_deref(),
        Some("invalid_request: session_id must be 1 to 256 bytes")
    );
    assert_eq!((report.not_found, report.retried), (1, 0));

    run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
    assert_eq!(fake.calls("agent.for_session").len(), 1);
    assert!(fake.calls("session.head").is_empty());
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn unrelated_invalid_requests_do_not_settle_an_ephemeral_end() {
    for (method, message) in [
        ("agent.for_session", "harness must be nonempty"),
        ("agent.session_for_ref", "session_id must be 1 to 256 bytes"),
    ] {
        let (_scratch, store) = store("entorhinal-sync-other-invalid-request");
        record_registration(&store, "sidekick", "sidekick-retry", NOW - 2);
        mark_run_finished(&store, "sidekick-retry", NOW - 1);
        let fake = Fake {
            lookup_failure: Some((method, "invalid_request", message)),
            ..Default::default()
        };
        for now in [NOW, NOW + 60_000] {
            let report = run_pass(&store, &fake, true, now, PASS_LIMIT).await;
            assert_eq!(report.retried, 1, "{method}: {message}");
        }
        let row = store
            .entorhinal_ephemeral_record("alfonso:sidekick-retry")
            .unwrap()
            .unwrap();
        assert_eq!((row.outcome, row.attempts), (None, 2));
    }
}

#[tokio::test]
async fn an_ephemeral_end_expires_once_seven_days_after_finish_and_logs_it() {
    let (_scratch, store) = store("entorhinal-sync-ephemeral-expiry");
    record_registration(&store, "sidekick", "sidekick-stuck", 1);
    mark_run_finished(&store, "sidekick-stuck", NOW);
    let fake = Fake {
        busy_root: Some(ROOT.to_owned()),
        ..Default::default()
    };
    let log = crate::log_capture::LogCapture::default();
    let _capture = tracing::subscriber::set_default(log.clone());
    let expiry = NOW + 7 * 24 * 60 * 60_000;
    let record = || {
        store
            .entorhinal_ephemeral_record("alfonso:sidekick-stuck")
            .unwrap()
            .unwrap()
    };
    let expiry_logs = || {
        log.entries()
            .into_iter()
            .filter(|(level, fields)| {
                *level == tracing::Level::WARN
                    && fields.contains("session=alfonso:sidekick-stuck")
                    && fields.contains("Entorhinal binding may still be open")
            })
            .count()
    };

    run_pass(&store, &fake, true, expiry - 60_000, PASS_LIMIT).await;
    assert_eq!(
        (record().outcome, record().retry_due_at),
        (None, Some(expiry))
    );
    assert_eq!(expiry_logs(), 0);

    run_pass(&store, &fake, true, expiry, PASS_LIMIT).await;
    let settled = record();
    assert_eq!(
        (
            settled.outcome.as_deref(),
            settled.attempts,
            settled.retry_due_at
        ),
        (Some("not_found"), 2, None)
    );
    assert!(settled.detail.as_deref().unwrap().starts_with(
        "end_retry_expired: seven-day limit reached; last error: session_not_finished:"
    ));
    assert_eq!(expiry_logs(), 1);

    run_pass(&store, &fake, true, expiry + 60 * 60_000, PASS_LIMIT).await;
    assert_eq!(fake.calls("session.head").len(), 2);
    assert!(fake.calls(END).is_empty());
    assert_eq!(expiry_logs(), 1);
}

#[tokio::test]
async fn the_ephemeral_end_queue_drains_a_seeded_backlog_at_the_pass_budget() {
    let (_scratch, store) = store("entorhinal-sync-legacy-backlog");
    let now = NOW + 8 * 24 * 60 * 60_000;
    let errors = [
        (
            format!("alfonso:consult-{}", "x".repeat(300)),
            "invalid_request: session_id must be 1 to 256 bytes",
        ),
        (
            format!("alfonso:consult-{}", "y".repeat(300)),
            "invalid_request: session_id must be 1 to 256 bytes",
        ),
        (
            "alfonso:consult-unreadable".to_owned(),
            "status_unreadable: session.head: handler error open_failed",
        ),
        ("alfonso:consult-timeout".to_owned(), "timeout: parked host"),
    ];
    let fake = Fake::default();
    for (offset, (session, error)) in errors.iter().enumerate() {
        store
            .record_entorhinal_ephemeral_session(
                session,
                EphemeralSessionKind::Consult,
                "backfill",
                NOW + offset as i64,
            )
            .unwrap();
        store
            .record_entorhinal_ephemeral_retry(session, error, now - 60_000)
            .unwrap();
    }
    fake.heads.lock().unwrap().extend([
        Err(ErrorBody::new(
            "status_unreadable",
            "session.head: handler error open_failed",
        )),
        Err(ErrorBody::new("timeout", "parked host")),
    ]);
    record_registration(&store, "sidekick", "sidekick-healthy", now - 2);
    mark_run_finished(&store, "sidekick-healthy", now - 1);

    for (offset, attempts) in [2, 2, 1, 0].into_iter().enumerate() {
        let report = run_pass(&store, &fake, true, now + offset as i64, 2).await;
        assert_eq!((report.end_attempts, report.retried), (attempts, 0));
    }
    for ((session, error), expired) in errors.into_iter().zip([false, false, true, true]) {
        let row = store
            .entorhinal_ephemeral_record(&session)
            .unwrap()
            .unwrap();
        assert_eq!(
            (row.outcome.as_deref(), row.attempts, row.retry_due_at),
            (Some("not_found"), 2, None)
        );
        let detail = row.detail.unwrap();
        assert!(detail.ends_with(error));
        assert_eq!(detail.starts_with("end_retry_expired:"), expired);
    }
    assert_eq!(fake.calls("agent.for_session").len(), 5);
    assert_eq!(
        fake.calls(END),
        [end_session_request("alfonso:sidekick-healthy")]
    );
}

#[tokio::test]
async fn ephemeral_backfill_only_queues_bind_ids_within_the_byte_limit() {
    let (_scratch, store) = store("entorhinal-sync-backfill-bytes");
    let max_seat = "é".repeat(124);
    let oversize_seat = "é".repeat(125);
    consult_with_seat(&store, "consult-max", &max_seat);
    consult_with_seat(&store, "consult-oversize", &oversize_seat);
    finish_consult(&store, "consult-max");
    finish_consult(&store, "consult-oversize");
    let oversize_gather = format!("alfonso:gather-{}", "x".repeat(256));
    store
        .start_observe_run("gather", "gather-oversize", &oversize_gather, ROOT, "m", 1)
        .unwrap();
    store
        .finish_observe_run("gather", "gather-oversize", "ok", 2, "{}")
        .unwrap();

    let fake = Fake::default();
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(report.ephemeral_backfilled, 1);
    assert_eq!(
        fake.calls(END),
        [end_session_request(&bind_session(&max_seat))]
    );
    for session in [bind_session(&oversize_seat), oversize_gather] {
        assert!(store
            .entorhinal_ephemeral_record(&session)
            .unwrap()
            .is_none());
    }
}

fn sampled_pages() -> Vec<Value> {
    serde_json::from_str::<Vec<Value>>(PAGE_SAMPLES)
        .unwrap()
        .into_iter()
        .map(|sample| sample["reply"].clone())
        .collect()
}

/// Synthetic core names on an otherwise unchanged served list row.
fn synthetic_binding(session: &str) -> Value {
    let mut row = sampled_pages()[0]["result"]["sessions"][0].clone();
    row["session"] = json!(session);
    row
}

/// Synthetic list contents with the served page envelope and cursor field.
fn synthetic_page(rows: Vec<Value>, cursor: Option<&str>) -> Value {
    json!({"result":{"incarnation":"0123456789abcdef","sessions":rows,"next_cursor":cursor}})
}

fn pages(fake: &Fake, replies: Vec<Value>) {
    fake.pages.lock().unwrap().extend(
        replies
            .into_iter()
            .map(|reply| Ok(serde_json::to_vec(&reply).unwrap())),
    );
}

const STALE_HEAD_NOW: i64 = 3 * 24 * 60 * 60 * 1000;

fn runnerless_head_row(session: &str) -> Value {
    json!({
        "harness":"opencode2", "ref_kind":"opencode2-session", "ref":session,
        "session":session, "runner":null, "project_root":ROOT,
        "ended_at_ms":null, "registered_at_ms":1,
    })
}

fn runnerless_row(harness: &str, ref_kind: &str, session_ref: &str, session: &str) -> Value {
    let mut row = runnerless_head_row(session);
    row["harness"] = json!(harness);
    row["ref_kind"] = json!(ref_kind);
    row["ref"] = json!(session_ref);
    row
}

fn with_runner(mut row: Value) -> Value {
    row["runner"] = json!("thalamus-harness");
    row
}

fn call_params(fake: &Fake, method: &str) -> Vec<Value> {
    fake.calls(method)
        .iter()
        .map(|call| serde_json::from_str::<Value>(call).unwrap()["params"].clone())
        .collect()
}

#[tokio::test]
async fn runnerless_history_ends_any_ref_kind_without_a_probe() {
    for (harness, kind, session_ref, session, role) in [
        ("opencode", "opencode-session", "old", "old", "head"),
        (
            "broca",
            "broca-session",
            "native",
            "alfonso:bg_old",
            "delegated",
        ),
        ("pi", "pi-session", "old-pi", "old-pi", "head"),
        ("future", "other-kind", "native", "legacy", "head"),
    ] {
        let (_scratch, store) = store("entorhinal-runnerless-history");
        head_agent(&store);
        let fake = Fake {
            open_advertised: true,
            ..Default::default()
        };
        let mut history = runnerless_row(harness, kind, session_ref, session);
        history["role"] = json!(role);
        let first = synthetic_page(vec![history], Some("next"));
        let second = synthetic_page(vec![with_runner(runnerless_head_row(HEAD_SESSION))], None);
        pages(&fake, vec![first.clone(), second.clone(), first, second]);

        run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

        assert_eq!(
            call_params(&fake, END),
            [json!({
                "harness":harness, "if_runnerless":true, "session":session,
            })]
        );
        assert!(fake.calls(REGISTER).is_empty());
        assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
        assert!(fake.other_head_checks.lock().unwrap().is_empty());
        assert!(
            fake.calls("session.head").is_empty(),
            "the worker queue must not probe history either"
        );
    }
}

#[tokio::test]
async fn runnerless_history_leaves_held_remote_recent_and_assigned_rows_alone() {
    let (_scratch, store) = store("entorhinal-runnerless-history-fences");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let mut held = runnerless_head_row("held");
    held["heldOn"] = json!(null);
    let mut remote = runnerless_head_row("remote");
    remote["machine"] = json!("another-machine");
    let mut recent = runnerless_head_row("recent");
    recent["registered_at_ms"] = json!(STALE_HEAD_NOW - RUNNERLESS_HEAD_MIN_AGE_MS);
    let mut ended = runnerless_head_row("ended");
    ended["ended_at_ms"] = json!(2);
    let mut missing_runner = runnerless_head_row("unknown-runner");
    missing_runner.as_object_mut().unwrap().remove("runner");
    let page = synthetic_page(
        vec![
            held,
            remote,
            recent,
            ended,
            missing_runner,
            runnerless_head_row("history"),
            with_runner(runnerless_head_row(HEAD_SESSION)),
        ],
        None,
    );
    pages(&fake, vec![page; 8]);

    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

    assert_eq!(
        call_params(&fake, END),
        [json!({
            "harness":"opencode2", "if_runnerless":true, "session":"history",
        })]
    );
    assert!(fake.calls(REGISTER).is_empty());
    assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
    assert!(fake.other_head_checks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runnerless_history_requires_a_runner_backed_head_on_the_recheck() {
    let (_scratch, store) = store("entorhinal-runnerless-history-lost-head");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let history = runnerless_row("opencode", "opencode-session", "old", "old");
    pages(
        &fake,
        vec![
            synthetic_page(
                vec![
                    history.clone(),
                    with_runner(runnerless_head_row(HEAD_SESSION)),
                ],
                None,
            ),
            synthetic_page(vec![history], None),
        ],
    );

    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

    assert_eq!(fake.calls("agent.sessions").len(), 2);
    assert!(fake.calls(END).is_empty());
    assert!(fake.calls(REGISTER).is_empty());
}

#[tokio::test]
async fn runnerless_history_respects_the_head_pass_limit() {
    let (_scratch, store) = store("entorhinal-runnerless-history-limit");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let listing = synthetic_page(
        vec![
            runnerless_row("opencode", "opencode-session", "old", "old"),
            runnerless_row("opencode", "opencode-session", "older", "older"),
            with_runner(runnerless_head_row(HEAD_SESSION)),
        ],
        None,
    );
    pages(&fake, vec![listing.clone(), listing.clone(), listing]);

    run_pass(&store, &fake, true, STALE_HEAD_NOW, 1).await;

    assert_eq!(fake.calls("agent.sessions").len(), 2);
    assert_eq!(fake.calls(END).len(), 1);
}

#[tokio::test]
async fn runnerless_legacy_opencode_only_head_is_left_open() {
    let (_scratch, store) = store("entorhinal-runnerless-opencode-legacy");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    pages(
        &fake,
        vec![synthetic_page(
            vec![runnerless_row(
                "opencode",
                "opencode-session",
                "legacy",
                "legacy",
            )],
            None,
        )],
    );

    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

    assert!(fake.calls(END).is_empty());
    assert!(fake.calls(REGISTER).is_empty());
    assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
    assert!(fake.other_head_checks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runnerless_opencode2_only_head_is_registered_when_held() {
    let (_scratch, store) = store("entorhinal-runnerless-head-held");
    let agent = head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        opencode2_head_held: Some(Ok(true)),
        ..Default::default()
    };
    let page = synthetic_page(vec![runnerless_head_row(HEAD_SESSION)], None);
    pages(&fake, vec![page.clone(), page]);

    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

    assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
    assert_eq!(
        call_params(&fake, REGISTER),
        [json!({
            "agent_id":agent, "harness":"opencode2", "ref_kind":"opencode2-session",
            "ref":HEAD_SESSION, "session_id":HEAD_SESSION,
            "runner":"thalamus-harness",
        })]
    );
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn runnerless_pi_and_broca_only_heads_use_their_own_runners() {
    for (harness, kind, runner, session_ref, session) in [
        (
            "pi",
            "pi-session",
            "thalamus-harness",
            "pi-native",
            "pi-native",
        ),
        (
            "broca",
            "broca-session",
            "broca",
            "broca-ref",
            "ses_broca_head_native",
        ),
    ] {
        for held in [Some(false), Some(true), None] {
            let (_scratch, store) = store("entorhinal-runnerless-pi-broca");
            let agent = head_agent(&store);
            let fake = Fake {
                open_advertised: true,
                other_head_held: Some(held.ok_or_else(|| ErrorBody::new("timeout", "no reply"))),
                ..Default::default()
            };
            let page = synthetic_page(
                vec![runnerless_row(harness, kind, session_ref, session)],
                None,
            );
            pages(&fake, vec![page.clone(), page]);

            run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

            assert_eq!(
                *fake.other_head_checks.lock().unwrap(),
                [(runner.to_owned(), harness.to_owned(), session.to_owned())]
            );
            if held == Some(true) {
                assert_eq!(
                    call_params(&fake, REGISTER),
                    [json!({
                        "agent_id":agent, "harness":harness, "ref_kind":kind,
                        "ref":session_ref, "session_id":session, "runner":runner,
                    })]
                );
            } else {
                assert!(fake.calls(REGISTER).is_empty());
            }
            if held == Some(false) {
                assert_eq!(
                    call_params(&fake, END),
                    [json!({
                        "harness":harness, "if_runnerless":true, "session":session,
                    })]
                );
            } else {
                assert!(fake.calls(END).is_empty());
            }
        }
    }
}

#[tokio::test]
async fn runnerless_held_head_is_not_repaired_after_it_changes() {
    for (field, value) in [
        ("runner", json!("thalamus-harness")),
        ("ended_at_ms", json!(2)),
        ("heldOn", json!("remote")),
        ("registered_at_ms", json!(2)),
    ] {
        let (_scratch, store) = store("entorhinal-runnerless-repair-race");
        head_agent(&store);
        let fake = Fake {
            open_advertised: true,
            opencode2_head_held: Some(Ok(true)),
            ..Default::default()
        };
        let original = runnerless_head_row(HEAD_SESSION);
        let mut changed = original.clone();
        changed[field] = value;
        pages(
            &fake,
            vec![
                synthetic_page(vec![original], None),
                synthetic_page(vec![changed], None),
            ],
        );

        run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;

        assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
        assert_eq!(fake.calls("agent.sessions").len(), 2);
        assert!(
            fake.calls(REGISTER).is_empty(),
            "the repair must stop when {field} changes"
        );
        assert!(fake.calls(END).is_empty());
    }
}

#[tokio::test]
async fn runnerless_opencode2_head_ends_both_stale_shapes_without_assigning_a_runner() {
    for session in ["ses_test_detached_a", "ses_test_detached_b"] {
        let (_scratch, store) = store("entorhinal-stale-head");
        let agent = disposable_head(&store, "Scratch", session);
        let fake = Fake {
            open_advertised: true,
            opencode2_head_held: Some(Ok(false)),
            ..Default::default()
        };
        let open_page = synthetic_page(vec![runnerless_head_row(session)], None);
        pages(&fake, vec![open_page.clone(), open_page]);

        run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
        assert_eq!(
            fake.calls(END),
            [String::from_utf8(request_bytes(
                END,
                json!({"harness":"opencode2","if_runnerless":true,"session":session}),
            ))
            .unwrap()],
            "the write must require the detached OpenCode 2 binding to still have no runner"
        );
        assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [session]);
        let calls = fake.calls("agent.sessions");
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
        assert_eq!(
            serde_json::from_str::<Value>(&calls[1]).unwrap()["params"]["agent_id"],
            agent
        );

        // The ended binding is not in the next open list.
        run_pass(&store, &fake, true, STALE_HEAD_NOW + 60_000, PASS_LIMIT).await;
        assert_eq!(fake.calls(END).len(), 1);
    }
}

#[tokio::test]
async fn runnerless_opencode2_head_skips_when_a_runner_claims_it_during_end() {
    let (_scratch, store) = store("entorhinal-stale-head-runner-present");
    disposable_head(&store, "Scratch", HEAD_SESSION);
    let refusal = served_end_reply(GUARDED_END_SAMPLES, 0).unwrap_err();
    let runner = refusal.detail.as_ref().unwrap()["runner"].clone();
    let fake = Fake {
        ends: Mutex::new(VecDeque::from([Err(refusal)])),
        open_advertised: true,
        opencode2_head_held: Some(Ok(false)),
        ..Default::default()
    };
    let original = runnerless_head_row(HEAD_SESSION);
    let page = synthetic_page(vec![original.clone()], None);
    pages(&fake, vec![page.clone(), page]);

    // Both reads still see a runnerless binding; the guarded write sees the claim.
    let report = run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert_eq!(
        report.retried, 0,
        "a newly held binding is not an end error"
    );
    assert_eq!(report.skipped, 1);
    assert_eq!(report.ended, 0);
    assert_eq!(fake.calls(END).len(), 1);
    assert!(!runnerless_head_probe_backed_off(
        &store,
        "opencode2",
        HEAD_SESSION,
        STALE_HEAD_NOW
    ));

    let mut claimed = original;
    claimed["runner"] = runner;
    pages(&fake, vec![synthetic_page(vec![claimed], None)]);
    run_pass(&store, &fake, true, STALE_HEAD_NOW + 60_000, PASS_LIMIT).await;
    assert_eq!(fake.calls(END).len(), 1);
    assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
}

#[tokio::test]
async fn runnerless_opencode2_head_keeps_settled_end_replies() {
    // Match the recorded first end, already-ended repeat, and unknown session.
    for (sample, ended, not_found) in [(2, 1, 0), (3, 1, 0), (4, 0, 1)] {
        let (_scratch, store) = store("entorhinal-stale-head-settled");
        disposable_head(&store, "Scratch", HEAD_SESSION);
        let fake = Fake {
            ends: Mutex::new(VecDeque::from([served_end_reply(
                GUARDED_END_SAMPLES,
                sample,
            )])),
            open_advertised: true,
            opencode2_head_held: Some(Ok(false)),
            ..Default::default()
        };
        let page = synthetic_page(vec![runnerless_head_row(HEAD_SESSION)], None);
        pages(&fake, vec![page.clone(), page]);

        let report = run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
        assert_eq!(
            (report.ended, report.not_found, report.retried),
            (ended, not_found, 0)
        );
        assert_eq!(fake.calls(END).len(), 1);
    }
}

#[tokio::test]
async fn runnerless_delegated_binding_is_not_probed_without_a_runner_backed_head() {
    let (_scratch, store) = store("entorhinal-stale-head-ineligible");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let mut delegated = runnerless_head_row("ses_delegated");
    delegated["role"] = json!("delegated");
    pages(&fake, vec![synthetic_page(vec![delegated], None)]);
    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert!(fake.calls(REGISTER).is_empty());
    assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runnerless_opencode2_head_stays_unchanged_when_lookup_times_out() {
    let (_scratch, store) = store("entorhinal-stale-head-uncertain");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        opencode2_head_held: Some(Err(ErrorBody::new("timeout", "no reply"))),
        ..Default::default()
    };
    pages(
        &fake,
        vec![synthetic_page(
            vec![runnerless_head_row(HEAD_SESSION)],
            None,
        )],
    );
    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
    assert!(fake.calls(END).is_empty());
    assert!(fake.calls(REGISTER).is_empty());
}

#[tokio::test]
async fn runnerless_opencode2_head_probe_backs_off_for_a_day() {
    let (_scratch, store) = store("entorhinal-stale-head-probe-backoff");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        opencode2_head_held: Some(Err(ErrorBody::new("timeout", "no reply"))),
        ..Default::default()
    };
    // An inconclusive probe never reaches the binding recheck.
    let page = || synthetic_page(vec![runnerless_head_row(HEAD_SESSION)], None);
    pages(&fake, vec![page(), page(), page()]);
    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
    assert!(fake.calls(END).is_empty());

    // Within a day the ref is not probed again, so the session is not woken.
    run_pass(&store, &fake, true, STALE_HEAD_NOW + 60_000, PASS_LIMIT).await;
    assert_eq!(*fake.opencode2_head_checks.lock().unwrap(), [HEAD_SESSION]);
    assert!(fake.calls(END).is_empty());

    // After a day the wait expires and the ref is probed again.
    run_pass(
        &store,
        &fake,
        true,
        STALE_HEAD_NOW + 24 * 60 * 60_000 + 1,
        PASS_LIMIT,
    )
    .await;
    assert_eq!(
        *fake.opencode2_head_checks.lock().unwrap(),
        [HEAD_SESSION, HEAD_SESSION]
    );
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn runnerless_opencode2_head_stays_open_when_locally_bound() {
    let (_scratch, store) = store("entorhinal-stale-head-local-binding");
    let agent = head_agent(&store);
    runner_head_binding(&store, &agent);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    pages(
        &fake,
        vec![synthetic_page(
            vec![runnerless_head_row(HEAD_SESSION)],
            None,
        )],
    );
    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn runnerless_opencode2_head_stays_open_during_a_switch_or_import() {
    for operation in ["switch", "import", "import before agent assignment"] {
        let (scratch, store) = store("entorhinal-stale-head-local-operation");
        let agent = head_agent(&store);
        let conn = rusqlite::Connection::open(scratch.path().join("store.sqlite")).unwrap();
        if operation == "switch" {
            conn.execute(
                "INSERT INTO runner_head_harness_switch
                     (switch_id, agent_id, source_binding_json, source_epoch, target_harness, target_model_json)
                 VALUES ('switch', ?1, '{}', 0, 'opencode2', '{}')",
                [&agent],
            ).unwrap();
        } else {
            conn.execute_batch(
                "INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
                 VALUES ('import', 'key', 'digest', '[]', 'running', 1)",
            ).unwrap();
            conn.execute(
                "INSERT INTO import_run_row
                     (import_id, ordinal, row_id, project_id, step, state, agent_id, role, chat_harness, chat_session)
                 VALUES ('import', 1, 'row', 'project-sync', 'create', 'running', ?1, 'head', 'opencode2', ?2)",
                rusqlite::params![
                    (operation == "import").then_some(&agent),
                    if operation == "import" { "ses_other" } else { HEAD_SESSION },
                ],
            ).unwrap();
        }
        let fake = Fake {
            open_advertised: true,
            ..Default::default()
        };
        pages(
            &fake,
            vec![synthetic_page(
                vec![runnerless_head_row(HEAD_SESSION)],
                None,
            )],
        );
        run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
        assert!(fake.calls(END).is_empty());
        assert!(fake.opencode2_head_checks.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn runnerless_opencode2_head_rechecks_for_a_runner_before_ending() {
    let (_scratch, store) = store("entorhinal-stale-head-new-runner");
    head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        opencode2_head_held: Some(Ok(false)),
        ..Default::default()
    };
    let original = runnerless_head_row(HEAD_SESSION);
    let mut updated = original.clone();
    updated["runner"] = json!("thalamus-harness");
    pages(
        &fake,
        vec![
            synthetic_page(vec![original], None),
            synthetic_page(vec![updated], None),
        ],
    );
    run_pass(&store, &fake, true, STALE_HEAD_NOW, PASS_LIMIT).await;
    assert_eq!(fake.calls("agent.sessions").len(), 2);
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn served_session_pages_cross_the_opaque_cursor_without_guessing_an_open_filter() {
    let (_scratch, store) = store("entorhinal-sync-pages");
    let agent = head_agent(&store);
    let fake = Fake::default();
    let samples = sampled_pages();
    let cursor = samples[0]["result"]["next_cursor"].clone();
    pages(&fake, samples);
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let calls: Vec<Value> = fake
        .calls("agent.sessions")
        .iter()
        .map(|call| serde_json::from_str(call).unwrap())
        .collect();
    assert_eq!(
        calls,
        [
            json!({"method":"agent.sessions","params":{"agent_id":agent,"limit":500}}),
            json!({"method":"agent.sessions","params":{"agent_id":agent,"limit":500,"cursor":cursor}}),
        ]
    );
    assert!(
        fake.calls(END).is_empty(),
        "served names are not core-owned session names"
    );
}

#[tokio::test]
async fn reconciliation_ends_old_rowless_sessions_but_preserves_live_and_unowned_bindings() {
    let (_scratch, store) = store("entorhinal-sync-reconcile");
    head_agent(&store);
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_without_session_row".into(),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            NOW - 10,
        )
        .unwrap();
    store
        .mark_finalized("bg_without_session_row", NOW - 9)
        .unwrap();
    worker(
        &store,
        "bg_finalized",
        Worker {
            state: "completed",
            finalized: true,
            ..Default::default()
        },
    );
    record_registration(&store, "sidekick", "sidekick-in-flight", NOW - 5);
    let mut head = synthetic_binding("alfonso:sidekick-head");
    head["harness"] = json!("opencode");
    let mut ended = synthetic_binding("alfonso:sidekick-already-ended");
    ended["ended_at_ms"] = json!(700);
    let mut other_registrant = synthetic_binding("alfonso:sidekick-not-ours");
    other_registrant["registered_by"] = json!("host");
    // Synthetic future host metadata; today's pinned list has neither field.
    let mut held_elsewhere = synthetic_binding("alfonso:sidekick-held-elsewhere");
    held_elsewhere["heldOn"] = json!("another-machine");
    let mut remote_machine = synthetic_binding("alfonso:sidekick-remote-machine");
    remote_machine["machine"] = json!("another-machine");
    let fake = Fake::default();
    pages(
        &fake,
        vec![
            synthetic_page(
                vec![
                    synthetic_binding("alfonso:sidekick-before-tracking"),
                    synthetic_binding("alfonso:bg_finalized"),
                ],
                Some("opaque-next"),
            ),
            synthetic_page(
                vec![
                    synthetic_binding("alfonso:bg_missing"),
                    synthetic_binding("alfonso:bg_without_session_row"),
                    synthetic_binding("alfonso:sidekick-in-flight"),
                    synthetic_binding("alfonso:gather-old"),
                    synthetic_binding("alfonso:consult-old-seat"),
                    synthetic_binding("alfonso:future-new-shape"),
                    synthetic_binding("foreign-session"),
                    head,
                    ended,
                    other_registrant,
                    held_elsewhere,
                    remote_machine,
                ],
                None,
            ),
        ],
    );
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let ended: HashSet<String> = fake
        .calls(END)
        .iter()
        .map(|call| {
            serde_json::from_str::<Value>(call).unwrap()["params"]["session"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        ended,
        HashSet::from([
            "alfonso:sidekick-before-tracking".into(),
            "alfonso:bg_finalized".into(),
            "alfonso:bg_missing".into(),
            "alfonso:bg_without_session_row".into(),
            "alfonso:gather-old".into(),
            "alfonso:consult-old-seat".into(),
        ])
    );
    assert_eq!(report.ended, 6);
    assert!(store
        .entorhinal_ephemeral_record("alfonso:sidekick-in-flight")
        .unwrap()
        .unwrap()
        .outcome
        .is_none());
    assert!(store
        .entorhinal_ephemeral_record("alfonso:future-new-shape")
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .entorhinal_sync_record("bg_missing", EntorhinalSyncOp::End)
            .unwrap()
            .unwrap()
            .outcome
            .as_deref(),
        Some("ended")
    );
}

#[tokio::test]
async fn reconciled_revivable_task_stays_open() {
    let (_scratch, store) = store("entorhinal-sync-revivable-list");
    head_agent(&store);
    worker(
        &store,
        "bg_revivable",
        Worker {
            state: "completed",
            ..Default::default()
        },
    );
    let fake = Fake::default();
    pages(
        &fake,
        vec![synthetic_page(
            vec![synthetic_binding("alfonso:bg_revivable")],
            None,
        )],
    );
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(
        fake.calls(END).is_empty(),
        "the list is not permission to end a revivable task"
    );
    assert!(fake.calls("session.head").is_empty());
    assert!(store
        .entorhinal_sync_record("bg_revivable", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap()
        .outcome
        .is_none());
}

#[tokio::test]
async fn reconciled_live_revival_is_matched_by_recorded_session_and_not_ended_as_an_orphan() {
    let (_scratch, store) = store("entorhinal-reconcile-revival");
    head_agent(&store);
    worker(
        &store,
        "bg_original",
        Worker {
            state: "running",
            ..Default::default()
        },
    );
    let task = store.get_task("bg_original").unwrap().unwrap();
    let fresh = "bg_recorded_revival_without_task_id_suffix";
    store
        .set_task_session("bg_original", fresh, task.row_version, NOW)
        .unwrap();
    let fake = Fake::default();
    pages(
        &fake,
        vec![synthetic_page(
            vec![synthetic_binding(&format!("alfonso:{fresh}"))],
            None,
        )],
    );
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert!(
        fake.calls("session.head").is_empty(),
        "a live replacement is not an orphan"
    );
    assert!(store
        .entorhinal_sync_record("bg_original", EntorhinalSyncOp::End)
        .unwrap()
        .is_some());
    assert!(store
        .entorhinal_sync_record(fresh, EntorhinalSyncOp::End)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn broca_busy_queued_or_unreadable_heads_retry_without_settling_all_end_paths() {
    // Synthetic variants of the pinned terminal head. Broca represents a queued
    // send by the still-active run ahead of it, not by a terminal last run.
    let heads = vec![
        Ok(json!({"last_run_state":{"state":"active"}})),
        Ok(json!({"last_run_state":{"state":"paused"}})),
        Ok(json!({"last_run_state":{"state":"active"},"queued_send":"send-2"})),
        Ok(json!({"last_run_state":{"state":"waiting"}})),
        Ok(json!({"last_run_state":{"state":"future-state"}})),
        Ok(json!({"last_run_state":{}})),
        Ok(Value::Null),
        Err(ErrorBody::new(
            "transport_failure",
            "synthetic unreadable status",
        )),
    ];
    for path in ["worker", "ephemeral", "reconcile"] {
        for (index, head) in heads.iter().enumerate() {
            let (_scratch, store) = store(&format!("entorhinal-sync-head-{path}-{index}"));
            let session = if path == "worker" {
                worker(
                    &store,
                    "bg_finished",
                    Worker {
                        state: "completed",
                        finalized: true,
                        ..Default::default()
                    },
                );
                "alfonso:bg_finished"
            } else {
                "alfonso:sidekick-finished"
            };
            let fake = Fake::default();
            if path == "ephemeral" {
                record_registration(&store, "sidekick", session, NOW - 5);
                mark_run_finished(&store, session, NOW - 4);
            } else if path == "reconcile" {
                head_agent(&store);
                pages(
                    &fake,
                    vec![synthetic_page(vec![synthetic_binding(session)], None)],
                );
            }
            fake.heads.lock().unwrap().push_back(head.clone());
            let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
            assert!(
                fake.calls(END).is_empty(),
                "{path} head {index} must block the end"
            );
            assert_eq!(report.retried, 1, "{path} head {index}");
            let record = if path == "worker" {
                store.entorhinal_sync_record("bg_finished", EntorhinalSyncOp::End)
            } else {
                store.entorhinal_ephemeral_record(session)
            }
            .unwrap()
            .unwrap();
            assert!(record.outcome.is_none());
            assert_eq!(record.retry_due_at, Some(NOW + 60_000));
            let retry = Fake::default();
            run_pass(&store, &retry, true, NOW + 60_000, PASS_LIMIT).await;
            assert_eq!(
                retry.calls(END),
                [end_session_request(session)],
                "{path} head {index} retries with the pinned terminal head"
            );
        }
    }
}

#[tokio::test]
async fn exact_binding_root_is_required_before_reading_a_broca_head() {
    let (_scratch, store) = store("entorhinal-sync-exact-root");
    head_agent(&store);
    let exact = test_absolute_path!("/workspace/session-vectors");
    let fake = Fake {
        busy_root: Some(exact.into()),
        binding_root: Some(exact.into()),
        ..Default::default()
    };
    let mut binding = synthetic_binding("alfonso:sidekick-root");
    binding["project_root"] = json!(exact);
    pages(&fake, vec![synthetic_page(vec![binding], None)]);
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(
        fake.calls(END).is_empty(),
        "a wrong root would return an empty head and incorrectly end the binding"
    );
    assert!(
        fake.calls("agent.for_session").is_empty(),
        "the list row already gives the exact root"
    );
    run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert_eq!(
        fake.calls("agent.session_for_ref").len(),
        1,
        "queued rows resolve the original root on later passes"
    );
    for call in fake.calls("session.head") {
        assert_eq!(
            serde_json::from_str::<Value>(&call).unwrap()["params"]["root"],
            exact
        );
    }

    let (_scratch, store) = self::store("entorhinal-sync-recorded-root");
    let exact = test_absolute_path!("/workspace/exact-root/");
    worker(
        &store,
        "bg_root",
        Worker {
            state: "completed",
            finalized: true,
            bind_root: Some(exact),
            ..Default::default()
        },
    );
    let fake = Fake {
        busy_root: Some(exact.into()),
        binding_root: Some(exact.into()),
        ..Default::default()
    };
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert_eq!(
        fake.calls("agent.for_session").len(),
        1,
        "a recorded launch root still needs a current heldOn check"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&fake.calls("session.head")[0]).unwrap()["params"]["root"],
        exact
    );
}

#[tokio::test]
async fn missing_root_retries_and_an_unwritten_exact_binding_can_end() {
    let (_scratch, store) = store("entorhinal-sync-missing-root");
    record_registration(&store, "sidekick", "sidekick-rootless", NOW - 5);
    mark_run_finished(&store, "sidekick-rootless", NOW - 4);
    let fake = Fake {
        missing_root: true,
        ..Default::default()
    };
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(fake.calls(END).is_empty());
    assert!(
        fake.calls("session.head").is_empty(),
        "never substitute core's root"
    );
    let fake = Fake::default();
    fake.heads.lock().unwrap().push_back(Ok(json!({}))); // Synthetic never-written head.
    run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
    assert_eq!(fake.calls(END).len(), 1);
}

#[tokio::test]
async fn discovered_backlog_drains_at_one_shared_budget_and_settled_answers_are_not_resent() {
    let (_scratch, store) = store("entorhinal-sync-drain");
    head_agent(&store);
    worker(
        &store,
        "bg_budget",
        Worker {
            state: "completed",
            finalized: true,
            ..Default::default()
        },
    );
    let fake = Fake::default();
    let page = synthetic_page(
        vec![
            synthetic_binding("alfonso:sidekick-drain-a"),
            synthetic_binding("alfonso:sidekick-drain-b"),
        ],
        None,
    );
    pages(&fake, vec![page.clone()]);
    fake.ends.lock().unwrap().push_back(sample_reply(2)); // Served not_found settles too.
    for minute in 0..3 {
        let report = run_pass(&store, &fake, true, NOW + minute * 60_000, 1).await;
        assert_eq!(report.end_attempts, 1);
        assert_eq!(
            fake.calls("agent.sessions").len(),
            1,
            "draining does not rescan ended history"
        );
    }
    assert_eq!(fake.calls(END).len(), 3);
    run_pass(&store, &fake, true, NOW + 3_599_999, 1).await;
    assert_eq!(fake.calls("agent.sessions").len(), 1);
    pages(&fake, vec![page]);
    run_pass(&store, &fake, true, NOW + 3_600_000, 1).await;
    assert_eq!(fake.calls("agent.sessions").len(), 2);
    assert_eq!(
        fake.calls(END).len(),
        3,
        "settled ended and not_found answers survive rediscovery"
    );
}

#[test]
fn open_filter_requires_entorhinal_catalog_module_version_at_least_0_1_44() {
    use crate::entorhinal_sessions::catalog_advertises_open_sessions;
    // Synthetic catalog entries use the daemon's existing module_version key.
    for (version, expected) in [
        ("0.1.43", false),
        ("0.1.44", true),
        ("0.1.44-rc.1", false),
        ("0.1.44+build.1", true),
        ("0.1.45", true),
        ("0.2.0", true),
        ("1.0.0", true),
        ("not-a-version", false),
    ] {
        assert_eq!(
            catalog_advertises_open_sessions(&[json!({
                "module_id":"entorhinal", "module_version":version,
            })]),
            expected,
            "{version}"
        );
    }
    for module in [
        json!({"module_id":"entorhinal"}),
        json!({"module_id":"entorhinal","version":"0.1.44"}),
        json!({"module_id":"entorhinal","implementation_version":"0.1.44"}),
        json!({"module_id":"other","module_version":"0.1.44"}),
    ] {
        assert!(!catalog_advertises_open_sessions(&[module]));
    }
}

#[tokio::test]
async fn served_open_pages_keep_one_filter_through_pagination() {
    let (_scratch, store) = store("entorhinal-sync-open-pages");
    let agent = head_agent(&store);
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let samples: Vec<Value> = serde_json::from_str::<Vec<Value>>(OPEN_SAMPLES)
        .unwrap()
        .into_iter()
        .map(|sample| sample["reply"].clone())
        .collect();
    let cursor = samples[0]["result"]["next_cursor"].clone();
    pages(&fake, samples.clone());
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    pages(&fake, samples);
    run_pass(&store, &fake, true, NOW + 60_000, PASS_LIMIT).await;
    let calls: Vec<Value> = fake
        .calls("agent.sessions")
        .iter()
        .map(|call| serde_json::from_str(call).unwrap())
        .collect();
    let expected = [
        json!({"method":"agent.sessions","params":{"agent_id":agent,"limit":500,"open":true}}),
        json!({"method":"agent.sessions","params":{"agent_id":agent,"limit":500,"open":true,"cursor":cursor}}),
    ];
    assert_eq!(
        calls,
        [
            expected[0].clone(),
            expected[1].clone(),
            expected[0].clone(),
            expected[1].clone()
        ]
    );
    assert_eq!(
        fake.open_advertisement_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        2,
        "one support reading per walk, never a mid-cursor filter change"
    );
    assert!(fake.calls(END).is_empty());
}

#[tokio::test]
async fn open_discovery_rotates_without_writer_entries_and_survives_agent_failure() {
    let (_scratch, store) = store("entorhinal-sync-open-rotation");
    let mut ids = (0..5)
        .map(|n| disposable_head(&store, &format!("Rotation{n}"), &format!("rotation-{n}")))
        .collect::<Vec<_>>();
    ids.sort();
    let fake = Fake {
        open_advertised: true,
        ..Default::default()
    };
    let known = "alfonso:sidekick-known";
    store
        .queue_discovered_entorhinal_sessions(
            &["bg_known"],
            &[(known, EphemeralSessionKind::Sidekick, NOW - 1)],
            NOW,
        )
        .unwrap();
    let unchanged = synthetic_page(
        vec![
            synthetic_binding(known),
            synthetic_binding("alfonso:bg_known"),
        ],
        None,
    );
    pages(&fake, vec![unchanged; 6]);
    let writes = store.writer_access_call_count();
    for pass in 0..2 {
        reconcile(&store, &fake, NOW + pass * 60_000).await;
        assert_eq!(
            store.writer_access_call_count(),
            writes,
            "known rows and open discovery need no writer"
        );
        assert_eq!(fake.calls("agent.sessions").len(), 3 * (pass as usize + 1));
    }
    let listed_agents = |fake: &Fake| {
        fake.calls("agent.sessions")
            .iter()
            .map(|call| {
                serde_json::from_str::<Value>(call).unwrap()["params"]["agent_id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(listed_agents(&fake), [ids.as_slice(), &ids[..1]].concat());

    record_registration(&store, "sidekick", "sidekick-queued", NOW);
    mark_run_finished(&store, "sidekick-queued", NOW);
    fake.pages
        .lock()
        .unwrap()
        .push_back(Err(ErrorBody::new("unavailable", "fixture agent offline")));
    let new = "alfonso:sidekick-new-binding";
    pages(
        &fake,
        vec![synthetic_page(vec![synthetic_binding(new)], None)],
    );
    let report = run_pass(&store, &fake, true, NOW + 120_000, PASS_LIMIT).await;
    assert_eq!(&listed_agents(&fake)[6..], &ids[1..4]);
    assert!(
        report.ended >= 2,
        "ordinary pending ends and the newly listed binding drain together"
    );
    assert!(fake.calls(END).contains(&end_session_request(new)));
    assert!(fake
        .calls(END)
        .contains(&end_session_request("alfonso:sidekick-queued")));

    let recovered = "alfonso:sidekick-offline-agent-recovered";
    pages(
        &fake,
        vec![
            synthetic_page(vec![], None),
            synthetic_page(vec![], None),
            synthetic_page(vec![synthetic_binding(recovered)], None),
        ],
    );
    run_pass(&store, &fake, true, NOW + 180_000, PASS_LIMIT).await;
    assert_eq!(
        &listed_agents(&fake)[9..],
        &[ids[4].clone(), ids[0].clone(), ids[1].clone()]
    );
    assert!(fake.calls(END).contains(&end_session_request(recovered)));
}

#[tokio::test]
async fn an_end_outside_the_open_discovery_batch_refuses_a_remote_machine() {
    let (_scratch, store) = store("entorhinal-sync-open-rotation-held");
    for n in 0..4 {
        disposable_head(&store, &format!("Held{n}"), &format!("held-{n}"));
    }
    record_registration(&store, "sidekick", "sidekick-held-elsewhere", NOW);
    mark_run_finished(&store, "sidekick-held-elsewhere", NOW);
    let fake = Fake {
        open_advertised: true,
        binding_machine: Some(json!("other-machine")),
        ..Default::default()
    };
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(
        fake.calls("agent.sessions").len(),
        DISCOVERY_AGENTS_PER_PASS
    );
    assert_eq!(fake.calls("agent.session_for_ref").len(), 1);
    assert!(fake.calls("session.head").is_empty());
    assert!(fake.calls(END).is_empty());
    assert_eq!(report.retried, 1);
}

#[tokio::test]
async fn served_held_on_binding_is_skipped_even_for_a_local_agent_and_queued_task() {
    let held: Vec<Value> = serde_json::from_str(HELD_SAMPLES).unwrap();
    for mode in ["served-host", "local-host", "null-host"] {
        let (_scratch, store) = store(&format!("entorhinal-sync-held-{mode}"));
        head_agent(&store);
        worker(
            &store,
            "bg_held",
            Worker {
                state: "completed",
                finalized: true,
                ..Default::default()
            },
        );
        let mut reply = held[0]["reply"].clone();
        let binding = &mut reply["result"]["sessions"][1];
        // Synthetic core name and open end time isolate heldOn as the fence;
        // the served row is already ended and would otherwise be skipped first.
        binding["session"] = json!("alfonso:bg_held");
        binding["ended_at_ms"] = Value::Null;
        match mode {
            "local-host" => {
                binding["heldOn"] = json!(store.ensure_local_machine_binding().unwrap().machine_id)
            }
            "null-host" => binding["heldOn"] = Value::Null,
            _ => {}
        }
        let fake = Fake {
            open_advertised: true,
            ..Default::default()
        };
        pages(&fake, vec![reply]);
        run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
        assert!(fake.calls(END).is_empty(), "heldOn presence blocks {mode}");
        assert!(
            fake.calls("session.head").is_empty(),
            "a local Broca head says nothing about held data"
        );
        let retry = store
            .entorhinal_sync_record("bg_held", EntorhinalSyncOp::End)
            .unwrap()
            .unwrap();
        assert!(retry.outcome.is_none());
        assert_eq!(retry.retry_due_at, Some(NOW + 60_000));
    }
}

#[tokio::test]
async fn queued_ends_recheck_held_on_even_when_the_launch_root_is_recorded() {
    for path in ["worker", "ephemeral", "orphan"] {
        let (_scratch, store) = store(&format!("entorhinal-sync-held-queue-{path}"));
        let session = match path {
            "worker" => {
                worker(
                    &store,
                    "bg_held_queue",
                    Worker {
                        state: "completed",
                        finalized: true,
                        bind_root: Some(ROOT),
                        ..Default::default()
                    },
                );
                "alfonso:bg_held_queue"
            }
            "orphan" => {
                store
                    .discover_entorhinal_task_session("bg_held_queue", NOW - 5)
                    .unwrap();
                "alfonso:bg_held_queue"
            }
            _ => {
                record_registration(&store, "sidekick", "sidekick-held-queue", NOW - 5);
                mark_run_finished(&store, "sidekick-held-queue", NOW - 4);
                "alfonso:sidekick-held-queue"
            }
        };
        store.mark_entorhinal_reconciled(NOW).unwrap();
        let fake = Fake {
            held_on: Some(json!("source-mac")),
            ..Default::default()
        };
        let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
        assert!(fake.calls(END).is_empty(), "{path}");
        assert!(fake.calls("session.head").is_empty(), "{path}");
        assert_eq!(report.retried, 1);
        let record = if path == "ephemeral" {
            store.entorhinal_ephemeral_record(session)
        } else {
            store.entorhinal_sync_record("bg_held_queue", EntorhinalSyncOp::End)
        }
        .unwrap()
        .unwrap();
        assert!(record.outcome.is_none());
        assert_eq!(record.retry_due_at, Some(NOW + 60_000));
    }
}

#[tokio::test]
async fn a_binding_root_changed_since_launch_does_not_use_an_old_empty_head() {
    let (_scratch, store) = store("entorhinal-sync-changed-root");
    worker(
        &store,
        "bg_changed_root",
        Worker {
            state: "completed",
            finalized: true,
            bind_root: Some(test_absolute_path!("/old-root/")),
            ..Default::default()
        },
    );
    let fake = Fake {
        binding_root: Some(test_absolute_path!("/new-root/").into()),
        ..Default::default()
    };
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert!(fake.calls("session.head").is_empty());
    assert!(fake.calls(END).is_empty());
    assert!(store
        .entorhinal_sync_record("bg_changed_root", EntorhinalSyncOp::End)
        .unwrap()
        .unwrap()
        .outcome
        .is_none());
}

// ---------------------------------------------------------------------------
// Re-registering live bindings under the runner-based session reference.
// ---------------------------------------------------------------------------

/// The bind root a rekey test's workers record.
const REKEY_ROOT: &str = test_absolute_path!("/tmp/rekey-project");

fn rekey_worker(store: &AlfonsoCoreStore, id: &str, state: &str) {
    rekey_placed_worker(store, id, state, None);
}

fn rekey_placed_worker(
    store: &AlfonsoCoreStore,
    id: &str,
    state: &str,
    placement: Option<&WorkerPlacement>,
) {
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: id.into(),
                parent_session_id: Some(HEAD_SESSION.into()),
                substrate: Some("broca".into()),
                model_json: placement.map(|placement| json!({"runner":placement}).to_string()),
                task_state: Some("pending".into()),
                status_snapshot: "pending".into(),
                ..Default::default()
            },
            NOW - 10,
        )
        .unwrap();
    let version = |store: &AlfonsoCoreStore| store.get_task(id).unwrap().unwrap().row_version;
    store
        .set_task_session(id, id, version(store), NOW - 9)
        .unwrap();
    store
        .update_task_state(
            id,
            &TaskStateUpdate {
                task_state: Some(state.into()),
                status_snapshot: Some(state.into()),
                ..Default::default()
            },
            version(store),
            NOW - 8,
        )
        .unwrap();
    let run = json!({"last_send":{"send_id":"s1","request":{},"project_root":REKEY_ROOT}});
    store
        .set_task_substrate_run_json(id, Some(&run.to_string()), NOW - 7)
        .unwrap();
}

#[tokio::test]
async fn worker_placement_entorhinal_rekeys_and_ends_on_recorded_runner() {
    let (_scratch, store) = store("placed-entorhinal-lifecycle");
    let placement = WorkerPlacement::new("thalamus-harness", Some("claude-code"));
    let id = "bg_placed_lifecycle";
    let session = "alfonso:bg_placed_lifecycle";
    head_agent(&store);
    rekey_placed_worker(&store, id, "error", Some(&placement));
    runner_backfill_done(&store);
    let fake = Fake {
        runner_reference_advertised: true,
        binding_root: Some(REKEY_ROOT.into()),
        binding_harness: Some(placement.harness.clone()),
        ..Default::default()
    };
    let rekey = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(rekey.rekeyed, 1, "{rekey:?}");
    let registrations = fake.calls(REGISTER);
    let request: Value = serde_json::from_str(&registrations[0]).unwrap();
    assert_eq!(request["params"]["runner"], placement.module);
    assert_eq!(request["params"]["harness"], placement.harness);
    assert_eq!(
        request["params"]["ref"],
        crate::session_ref::hosted(&placement.module, &placement.harness, session)
    );

    assert!(store.mark_finalized(id, NOW + 1).unwrap());
    let end = run_pass(&store, &fake, true, NOW + 2, PASS_LIMIT).await;
    assert_eq!(end.ended, 1, "{end:?}");
    assert_eq!(
        *fake.finished_workers.lock().unwrap(),
        [EndSession::placed(&placement, session)]
    );
    let requests = fake.calls(END);
    let request: Value = serde_json::from_str(&requests[0]).unwrap();
    assert_eq!(
        request["params"],
        EndSession::placed(&placement, session).params()
    );
}

/// Mark the one-time runner backfill done, as on a core that finished it
/// before this release: it registers live sessions too, and a rekey test reads
/// only what the re-registration sends.
fn runner_backfill_done(store: &AlfonsoCoreStore) {
    store
        .mark_entorhinal_sync_pass_completed(RUNNER_BACKFILL_PASS, NOW - 100)
        .unwrap();
}

/// The registrations the fake was sent, as `(session_id, ref)`.
fn registered_refs(fake: &Fake) -> Vec<(String, String)> {
    fake.calls(REGISTER)
        .iter()
        .map(|bytes| {
            let wire: Value = serde_json::from_str(bytes).unwrap();
            (
                wire["params"]["session_id"].as_str().unwrap().to_owned(),
                wire["params"]["ref"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn rekey_registers_each_live_session_under_the_runner_reference_once() {
    let (_scratch, store) = store("entorhinal-rekey-once");
    head_agent(&store);
    rekey_worker(&store, "bg_rk_live", "error");
    runner_backfill_done(&store);
    let expected = crate::session_ref::broca("broca", "alfonso:bg_rk_live");
    assert_ne!(
        expected,
        crate::session_ref::legacy("broca", REKEY_ROOT, "alfonso:bg_rk_live")
    );
    let fake = Fake {
        runner_reference_advertised: true,
        session_role_advertised: true,
        ..Default::default()
    };
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 1, "{report:?}");
    assert_eq!(
        registered_refs(&fake),
        [("alfonso:bg_rk_live".to_owned(), expected.clone())],
        "the live session is registered under the runner-based reference"
    );
    let wire: Value = serde_json::from_str(&fake.calls(REGISTER)[0]).unwrap();
    assert_eq!(wire["params"]["role"], "delegated");

    // The pass is durable: a later pass, in a restarted core too, never
    // re-registers a settled session.
    let fake = Fake {
        runner_reference_advertised: true,
        ..Default::default()
    };
    let report = run_pass(&store, &fake, true, NOW + 3, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 0, "{report:?}");
    assert!(
        fake.calls(REGISTER).is_empty(),
        "{:?}",
        fake.calls(REGISTER)
    );
    assert_eq!(
        store
            .entorhinal_rekey_record("alfonso:bg_rk_live")
            .unwrap()
            .unwrap()
            .outcome
            .as_deref(),
        Some("registered")
    );
}

#[tokio::test]
async fn rekey_sends_nothing_to_an_entorhinal_before_the_runner_reference() {
    let (_scratch, store) = store("entorhinal-rekey-old");
    head_agent(&store);
    rekey_worker(&store, "bg_rk_old", "error");
    let fake = Fake::default();
    run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    let calls_before = fake.calls(REGISTER).len();
    let report = run_pass(&store, &fake, true, NOW + 1, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 0, "{report:?}");
    assert_eq!(
        fake.calls(REGISTER).len(),
        calls_before,
        "an Entorhinal older than 0.1.43 is sent no re-registration"
    );
    assert!(store
        .entorhinal_rekey_record("alfonso:bg_rk_old")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn rekey_resumes_a_failed_registration_on_a_later_pass() {
    struct Flaky {
        inner: Fake,
        refusals: Mutex<usize>,
    }
    #[async_trait::async_trait]
    impl SessionService for Flaky {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            if method == REGISTER {
                let mut left = self.refusals.lock().unwrap();
                if *left > 0 {
                    *left -= 1;
                    self.inner
                        .calls
                        .lock()
                        .unwrap()
                        .push((method.into(), request_bytes(method, params)));
                    return Err(ErrorBody::new("entorhinal_unavailable", "try again"));
                }
            }
            self.inner.call(method, params).await
        }
        async fn network_advertised(&self) -> bool {
            self.inner.network_advertised
        }
        async fn runner_reference_advertised(&self) -> bool {
            self.inner.runner_reference_advertised
        }
    }
    let (_scratch, store) = store("entorhinal-rekey-resume");
    head_agent(&store);
    rekey_worker(&store, "bg_rk_flaky", "error");
    runner_backfill_done(&store);
    let service = Flaky {
        inner: Fake {
            runner_reference_advertised: true,
            ..Default::default()
        },
        refusals: Mutex::new(1),
    };
    let report = run_pass(&store, &service, true, NOW + 1, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 0, "{report:?}");
    assert_eq!(report.retried, 1, "{report:?}");
    let record = store
        .entorhinal_rekey_record("alfonso:bg_rk_flaky")
        .unwrap()
        .unwrap();
    assert!(record.outcome.is_none(), "a failed pass settles nothing");
    assert!(record.retry_due_at.is_some_and(|due| due > NOW + 1));

    // After the retry delay the session is registered, once: the refused
    // attempt and the one that landed both carried the runner-based reference.
    let report = run_pass(&store, &service, true, NOW + 600_000, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 1, "{report:?}");
    let expected = (
        "alfonso:bg_rk_flaky".to_owned(),
        crate::session_ref::broca("broca", "alfonso:bg_rk_flaky"),
    );
    assert_eq!(
        registered_refs(&service.inner),
        [expected.clone(), expected]
    );
    let report = run_pass(&store, &service, true, NOW + 1_200_000, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 0, "{report:?}");
    assert_eq!(registered_refs(&service.inner).len(), 2);
}

#[tokio::test]
async fn rekey_leaves_ended_sessions_on_their_old_reference() {
    let (_scratch, store) = store("entorhinal-rekey-ended");
    head_agent(&store);
    rekey_worker(&store, "bg_rk_ended", "completed");
    assert!(store.mark_finalized("bg_rk_ended", NOW - 1).unwrap());
    let fake = Fake {
        runner_reference_advertised: true,
        ..Default::default()
    };
    let report = run_pass(&store, &fake, true, NOW, PASS_LIMIT).await;
    assert_eq!(report.rekeyed, 0, "{report:?}");
    assert!(
        fake.calls(REGISTER).is_empty(),
        "{:?}",
        fake.calls(REGISTER)
    );
}

#[test]
fn the_rekey_gate_starts_at_the_entorhinal_that_records_the_runner_reference() {
    let version = |value: &str| vec![json!({"module_id":"entorhinal","module_version":value})];
    assert!(!runner_reference_advertised(&version("0.1.42")));
    assert!(runner_reference_advertised(&version("0.1.43")));
    assert!(runner_reference_advertised(&version("0.2.0")));
    assert!(!runner_reference_advertised(&version("not a version")));
    assert!(!runner_reference_advertised(&vec![
        json!({"module_id":"entorhinal"})
    ]));
    assert!(!runner_reference_advertised(&vec![
        json!({"module_id":"basal","module_version":"9.0.0"})
    ]));
}
