use std::collections::BTreeMap;
use std::future::{pending, Future};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use prefrontal_base::agent_hire::{HireCheckFailure, HireChecks, HireHarness};
use prefrontal_core_store::hire_request::{
    HireLaunch, HirePlacement, HireReply, HireRequest, HireStep, RegisterHireRequest,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use subc_protocol::ErrorBody;
use tokio::sync::Notify;

use super::*;
use crate::agent_hire_start::SUPERVISOR_NOTICE_FAMILY;
use crate::runner_head::{AdoptRequest, ModelRef, RunnerHeadPort, OP_HOST_START, OP_SESSION_SEND};
use crate::runner_head_runtime::{RunnerHeadPlanTarget, RunnerHeadStartBackend};
use crate::runtime_tests::others::runner_head::{describe, model};

const KEY: &str = "hire-recovery";
const NOTE: &str = "hire-note:hire-recovery";
const NOTICE: &str = "hire-notice:hire-recovery";

#[derive(Default)]
struct Checks {
    revoked: AtomicBool,
    removed_model: AtomicBool,
    folders: AtomicUsize,
    models: AtomicUsize,
}

#[async_trait::async_trait]
impl HireChecks for Checks {
    async fn model_offered(&self, _: HireHarness, _: &ModelRef) -> Result<bool, String> {
        self.models.fetch_add(1, Ordering::SeqCst);
        Ok(!self.removed_model.load(Ordering::SeqCst))
    }

    async fn require_project_folder_approval(
        &self,
        _: &str,
        _: &str,
    ) -> Result<(), HireCheckFailure> {
        self.folders.fetch_add(1, Ordering::SeqCst);
        if self.revoked.load(Ordering::SeqCst) {
            Err(HireCheckFailure::Refused("folder_not_approved"))
        } else {
            Ok(())
        }
    }

    async fn approved_workspace_root(&self, _: &str) -> Result<String, HireCheckFailure> {
        panic!("the continuation checks the live workspace root, not the initial launch lookup")
    }

    fn activate_persona(&self, _: &str, _: Option<&str>) -> Result<(), ErrorBody> {
        panic!("these fixtures already have a step C checkpoint")
    }
}

struct Fixture {
    runtime: ManagerRuntime,
    backend: Backend,
    dir: ScratchDir,
    checks: Checks,
    agent: &'static str,
    broca: bool,
    remote: NoteRemote,
}

impl Fixture {
    fn new(harness: HireHarness, placement: HirePlacement) -> Self {
        let (runtime, mut backend, _, dir) = replica_fixture();
        let agent = match placement {
            HirePlacement::Head(_) => HEAD,
            HirePlacement::Hiree(_) => HIREE,
            HirePlacement::WorkspaceHead(_) => WORKSPACE_HEAD,
        };
        let root = dir.path().to_str().unwrap();
        let launch = HireLaunch {
            runner_module: harness.runner_module().into(),
            harness: harness.name().into(),
            model: json!(model()),
            bound_folder: root.into(),
        };
        // The replica fixture seeds the identity that step B would have
        // created. Record the ledger checkpoint for steps B and C as well.
        let draft = if agent == HEAD {
            // A live head would correctly block registering a second claim.
            // Seed the claim that would have preceded this identity's creation.
            backend.store.with_board_write_for_test(|conn| conn.execute(
                "INSERT INTO hire_requests(request_key,params_json,placement,project_id,
                   harness,runner_module,model_json,bound_folder,state,last_completed_step,created_at_ms,updated_at_ms)
                 VALUES (?1,?2,'head',?3,?4,?5,?6,?7,'pending','a',1,1)",
                rusqlite::params![KEY, json!({"name":"Supervisor"}).to_string(), PROJECT,
                    launch.harness, launch.runner_module, launch.model.to_string(), root],
            )).unwrap();
            backend.store.hire_request(KEY).unwrap().unwrap()
        } else {
            let RegisterHireRequest::Present(draft) = backend
                .store
                .register_hire_request(KEY, &json!({"name":"Hiree"}), &placement, Ok(&launch), 1)
                .unwrap()
            else {
                panic!("expected a new request")
            };
            draft
        };
        assert_eq!(draft.last_completed_step, Some(HireStep::A), "{draft:?}");
        for step in [HireStep::B, HireStep::C] {
            backend
                .store
                .checkpoint_hire_step(KEY, step, agent, 2)
                .unwrap();
        }
        let broca = harness == HireHarness::Broca;
        if broca {
            backend.broca_describe = Some(super::super::broca::captured_describe());
        }
        Self {
            runtime,
            backend,
            dir,
            checks: Checks::default(),
            agent,
            broca,
            remote: NoteRemote::default(),
        }
    }

    fn hiree(harness: HireHarness) -> Self {
        Self::new(harness, HirePlacement::Hiree(PROJECT.into()))
    }

    fn request(&self) -> HireRequest {
        self.backend.store.hire_request(KEY).unwrap().unwrap()
    }

    fn binding(&self) -> RunnerHeadBinding {
        self.backend
            .store
            .runner_head_binding(self.agent)
            .unwrap()
            .unwrap()
    }

    fn reopen(self) -> Self {
        let Self {
            runtime,
            mut backend,
            dir,
            checks,
            agent,
            broca,
            remote,
        } = self;
        let path = dir.join("store.sqlite");
        drop(runtime);
        drop(backend.store);
        // The fixture switched to the replica before starting the hire. Reopen
        // it in that mode, not via the historical test store's default.
        let store = Arc::new(
            prefrontal_core_store::AlfonsoCoreStore::open_cut_release(
                &prefrontal_core_store::dev_descriptor("runner-head-start", path.to_string_lossy()),
            )
            .unwrap(),
        );
        let runtime = ManagerRuntime::new_for_tests(
            store.clone(),
            dir.join("subc.json"),
            path,
            dir.path().into(),
        );
        runtime.shared_projects_consumer().store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority(
                PROJECT.into(),
                Some(true),
            ),
        ));
        backend.store = store;
        Self {
            runtime,
            backend,
            dir,
            checks,
            agent,
            broca,
            remote,
        }
    }

    fn set_roots(&self, roots: &[&std::path::Path]) {
        self.backend
            .store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "replacement".into(),
                last_success_ms: 5,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: PROJECT.into(),
                    workspace_id: Some(WORKSPACE.into()),
                    roots: roots
                        .iter()
                        .map(|root| root.to_str().unwrap().into())
                        .collect(),
                }],
            })
            .unwrap();
    }

    async fn finish(
        &self,
        start: &dyn RunnerHeadStartBackend,
        proposer: Option<&str>,
    ) -> HireReply {
        self.runtime
            .finish_hire_using(
                self.request(),
                &self.checks,
                proposer,
                start,
                |binding, note| async move {
                    let describe = if self.broca {
                        super::super::broca::captured_describe()
                    } else {
                        describe(&["plans", "adopt"])
                    };
                    self.runtime
                        .runner_head_hire_note_using(
                            &binding,
                            note,
                            &NotePort(self, &binding),
                            &describe,
                        )
                        .await
                },
            )
            .await
    }

    fn assert_started(&self, notices: i64) {
        assert_eq!(self.request().last_completed_step, Some(HireStep::F));
        assert_eq!(
            self.request().terminal_reply(),
            Some(&HireReply::Started {
                agent_id: self.agent.into()
            })
        );
        let binding = self.binding();
        assert!(binding.adopted_at_ms.is_some());
        let notes = self.remote.notes.lock().unwrap();
        let (session, note) = notes.get(NOTE).unwrap();
        assert_eq!(session, &binding.native_session);
        assert_eq!(notes.len(), 1);
        assert_eq!(note["plan"].is_object(), self.broca);
        if self.agent == HIREE {
            assert!(note["prompt"].as_str().unwrap().contains(HEAD));
        }
        let (identity_count, notice_count) = self.backend.store.with_board_write_for_test(|conn| {
            Ok((conn.query_row("SELECT count(*) FROM agent WHERE name=(SELECT name FROM agent WHERE agent_id=?1)",
                [self.agent], |row| row.get::<_, i64>(0))?,
                conn.query_row("SELECT count(*) FROM inbox_item WHERE delegated_source=?1 AND idempotency_key=?2",
                [SUPERVISOR_NOTICE_FAMILY, NOTICE], |row| row.get::<_, i64>(0))?))
        }).unwrap();
        assert_eq!(identity_count, 1);
        assert_eq!(notice_count, notices);
        if notices == 1 {
            assert!(self
                .backend
                .store
                .inbox_core_item_by_key(SUPERVISOR_NOTICE_FAMILY, NOTICE)
                .unwrap()
                .is_some_and(|item| item.target
                    == prefrontal_core_store::inbox::InboxTarget::Head(HEAD.into())));
        }
    }
}

#[derive(Default)]
struct PackCalls(Mutex<Vec<Value>>);

struct PackRelay {
    calls: Arc<PackCalls>,
    store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
    reply: Mutex<Option<Result<Value, RelayFailure>>>,
}

#[tokio::test]
async fn rootless_project_hire_materializes_the_frozen_workspace_after_identity() {
    let f = Fixture::new(HireHarness::Broca, HirePlacement::Head(PROJECT.into()));
    f.backend.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE hire_requests SET bound_folder='' WHERE request_key=?1", [KEY],
    )).unwrap();
    f.set_roots(&[]);
    let workspace = f.dir.join("agents").join(HEAD).join("workspace");
    assert_failed(f.finish(&f.backend, None).await, HireStep::D, "placement_root_changed", HEAD);
    assert!(!workspace.exists());
    let mut snapshot = f.backend.store.agent_placement_snapshot().unwrap().unwrap();
    snapshot.projects[0].rootless = true;
    f.backend.store.replace_agent_placement(&snapshot).unwrap();
    f.runtime.set_identity_relay(Arc::new(PackRelay {
        calls: Arc::new(PackCalls::default()),
        store: f.backend.store.clone(),
        reply: Mutex::new(Some(Ok(json!({"reason": "no_domain"})))),
    }));

    assert_eq!(f.finish(&f.backend, Some("proposer")).await, HireReply::Started { agent_id: HEAD.into() });
    f.assert_started(0);
    assert_eq!(f.binding().project_root, workspace.to_str().unwrap());
    assert_eq!(f.request().launch.unwrap().bound_folder, "");
    assert_eq!(f.checks.folders.load(Ordering::SeqCst), 0);
}

#[async_trait::async_trait]
impl IdentityRelay for PackRelay {
    async fn call(&self, op: &str, params: Value) -> Result<Value, RelayFailure> {
        assert_eq!(op, "project.set_default_pack");
        assert!(self.store.runner_head_binding(HEAD).unwrap().is_some());
        self.calls.0.lock().unwrap().push(params);
        self.reply.lock().unwrap().take().expect("one pack request")
    }
}

#[tokio::test]
async fn project_head_hire_seeds_default_pack_once_and_keeps_each_outcome_nonfatal() {
    let vectors: Vec<Value> = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/entorhinal-projects-place-v1.7/rootless-default-pack.json"
    ))).unwrap();
    let mut replies: Vec<_> = vectors.iter()
        .filter(|row| row["request"]["method"] == "project.set_default_pack")
        .map(|row| match row["reply"].get("result") {
            Some(result) => Ok(result.clone()),
            None => Err(RelayFailure::VerifiedEntorhinalRefusal(
                serde_json::from_value(row["reply"].clone()).unwrap(),
            )),
        }).collect();
    assert_eq!(replies.len(), 2);
    // The pinned cases cover success and no_default_pack, not the other skip or transport outcomes.
    replies.extend([
        Ok(json!({"reason": "no_domain"})),
        Ok(json!({"reason": "pack_already_set"})),
        Ok(json!({"reason": "no_default_pack"})),
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "registry_transport",
            "catalog unreachable",
        ))),
        Err(RelayFailure::NotSent("route unavailable".into())),
    ]);
    for (i, reply) in replies.into_iter().enumerate() {
        let f = Fixture::new(HireHarness::OpenCode2, HirePlacement::Head(PROJECT.into()));
        let calls = Arc::new(PackCalls::default());
        let relay = |reply| {
            Arc::new(PackRelay {
                calls: calls.clone(),
                store: f.backend.store.clone(),
                reply: Mutex::new(Some(reply)),
            })
        };
        f.runtime.set_identity_relay(relay(reply));
        let expected = HireReply::Started { agent_id: HEAD.into() };
        let proposer = (i % 2 == 0).then_some("proposer");
        assert_eq!(f.finish(&f.backend, proposer).await, expected);
        // The hire is answered for good before anyone asks for the pack.
        assert!(calls.0.lock().unwrap().is_empty());
        assert_eq!(f.request().terminal_reply(), Some(&expected));
        let asked = async |times: usize| {
            for _ in 0..100 {
                if calls.0.lock().unwrap().len() >= times {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        asked(1).await;
        let request_key = format!("hire-default-pack:{KEY}");
        assert_eq!(
            *calls.0.lock().unwrap(),
            [json!({"request_key": request_key, "project_id": PROJECT})],
        );
        assert_eq!(f.finish(&f.backend, proposer).await, expected);
        tokio::task::yield_now().await;
        assert_eq!(calls.0.lock().unwrap().len(), 1);

        // Core may have stopped before the first request left, so its next start repeats it.
        f.runtime
            .set_identity_relay(relay(Ok(json!({"reason": "pack_already_set"}))));
        f.runtime.seed_packs_of_recent_hires(0);
        asked(2).await;
        let calls = calls.0.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
    }
}

#[derive(Default)]
struct NoteRemote {
    notes: Mutex<BTreeMap<String, (String, Value)>>,
    pause: Mutex<Option<bool>>,
    hit: Notify,
    delivered_calls: AtomicUsize,
    refuse_once: AtomicBool,
}

struct NotePort<'a>(&'a Fixture, &'a RunnerHeadBinding);

#[async_trait::async_trait]
impl RunnerHeadPort for NotePort<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, OP_SESSION_SEND);
        assert_eq!(params["send_id"], NOTE);
        let fixture = self.0;
        let remote = &fixture.remote;
        let recorded = fixture
            .backend
            .store
            .replay_typed_runner_head_first_send(self.1, NOTE)
            .unwrap()
            .unwrap();
        assert_eq!(recorded["prompt"], params["prompt"]);
        if remote.refuse_once.swap(false, Ordering::SeqCst) {
            return Err(ErrorBody::new(
                "invalid_params",
                "stand-in prewrite refusal",
            ));
        }
        let pause = remote.pause.lock().unwrap().take();
        if pause == Some(false) {
            stopped(&remote.hit).await;
        }
        remote.delivered_calls.fetch_add(1, Ordering::SeqCst);
        let note = (self.1.native_session.clone(), params);
        {
            let mut notes = remote.notes.lock().unwrap();
            let previous = notes.entry(NOTE.into()).or_insert_with(|| note.clone());
            assert_eq!(
                previous, &note,
                "each replay must use the exact same host request"
            );
        }
        if pause == Some(true) {
            stopped(&remote.hit).await;
        }
        Ok(json!({"state":"active", "run_id":"hire-note-run"}))
    }
}

async fn stopped(hit: &Notify) -> ! {
    hit.notify_one();
    pending().await
}

async fn interrupt<F: Future<Output = HireReply>>(future: F, hit: &Notify) {
    tokio::select! {
        reply = future => panic!("expected a crash, but hire replied {reply:?}"),
        _ = hit.notified() => (),
        _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("hire didn't reach the crash point"),
    }
}

struct PauseStart<'a> {
    backend: &'a Backend,
    before_first_send_wait: bool,
    hit: Notify,
}

#[async_trait::async_trait]
impl RunnerHeadStartBackend for PauseStart<'_> {
    async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
        self.backend.target(request).await
    }
    async fn compose(
        &self,
        request: &AdoptRequest,
        target: &RunnerHeadPlanTarget,
        compaction: bool,
    ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
        self.backend.compose(request, target, compaction).await
    }
    async fn sync_binding(&self) -> Result<(), ErrorBody> {
        self.backend.sync_binding().await?;
        if self.before_first_send_wait {
            stopped(&self.hit).await;
        }
        Ok(())
    }
    async fn register(&self, _: &RunnerHeadBinding) {
        assert!(!self.before_first_send_wait);
        stopped(&self.hit).await;
    }
}

fn assert_failed(reply: HireReply, step: HireStep, code: &str, agent: &str) {
    assert_eq!(reply, HireReply::failed(step, code, Some(agent.into())));
}

#[tokio::test]
async fn thalamus_adoption_survives_revoked_approval_and_removed_model() {
    let mut f = Fixture::hiree(HireHarness::OpenCode2);
    let pause = PauseStart {
        backend: &f.backend,
        before_first_send_wait: false,
        hit: Notify::new(),
    };
    interrupt(f.finish(&pause, None), &pause.hit).await;
    let adopted = f.binding();
    assert!(adopted.adopted_at_ms.is_some());
    assert_eq!(f.request().last_completed_step, Some(HireStep::C));
    let starts = f.backend.calls.lock().unwrap().clone();
    assert_eq!(
        starts.iter().filter(|(op, _)| op == OP_HOST_START).count(),
        1
    );
    f.checks.revoked.store(true, Ordering::SeqCst);
    f.checks.removed_model.store(true, Ordering::SeqCst);
    f = f.reopen();
    *f.remote.pause.lock().unwrap() = Some(true);
    interrupt(f.finish(&f.backend, None), &f.remote.hit).await;
    assert_eq!(f.request().last_completed_step, Some(HireStep::D));
    assert_eq!(f.binding().native_session, adopted.native_session);
    assert_eq!(*f.backend.calls.lock().unwrap(), starts);

    f.finish(&f.backend, None).await;
    f.assert_started(1);
    assert_eq!(f.checks.models.load(Ordering::SeqCst), 1);
    assert_eq!(f.checks.folders.load(Ordering::SeqCst), 1);
    assert_eq!(f.remote.delivered_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn broca_hire_first_send_records_head_session_attribution() {
    use prefrontal_core_store::attribution::Subject;

    let f = Fixture::hiree(HireHarness::Broca);
    f.finish(&f.backend, None).await;
    f.assert_started(1);
    let binding = f.binding();
    let subject = Subject::Session {
        runner: "broca".into(),
        harness: "broca".into(),
        session: binding.native_session,
    };
    let page = f.backend.store.attribution_read(0, 100).unwrap();
    let facts: Vec<_> = page.facts.iter().filter(|fact| fact.subject == subject).collect();
    let [fact] = facts.as_slice() else { panic!("expected one attribution fact for {subject:?}, got {facts:?}") };
    assert_eq!(fact.workload, "head");
    assert_eq!(fact.alfonso.as_deref(), Some(HIREE));
    assert_eq!(fact.project_id.as_deref(), Some(PROJECT));
    assert_eq!(Some(fact.effective_from_ms), binding.adopted_at_ms);
}

#[tokio::test]
async fn broca_start_without_awaited_mark_rechecks_and_restarts_the_same_chat() {
    let f = Fixture::hiree(HireHarness::Broca);
    let pause = PauseStart {
        backend: &f.backend,
        before_first_send_wait: true,
        hit: Notify::new(),
    };
    interrupt(f.finish(&pause, None), &pause.hit).await;
    let pending = f.binding();
    assert!(pending.is_pending_broca_start());
    assert!(f
        .backend
        .store
        .typed_runner_head_first_send(&pending)
        .unwrap()
        .is_none());
    assert_eq!(f.request().last_completed_step, Some(HireStep::C));
    let other = f.dir.join("new-root");
    std::fs::create_dir(&other).unwrap();
    f.set_roots(&[&other]);
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::D,
        "placement_root_changed",
        HIREE,
    );
    assert!(f.remote.notes.lock().unwrap().is_empty());
    assert_eq!(f.backend.syncs.load(Ordering::SeqCst), 1);

    f.set_roots(&[&other, f.dir.path()]);
    f.finish(&f.backend, None).await;
    f.assert_started(1);
    assert_eq!(f.binding().native_session, pending.native_session);
    assert_eq!(f.backend.syncs.load(Ordering::SeqCst), 2);
    assert_eq!(f.backend.compositions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broca_awaited_mark_resumes_without_start_and_recorded_note_ignores_folder_changes() {
    let mut f = Fixture::hiree(HireHarness::Broca);
    let pause = PauseStart {
        backend: &f.backend,
        before_first_send_wait: false,
        hit: Notify::new(),
    };
    interrupt(f.finish(&pause, None), &pause.hit).await;
    let binding = f.binding();
    assert!(binding.is_pending_broca_start());
    assert!(f
        .backend
        .store
        .typed_runner_head_first_send(&binding)
        .unwrap()
        .unwrap()
        .is_awaiting(&binding));
    assert!(f.backend.registered.lock().unwrap().is_empty());
    assert_eq!(f.request().last_completed_step, Some(HireStep::C));

    f.checks.revoked.store(true, Ordering::SeqCst);
    f.checks.removed_model.store(true, Ordering::SeqCst);
    f = f.reopen();
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::E,
        "folder_not_approved",
        HIREE,
    );
    assert_eq!(f.request().last_completed_step, Some(HireStep::D));
    assert_eq!(
        *f.backend.registered.lock().unwrap(),
        [binding.native_session.clone()]
    );
    assert_eq!(f.backend.syncs.load(Ordering::SeqCst), 1);
    assert!(f.remote.notes.lock().unwrap().is_empty());
    let public = f
        .runtime
        .runner_head_send_using(
            HIREE,
            json!({"send_id":NOTE,"prompt":"not the note"}),
            &NotePort(&f, &binding),
            &super::super::broca::captured_describe(),
        )
        .await
        .unwrap_err();
    assert_eq!(public.code, "hire_unfinished");

    f.checks.revoked.store(false, Ordering::SeqCst);
    *f.remote.pause.lock().unwrap() = Some(false);
    interrupt(f.finish(&f.backend, None), &f.remote.hit).await;
    assert!(f.remote.notes.lock().unwrap().is_empty());
    assert_eq!(f.request().last_completed_step, Some(HireStep::D));
    assert!(f
        .backend
        .store
        .replay_typed_runner_head_first_send(&binding, NOTE)
        .unwrap()
        .is_some());

    f.set_roots(&[]);
    f.checks.revoked.store(true, Ordering::SeqCst);
    f = f.reopen();
    f.finish(&f.backend, None).await;
    f.assert_started(1);
    assert_eq!(f.binding().native_session, binding.native_session);
    assert_eq!(f.remote.delivered_calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.checks.models.load(Ordering::SeqCst), 1);
    assert_eq!(f.checks.folders.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn broca_workspace_head_rechecks_workspace_root_before_first_send() {
    let f = Fixture::new(HireHarness::Broca, HirePlacement::WorkspaceHead(WORKSPACE.into()));
    let root = f.dir.path().to_str().unwrap();
    let registry = Arc::new(WorkspaceRegistry(Mutex::new(workspace(
        Some(root),
        "approved",
    ))));
    f.runtime.set_identity_relay(registry.clone());
    let pause = PauseStart {
        backend: &f.backend,
        before_first_send_wait: false,
        hit: Notify::new(),
    };
    interrupt(f.finish(&pause, None), &pause.hit).await;
    let other = f.dir.join("new-workspace-root");
    std::fs::create_dir(&other).unwrap();
    *registry.0.lock().unwrap() = workspace(other.to_str(), "approved");
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::E,
        "placement_root_changed",
        WORKSPACE_HEAD,
    );
    assert!(f.remote.notes.lock().unwrap().is_empty());
    assert!(f.binding().is_pending_broca_start());

    *registry.0.lock().unwrap() = workspace(Some(root), "approved");
    f.finish(&f.backend, None).await;
    f.assert_started(0);
    assert_eq!(f.checks.folders.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn supervisor_notice_survives_crashes_on_either_side_of_insert() {
    for (preinsert, proposer, expected) in [
        (false, None, 1),
        (true, None, 1),
        (true, Some(WORKSPACE_HEAD), 1),
        (false, Some(HEAD), 0),
    ] {
        let f = Fixture::hiree(HireHarness::OpenCode2);
        // Interrupt before checkpoint E, then resume its completed effect to
        // model the exact durable state immediately before notice insertion.
        *f.remote.pause.lock().unwrap() = Some(true);
        interrupt(f.finish(&f.backend, proposer), &f.remote.hit).await;
        f.backend
            .store
            .checkpoint_hire_step(KEY, HireStep::E, HIREE, 3)
            .unwrap();
        if preinsert {
            f.runtime
                .notice_hire_supervisor(&f.request(), HIREE, proposer)
                .unwrap();
        }
        assert_eq!(f.request().last_completed_step, Some(HireStep::E));
        assert!(f.request().terminal_reply().is_none());

        f.finish(&f.backend, proposer).await;
        f.assert_started(expected);
        assert_eq!(f.remote.delivered_calls.load(Ordering::SeqCst), 1);
    }
    let f = Fixture::new(HireHarness::OpenCode2, HirePlacement::Head(PROJECT.into()));
    f.finish(&f.backend, None).await;
    f.assert_started(0);
}

#[tokio::test]
async fn before_new_start_revoked_approval_fails_and_retirement_abandons() {
    let f = Fixture::new(HireHarness::OpenCode2, HirePlacement::Head(PROJECT.into()));
    f.checks.revoked.store(true, Ordering::SeqCst);
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::D,
        "folder_not_approved",
        HEAD,
    );
    assert!(f.backend.calls.lock().unwrap().is_empty());
    f.backend
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent_identity_replica_agent SET terminal_reason='deleted', terminal_at_ms=3 WHERE agent_id=?1",
                [HEAD],
            )
        })
        .unwrap();
    let reply = f.finish(&f.backend, None).await;
    assert_eq!(
        reply,
        HireReply::Abandoned {
            code: "hire_abandoned".into(),
            agent_id: HEAD.into()
        }
    );
    assert_eq!(f.request().terminal_reply(), Some(&reply));
    assert!(f.backend.calls.lock().unwrap().is_empty());
    let released = f
        .backend
        .store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT claim_released_at_ms IS NOT NULL FROM hire_requests WHERE request_key=?1",
                [KEY],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap();
    assert!(released);
}

#[tokio::test]
async fn returned_start_and_note_errors_remain_resumable_at_their_step() {
    let f = Fixture::hiree(HireHarness::Broca);
    f.backend.fail_sync_once.store(true, Ordering::SeqCst);
    // An unreachable runner is named as such, so a deferred catalog hire knows to retry.
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::D,
        "runner_unavailable",
        HIREE,
    );
    assert_eq!(f.request().last_completed_step, Some(HireStep::C));
    let reserved = f.binding().native_session;
    f.remote.refuse_once.store(true, Ordering::SeqCst);
    assert_failed(
        f.finish(&f.backend, None).await,
        HireStep::E,
        "note_failed",
        HIREE,
    );
    assert_eq!(f.request().last_completed_step, Some(HireStep::D));
    assert!(f.remote.notes.lock().unwrap().is_empty());
    f.finish(&f.backend, None).await;
    f.assert_started(1);
    assert_eq!(f.binding().native_session, reserved);
}

#[tokio::test]
async fn thalamus_unadvertised_start_and_adoption_return_runner_unsupported() {
    for group in ["host_start", "adopt"] {
        let mut f = Fixture::hiree(HireHarness::OpenCode2);
        let mut answer = if group == "adopt" {
            describe(&["plans"])
        } else {
            describe(&["plans", "adopt"])
        };
        if group == "host_start" {
            answer.as_object_mut().unwrap().remove("extensions");
        }
        f.backend.broca_describe = Some(answer);
        assert_failed(
            f.finish(&f.backend, None).await,
            HireStep::D,
            "runner_unsupported",
            HIREE,
        );
        assert!(f.backend.calls.lock().unwrap().is_empty());
        f.backend.broca_describe = None;
        f.finish(&f.backend, None).await;
        f.assert_started(1);
    }
}
