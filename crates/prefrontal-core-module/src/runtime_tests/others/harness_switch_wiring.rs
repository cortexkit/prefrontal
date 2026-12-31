use std::{future, path::Path, time::Duration};

use prefrontal_core_module::scope_owner::{self, AcceptedSync, ScopeOwner, ScopeSyncPort};
use prefrontal_core_store::{
    inbox::InboxTarget,
    runner_head::switch_harness::{
        app::{SwitchCall, SwitchState, SwitchStep, SwitchStepState, SwitchStopCode},
        HarnessSwitch, StartSwitch,
    },
};
use subc_client_rs::{
    test_support::{FrameType, ModuleHarness},
    RouteBindRequest, RouteHandle,
};
use subc_protocol::scope::{ScopeRecord, ScopeRecordOutcome, ScopeRecordResult};
use subc_protocol::{BindIdentity, Principal, RouteTarget};
use tokio::task::JoinHandle;

use super::*;
use crate::{bind_identity_tests::initialized_handler_with_manager, harness_switch_app as app};
use app::tests::{owner_catalog, seed_source_at, start_params, AGENT};

#[path = "harness_switch_wiring/broca_restart.rs"]
mod broca_restart;
#[path = "harness_switch_wiring/mc_preview.rs"]
mod mc_preview;
#[path = "harness_switch_wiring/model_list.rs"]
mod model_list;
#[path = "harness_switch_wiring/owners.rs"]
mod owners;
#[path = "harness_switch_wiring/request_samples.rs"]
mod request_samples;
#[path = "harness_switch_wiring/retire.rs"]
mod retire;
#[path = "harness_switch_wiring/sealed.rs"]
mod sealed;
#[path = "harness_switch_wiring/session_hold.rs"]
mod session_hold;
#[path = "harness_switch_wiring/staged_catalog.rs"]
mod staged_catalog;
#[path = "harness_switch_wiring/startup_recovery.rs"]
mod startup_recovery;
use owners::{Call, Owners};

const LIMIT: Duration = Duration::from_secs(15);

// Let the real scope owner publish every staged binding to a daemon that accepts it.
struct AcceptScopes;

#[subc_client_rs::async_trait]
impl ScopeSyncPort for AcceptScopes {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, subc_client_rs::ScopeCallError> {
        Ok(AcceptedSync {
            generation,
            results: scopes
                .into_iter()
                .map(|scope| ScopeRecordResult {
                    scope_ref: scope.scope_ref,
                    scope_epoch: scope.scope_epoch,
                    outcome: ScopeRecordOutcome::Created,
                    code: None,
                    message: None,
                    version: Some(1),
                    parent_state: None,
                })
                .collect(),
            ended: vec![],
        })
    }
}

fn sync_scopes(store: Arc<AlfonsoCoreStore>) -> JoinHandle<()> {
    scope_owner::spawn_sync_loop(
        Arc::new(ScopeOwner::new(store, AcceptScopes, PREFRONTAL_MODULE_ID)),
        future::pending(),
    )
}

struct Rig {
    state: Arc<crate::CoreState>,
    owners: Arc<Owners>,
    daemon: JoinHandle<()>,
    scopes: JoinHandle<()>,
    module: ModuleHarness,
    route: RouteHandle,
    root: PathBuf,
    logs: prefrontal_base::log_capture::LogCapture,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl Rig {
    async fn new(source: &str, late_landing: bool) -> Self {
        use prefrontal_core_module::persona_selection_test_support::default_persona_pin;
        Self::with_persona(source, late_landing, default_persona_pin).await
    }

    async fn with_persona(
        source: &str,
        late_landing: bool,
        pin: impl FnOnce(&Path) -> Value,
    ) -> Self {
        let logs = prefrontal_base::log_capture::LogCapture::default();
        let subscriber = tracing::subscriber::set_default(logs.clone());
        let (handler, root) = initialized_handler_with_manager(|manager| {
            manager.use_route_cooldown_recorder_for_test(Arc::new(model_list::Loaded));
        });
        let state = handler.state().unwrap();
        seed_source_at(&state.store, source, root.to_str().unwrap());
        use prefrontal_core_module::persona_selection_test_support::{
            publish_catalog, seed_applied_head_persona,
        };
        publish_catalog(&state.manager, &root, &[pin(&root)]).await;
        seed_applied_head_persona(&state.store, AGENT);
        let owners = Arc::new(Owners::new(late_landing));
        let daemon = owners.start(&handler.inner.connection_file_path).await;
        let scopes = sync_scopes(state.store.clone());
        let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(197, 1),
                    RouteTarget::ManagementSurface {
                        module_id: PREFRONTAL_MODULE_ID.into(),
                    },
                    BindIdentity::new("fed-phone:00f1e2d3c4b5a697", "ckios-install"),
                )
                .with_principal(Principal::Reserved {
                    module_id: "callosum".into(),
                }),
            )
            .await;
        Self {
            state,
            owners,
            daemon,
            scopes,
            module,
            route,
            root,
            logs,
            _subscriber: subscriber,
        }
    }

    async fn request(&mut self, method: &str, params: Value) -> Value {
        let corr = self
            .module
            .send_request(
                self.route,
                json!({"method":method,"params":params})
                    .to_string()
                    .into_bytes(),
            )
            .await;
        let frame = tokio::time::timeout(LIMIT, self.module.read_reply(self.route, corr))
            .await
            .unwrap_or_else(|_| panic!("{method} timed out"));
        let mut body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "{method}: {body}; replies requested from owners: {:?}",
            names(&self.owners.calls()),
        );
        body.as_object_mut().unwrap().remove("result").unwrap()
    }

    async fn start(&mut self, to: &str) -> String {
        let mut params = start_params(to);
        params["noticeShown"] = json!(true);
        self.request(app::START, params).await["switchId"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    /// Simulate a driver from before admission required sealed history.
    fn drive_legacy_copy(&self, to: &str) -> String {
        let id = "legacy-copy";
        let source = self
            .state
            .store
            .runner_head_binding(AGENT)
            .unwrap()
            .unwrap();
        assert_eq!(
            self.state
                .store
                .start_app_runner_head_switch(
                    id,
                    AGENT,
                    Some(&source),
                    to,
                    &start_params(to)["model"],
                    now_ms() as i64,
                )
                .unwrap(),
            StartSwitch::Held,
        );
        app::drivers(&self.state).signal(id);
        id.into()
    }

    fn row(&self, id: &str) -> HarnessSwitch {
        self.state
            .store
            .app_runner_head_switch(id)
            .unwrap()
            .unwrap()
    }

    fn held(&self) -> bool {
        self.state
            .store
            .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
            .unwrap()
    }

    async fn wait(&self, why: &str, condition: impl FnMut() -> bool) {
        assert!(
            eventually(condition).await,
            "{why}; owner calls: {:?}; logs: {:?}",
            names(&self.owners.calls()),
            self.logs.entries(),
        );
    }

    async fn done(&self, id: &str) {
        self.wait("switch did not finish its notice obligations", || {
            let row = self.row(id);
            row.state == SwitchState::Done && row.app.unwrap().done_notice_sent
        })
        .await;
        assert!(!self.held());
    }

    async fn close(mut self) {
        self.module.shutdown().await;
        self.scopes.abort();
        let _ = self.scopes.await;
        self.daemon.abort();
        let _ = self.daemon.await;
    }
}

async fn eventually(mut condition: impl FnMut() -> bool) -> bool {
    tokio::time::timeout(LIMIT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}

fn names(calls: &[Call]) -> Vec<(&str, &str)> {
    calls
        .iter()
        .map(|call| (call.owner.as_str(), call.method.as_str()))
        .collect()
}

const THALAMUS: &str = "thalamus-harness";
const BROCA: &str = "broca";
const CONTEXT: &str = "magic-context";
const ENTORHINAL: &str = "entorhinal";

const FIRST_STEPS: &[(&str, &str)] = &[
    (THALAMUS, "harness_move.freeze"),
    (CONTEXT, "wrapup.start"),
    (THALAMUS, "harness_move.translate"),
];
const MEMORY: &[(&str, &str)] = &[
    (CONTEXT, "move.check"),
    ("aft", "agent_data.copy_session"),
    (CONTEXT, "move.run"),
];
const ENTORHINAL_CUTOVER: &[(&str, &str)] = &[
    (ENTORHINAL, "agent.register_session"),
    (ENTORHINAL, "agent.end_session"),
];

impl Rig {
    fn assert_cutover(&self, id: &str, harness: &str) -> Option<String> {
        let store = &self.state.store;
        let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(binding.harness, harness);
        assert_eq!(
            binding.runner_module,
            if harness == BROCA { BROCA } else { THALAMUS }
        );
        assert_ne!(binding.native_session, app::tests::OLD);
        assert!(binding.adopted_at_ms.is_some());
        let agent = store.get_agent_row(AGENT).unwrap().unwrap();
        if harness == BROCA {
            let subject = prefrontal_core_store::attribution::Subject::Session {
                runner: BROCA.into(),
                harness: BROCA.into(),
                session: binding.native_session.clone(),
            };
            let page = store.attribution_read(0, 100).unwrap();
            let facts: Vec<_> = page
                .facts
                .iter()
                .filter(|fact| fact.subject == subject)
                .collect();
            let [fact] = facts.as_slice() else {
                panic!("expected one attribution fact for {subject:?}, got {facts:?}")
            };
            assert_eq!(fact.workload, "head");
            assert_eq!(fact.alfonso.as_deref(), Some(AGENT));
            assert_eq!(fact.project_id, agent.project_id);
            assert_eq!(Some(fact.effective_from_ms), binding.adopted_at_ms);
        }
        assert_eq!(agent.residence.unwrap().epoch, 4);
        let conn = rusqlite::Connection::open(self.root.join("store.sqlite")).unwrap();
        let bindings: i64 = conn
            .query_row(
                "SELECT count(*) FROM runner_head_binding WHERE agent_id=?1",
                [AGENT],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(bindings, 1);
        let registration: (String, String, i64) = conn.query_row(
            "SELECT harness,native_session,residence_epoch FROM entorhinal_head_registration WHERE agent_id=?1",
            [AGENT], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).unwrap();
        assert_eq!(registration, (harness.into(), binding.native_session, 4));
        let mut query = conn.prepare("SELECT json_extract(notice_json,'$.content.text') FROM inbox_item WHERE idempotency_key=?1").unwrap();
        let notices: Vec<String> = query
            .query_map([format!("{id}:done")], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(notices.len(), if harness == BROCA { 0 } else { 1 });
        notices.into_iter().next()
    }
}

#[tokio::test]
async fn live_targets_read_the_destination_role_without_a_session_scope() {
    let mut rig = Rig::new("opencode2", false).await;
    rig.owners.describe_thalamus(
        "opencode2",
        serde_json::from_str(include_str!(
            "../../../../../test-vectors/thalamus-harness-move-describe-v1/describe-opencode2.json"
        ))
        .unwrap(),
    );
    rig.owners
        .describe_thalamus("antigravity", app::tests::recorded_antigravity_describe());

    let list = rig.request(app::TARGETS, json!({"agentId": AGENT})).await;
    let entries = list["targets"].as_array().unwrap();
    let antigravity = entries
        .iter()
        .find(|t| t["harness"] == "antigravity")
        .unwrap();
    assert_eq!(antigravity["offered"], false);
    assert_eq!(antigravity["reason"], "sealed_history_source_unsupported");
    let claude = entries
        .iter()
        .find(|t| t["harness"] == "claude-code")
        .unwrap();
    assert_eq!(claude["offered"], false);
    assert_eq!(claude["reason"], "sealed_history_source_unsupported");

    let descriptions: Vec<_> = rig
        .owners
        .calls()
        .into_iter()
        .filter(|call| call.owner == THALAMUS && call.method == "role.describe")
        .collect();
    // History admission uses management routes. There is no reason to inspect
    // the old chat once the runner says it can't seal.
    let (scoped, unscoped): (Vec<_>, Vec<_>) = descriptions
        .into_iter()
        .partition(|call| !call.route["scope"].is_null());
    assert!(scoped.is_empty(), "{scoped:?}");
    let mut asked = std::collections::BTreeMap::<_, usize>::new();
    for call in unscoped {
        let harness = call.route["identity"]["harness"].as_str().unwrap();
        *asked.entry(harness.to_owned()).or_default() += 1;
        assert_eq!(
            call.route["target"],
            json!(RouteTarget::ManagementSurface {
                module_id: THALAMUS.into()
            })
        );
        assert_eq!(
            call.route["identity"],
            json!(BindIdentity::new(harness, "prefrontal-switch-describe"))
        );
        assert_eq!(call.params, json!({}));
    }
    // Each harness says whether it seals, the old one once for all pairs.
    assert_eq!(
        asked,
        [
            ("antigravity", 1),
            ("claude-code", 1),
            ("opencode2", 1),
            ("pi", 1)
        ]
        .map(|(harness, times)| (harness.to_owned(), times))
        .into()
    );
    assert!(rig.owners.switch_calls().is_empty());
    assert!(!rig.held());
    rig.close().await;
}

#[tokio::test]
async fn legacy_copy_driver_uses_the_owner_ports_in_each_direction() {
    let mut done_prompt = None;
    for (from, to) in [
        ("opencode2", "claude-code"),
        ("claude-code", "opencode2"),
        ("opencode2", BROCA),
    ] {
        let rig = Rig::new(from, false).await;
        let id = rig.drive_legacy_copy(to);
        if to == BROCA {
            rig.wait("old Thalamus chat was not released", || {
                rig.owners
                    .switch_calls()
                    .iter()
                    .any(|call| call.method == "session.release")
            })
            .await;
            assert!(rig.held(), "the hold must outlast the old chat's release");
            assert_eq!(
                rig.state
                    .store
                    .runner_head_binding(AGENT)
                    .unwrap()
                    .unwrap()
                    .native_session,
                app::tests::OLD
            );
            rig.owners.settle_release.notify_one();
        }
        rig.done(&id).await;
        let notice = rig.assert_cutover(&id, to);
        let calls = rig.owners.switch_calls();
        let mut expected = FIRST_STEPS.to_vec();
        if to == BROCA {
            expected.push((BROCA, "session.import"));
            expected.extend_from_slice(MEMORY);
            expected.extend([(BROCA, "session.install_view"), (BROCA, "session.send")]);
            expected.extend_from_slice(ENTORHINAL_CUTOVER);
            expected.push((THALAMUS, "session.release"));
            let send = calls
                .iter()
                .find(|call| call.method == "session.send")
                .unwrap();
            assert_eq!(send.params["send_id"], format!("{id}:first"));
            assert_eq!(send.params["prompt"], done_prompt.as_deref().unwrap());
        } else {
            done_prompt = notice;
            expected.extend_from_slice(MEMORY);
            expected.extend([
                (THALAMUS, "harness_move.install_view"),
                (THALAMUS, "harness.host_start"),
                (THALAMUS, "session.adopt"),
            ]);
            expected.extend_from_slice(ENTORHINAL_CUTOVER);
        }
        assert_eq!(names(&calls), expected, "{from} -> {to}");
        let row = rig.row(&id);
        let destination = row.destination.as_ref().unwrap();
        let copy = calls.iter().find(|call| call.owner == "aft").unwrap();
        assert_eq!(
            copy.params,
            json!({
                "request_key": format!("{id}:code_history"),
                "from": {"harness": from, "session": app::tests::OLD},
                "to": {"harness": to, "session": destination.native_session},
                "folder": rig.root.to_str().unwrap(),
            })
        );
        assert_eq!(
            copy.route["target"],
            json!(RouteTarget::ManagementSurface {
                module_id: "aft".into()
            })
        );
        assert_eq!(
            copy.route["identity"],
            json!(BindIdentity::new("prefrontal", "harness-move"))
        );
        assert!(copy.route["scope"].is_null());
        request_samples::assert_cutover_requests(&calls, &rig.row(&id), done_prompt.as_deref());
        // Thalamus reads the old chat from the route's bind identity. Its move
        // operations refuse a `session_ref` member, and freeze and abort take no
        // members at all (test-vectors/harness-switch-ops-v3/*.request.json).
        for call in calls
            .iter()
            .filter(|call| call.owner == THALAMUS && call.method.starts_with("harness_move."))
        {
            assert!(call.params.get("session_ref").is_none(), "{call:?}");
            if matches!(
                call.method.as_str(),
                "harness_move.freeze" | "harness_move.abort"
            ) {
                assert_eq!(call.params, json!({}), "{call:?}");
            }
        }
        rig.close().await;
    }
}

fn insert_open_switch(store: &AlfonsoCoreStore, id: &str) {
    use prefrontal_core_store::runner_head::switch_harness::app::FreezeReceipt;

    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    let now = now_ms() as i64;
    assert_eq!(
        store
            .start_app_runner_head_switch(
                id,
                AGENT,
                Some(&source),
                "claude-code",
                &start_params("claude-code")["model"],
                now
            )
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store
        .mark_app_runner_head_switch_call_attempted(id, SwitchCall::Freeze, now)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_freeze_reply(id, FreezeReceipt::Frozen, None, now)
        .unwrap());
}

#[tokio::test]
async fn refused_memory_check_reaches_the_switch_row_and_app_status() {
    let mut rig = Rig::new("opencode2", false).await;
    let obstacles = json!([
        {"code":"history_changed","count":1},
        {"code":"history_changed","count":2}
    ]);
    rig.owners
        .reply_to_next_check(json!({"ok":false,"obstacles":obstacles}));

    let id = rig.drive_legacy_copy("claude-code");
    rig.wait("switch did not abort after refused memory check", || {
        rig.row(&id).state == SwitchState::Aborted
    })
    .await;
    let expected = json!({"obstacles":obstacles});
    let abort = rig.row(&id).app.unwrap().abort.unwrap();
    assert_eq!(abort.reason.code, SwitchStopCode::CheckFailed);
    assert_eq!(abort.reason.detail.as_ref(), Some(&expected));

    let reply = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    let stopped = &reply["switch"]["stopped"];
    assert_eq!(stopped["code"], "check_failed");
    assert_eq!(stopped["detail"], expected);

    let warnings: Vec<_> = rig
        .logs
        .entries()
        .into_iter()
        .filter(|(level, fields)| {
            *level == tracing::Level::WARN
                && fields.contains("Magic Context refused the memory move check")
        })
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let fields = &warnings[0].1;
    assert!(fields.contains(&format!("switch_id={id:?}")), "{fields}");
    assert!(fields.contains(&format!("agent_id={AGENT:?}")), "{fields}");
    assert!(
        fields.contains(&format!("obstacles={obstacles}")),
        "{fields}"
    );
    rig.close().await;
}

#[tokio::test]
async fn live_cancel_schedules_cleanup_without_waiting_for_startup_scan() {
    let mut rig = Rig::new("opencode2", false).await;
    let id = "pending-cleanup";
    insert_open_switch(&rig.state.store, id);
    assert!(rig.held());
    let reply = rig.request(app::CANCEL, json!({"switchId":id})).await;
    assert_eq!(reply["switch"]["state"], "aborted");
    assert_eq!(reply["switch"]["stopped"]["code"], "cancelled");
    assert_eq!(
        names(&rig.owners.switch_calls()),
        [(THALAMUS, "harness_move.abort")]
    );
    assert!(!rig.held());
    rig.close().await;
}

fn awaiting_receipt(store: &AlfonsoCoreStore) -> String {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::{
        ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
        InboxContext, RenderedMember,
    };

    let target = InboxTarget::Head(AGENT.into());
    let now = now_ms() as i64;
    let item = store
        .inbox_insert(
            &InboxContext::core("ordinary", Attention::Wake),
            &target,
            &Notice::new(
                "late-landing",
                Content::text("queued notice"),
                Attention::Wake,
            ),
            &[],
            now - 60_000,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let reply = store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: vec![item.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 3,
            observation: ActivityObservation {
                boot_id: "test".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    let ClaimReply::Claimed(claim) = reply else {
        panic!("expected a runnable delivery, got {reply:?}")
    };
    let attempt = claim.attempt.attempt_id;
    let bytes = store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: attempt.clone(),
            members: vec![RenderedMember {
                item_id: item,
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"notice".to_vec(),
            bytes_hash: "notice-hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    assert_eq!(bytes, BytesReply::Ready);
    assert!(store.inbox_mark_sending(&attempt, now).unwrap());
    store.inbox_mark_send_returned(&attempt, now).unwrap();
    attempt
}

#[tokio::test]
async fn live_try_again_after_source_advanced_and_late_landing_adopts_once() {
    use prefrontal_core_store::inbox::ReceiptOutcome;

    let mut rig = Rig::new("opencode2", true).await;
    let attempt = awaiting_receipt(&rig.state.store);
    let id = rig.drive_legacy_copy("claude-code");
    rig.wait("Magic Context did not receive move.run", || {
        rig.owners
            .switch_calls()
            .iter()
            .any(|call| call.method == "move.run")
    })
    .await;
    assert!(rig.row(&id).app.unwrap().point_of_no_return_at_ms.is_some());
    rig.state
        .store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, now_ms() as i64 + 1)
        .unwrap();
    assert!(rig.row(&id).source_received);
    rig.owners.settle_move_run.notify_one();

    rig.wait("source_advanced did not stop the switch", || {
        rig.row(&id).state == SwitchState::Stuck
    })
    .await;
    let status = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    assert_eq!(status["switch"]["stopped"]["code"], "source_advanced");
    assert_eq!(
        names(&rig.owners.switch_calls()),
        [FIRST_STEPS, MEMORY].concat()
    );
    assert!(rig.held());
    assert_eq!(rig.start("claude-code").await, id);
    rig.done(&id).await;
    assert!(rig.assert_cutover(&id, "claude-code").is_some());
    assert_eq!(
        names(&rig.owners.switch_calls()),
        [
            FIRST_STEPS,
            MEMORY,
            &[
                (THALAMUS, "harness.host_start"),
                (THALAMUS, "session.adopt")
            ],
            ENTORHINAL_CUTOVER
        ]
        .concat()
    );
    let status = rig.request(app::STATUS, json!({"agentId":AGENT})).await;
    let first_view = status["switch"]["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|step| step["name"] == "first_view")
        .unwrap();
    assert_eq!(first_view["state"], "failed");
    rig.close().await;
}

#[tokio::test]
async fn startup_settles_an_aborted_switchs_notice_debt_without_a_stale_notice() {
    let scratch = prefrontal_test_support::ScratchDir::new("app-switch-notice-restart");
    let path = scratch.path().join("store.sqlite");
    let descriptor = prefrontal_core_store::production_descriptor(path.to_string_lossy());
    let id = "aborted-switch-with-debt";
    {
        let store = crate::open_store(&descriptor).unwrap();
        seed_source_at(&store, "opencode2", scratch.path().to_str().unwrap());
        insert_open_switch(&store, id);
        let now = now_ms() as i64;
        store
            .cancel_app_runner_head_switch(id, "cancelled", now)
            .unwrap();
        assert!(store
            .mark_app_runner_head_switch_stuck(
                id,
                SwitchStopCode::AbortUnconfirmed,
                "cleanup unconfirmed",
                now
            )
            .unwrap());
        assert_eq!(
            store
                .start_app_runner_head_switch(
                    id,
                    AGENT,
                    None,
                    "claude-code",
                    &start_params("claude-code")["model"],
                    now
                )
                .unwrap(),
            StartSwitch::AlreadyHeld(id.into())
        );
        assert!(store.abort_runner_head_switch(id, now).unwrap());
        assert_eq!(
            store.app_runner_head_switches_needing_driver().unwrap(),
            [id]
        );
    }

    let connection = scratch.path().join("connection.json");
    let owners = Arc::new(Owners::default());
    let daemon = owners.start(&connection).await;
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.into(),
        connection,
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    let mut handle = None;
    let mut module = ModuleHarness::start(
        |opened| {
            handle = Some(opened);
            handler.clone()
        },
        std::iter::empty(),
    )
    .await;
    let mut ack = handler.inner.startup_ack.get().unwrap().clone();
    ack.storage = Some(serde_json::to_value(descriptor).unwrap());
    let (attempt, prepared) = handler.prepare_hello(&ack).unwrap();
    handler
        .finish_hello(attempt, prepared, &handle.unwrap(), None, false)
        .await
        .unwrap();
    let state = handler.state().unwrap();
    let row = || state.store.app_runner_head_switch(id).unwrap().unwrap();
    assert!(
        eventually(|| row().app.unwrap().stuck_notice_sent_through == 1).await,
        "startup did not settle the notice debt"
    );
    assert_eq!(row().state, SwitchState::Aborted);
    assert!(state
        .store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    let conn = rusqlite::Connection::open(path).unwrap();
    let delivered: i64 = conn
        .query_row(
            "SELECT count(*) FROM user_notice WHERE key=?1",
            [format!("{id}:stuck:1")],
            |r| r.get(0),
        )
        .unwrap();
    // The switch left its stuck episode when it was aborted, so that episode's
    // notice is stale: the debt is settled without telling the person.
    assert_eq!(delivered, 0);
    assert!(
        owners.switch_calls().is_empty(),
        "terminal recovery called an owner: {:?}",
        owners.switch_calls()
    );
    module.shutdown().await;
    daemon.abort();
    let _ = daemon.await;
}
