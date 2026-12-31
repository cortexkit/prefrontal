use std::sync::{Arc, Mutex};

use prefrontal_base::agent_identity_relay::{IdentityRelay, RelayFailure};
use prefrontal_base::import_run::{retry_row, Driver, OwnerOutcome, Owners, Sources};
use prefrontal_core_store::import_run::{
    FrozenPick, FrozenProject, ImportAdvance, ImportCall, ImportChat, ImportRow, ImportRowState,
    ImportRunState, ImportStep, NewImportRun,
};
use prefrontal_core_store::runner_head_typed::ImportAdoptionFilter::{
    All, Backstop, CompactionWait,
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use tokio::sync::Notify;

use super::super::super::imported_chat::{
    adopt_import_with, adopt_waiting_imports, replace_plan, sealed_import_model,
};
use super::*;
use crate::fetch_plan::{admission::OP_SESSION_BASELINE, plan::FetchPlan};
use crate::runner_head::{ADOPT_IMPORT_GROUP, OP_ROLE_DESCRIBE};

const RUN: &str = "first-import";
const AGENT: &str = "agent_import_test";
const PERSONA: &str = "persona-revision";
const NOW: i64 = 20;

struct Fixed;

impl Sources for Fixed {
    fn now_ms(&self) -> i64 {
        NOW
    }
    fn fill_random(&self, _: &mut [u8]) {
        panic!("the staged session is already frozen")
    }
}

#[async_trait::async_trait]
impl IdentityRelay for Fixed {
    async fn call(&self, op: &str, _: Value) -> std::result::Result<Value, RelayFailure> {
        panic!("unexpected identity call {op}");
    }
}

struct Fixture {
    scratch: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    script: Arc<Mutex<Script>>,
}

#[derive(Default)]
struct Script {
    calls: Vec<String>,
    runner_requests: Vec<(String, Value)>,
    composed: usize,
    declares_adopt: bool,
    stale_once: bool,
    refuse_start_once: bool,
    change_persona_once: bool,
    lose_adopt_reply: bool,
    pause_register: bool,
    import_group: bool,
    import_ops: Vec<String>,
    import_requests: Vec<Value>,
    import_reply: ImportReply,
    legacy_import: bool,
    no_compaction: bool,
}

#[derive(Default)]
enum ImportReply {
    #[default]
    Success,
    Lost,
    Stale,
    Drift,
    OwnerReserved,
    Refused,
    MoveModelMismatch,
    Recorded(&'static str),
}

impl Fixture {
    fn new(harness: &str, script: Script) -> Self {
        let scratch = ScratchDir::new("chat-import-adopt");
        let store = open(&scratch);
        let root = scratch.to_str().unwrap();
        let mut pick = FrozenPick {
            row_id: "head".into(),
            chat: ImportChat {
                harness: (if harness == "broca" {
                    "oh-my-pi"
                } else {
                    harness
                })
                .into(),
                session: "old-session".into(),
            },
            name: "Import head".into(),
            tag: "TEST".into(),
            model: json!({"provider":"provider","model":"model","variant":"large"}),
            persona: "alfonso".into(),
            avatar: None,
            folder: root.into(),
            project_root: root.into(),
        };
        if script.legacy_import {
            pick.model["service_tier"] = json!("fast");
        }
        store
            .start_import_run(&NewImportRun {
                import_id: RUN.into(),
                request_key: "start".into(),
                body_digest: "digest".into(),
                started_at_ms: 10,
                projects: vec![FrozenProject {
                    row_id: "project".into(),
                    project_id: "project-1".into(),
                    workspace_id: "workspace-1".into(),
                    roots: vec![root.into()],
                    old_projects: vec![],
                    head: Some(pick.clone()),
                    hires: vec![],
                }],
            })
            .unwrap()
            .unwrap();
        store.with_board_write_for_test(|c| {
            c.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                       VALUES ('machine-test','local','local')", [])?;
            c.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
                       residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                       VALUES (?1,'Import head','TEST','head','project-1','machine-test',?2,?3,0,'live',10,10)",
                rusqlite::params![AGENT, harness, json!({"project_root":root}).to_string()])?;
            Ok(())
        }).unwrap();
        update(&store, "project", |row| row.state = ImportRowState::Done);
        update(&store, "head", |row| {
            row.state = ImportRowState::Running;
            row.step = ImportStep::Adopt;
            row.waiting_on = None;
            row.agent_id = Some(AGENT.into());
            row.calls.insert(
                "agent.create".into(),
                ImportCall {
                    attempted_at_ms: 10,
                    request_key: None,
                    install_claimed: false,
                    reply: Some(json!({"agent":{"agent_id":AGENT}})),
                },
            );
            row.binding = Some(ImportBinding {
                route_projection: None,
                catalog_guard: None,
                runner_module: (if harness == "broca" {
                    BROCA
                } else {
                    "thalamus-harness"
                })
                .into(),
                harness: harness.into(),
                native_session: Some("installed-session".into()),
                project_root: root.into(),
                model: pick.model,
                plan: Value::Null,
                plan_identity: String::new(),
                host_started_at_ms: None,
                adopted_at_ms: None,
                broca_session_name: (harness == "broca").then(|| "installed-session".into()),
            });
        });
        Self {
            scratch,
            store,
            script: Arc::new(Mutex::new(script)),
        }
    }

    fn reopen(self) -> Self {
        let Self {
            scratch,
            store,
            script,
        } = self;
        drop(store);
        let store = open(&scratch);
        Self {
            scratch,
            store,
            script,
        }
    }

    fn driver(&self) -> (Driver, Arc<Owner>) {
        let owner = Arc::new(Owner {
            store: Arc::clone(&self.store),
            script: Arc::clone(&self.script),
            interrupted: Notify::new(),
        });
        (
            Driver::new(
                Arc::clone(&self.store),
                Arc::new(Fixed),
                owner.clone(),
                Arc::new(Fixed),
            ),
            owner,
        )
    }

    fn live(&self) -> RunnerHeadBinding {
        live(&self.store)
    }
}

fn open(scratch: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "chat-import-adopt",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    )
}

fn row(store: &AlfonsoCoreStore, id: &str) -> ImportRow {
    store.import_row(RUN, id).unwrap().unwrap()
}

fn update(store: &AlfonsoCoreStore, id: &str, change: impl FnOnce(&mut ImportRow)) {
    let before = row(store, id);
    let mut next = before.clone();
    change(&mut next);
    assert_eq!(
        store.advance_import_row(&before, &next, NOW).unwrap(),
        ImportAdvance::Applied
    );
}

fn live(store: &AlfonsoCoreStore) -> RunnerHeadBinding {
    store.runner_head_binding(AGENT).unwrap().unwrap()
}

struct Owner {
    store: Arc<AlfonsoCoreStore>,
    script: Arc<Mutex<Script>>,
    interrupted: Notify,
}

#[async_trait::async_trait]
impl Owners for Owner {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        assert!(row(&self.store, "head").calls[req.call.as_str()]
            .reply
            .is_none());
        if req.call == OwnerCall::Compose {
            let (binding, reply) = compose(self, &req).await.unwrap();
            OwnerOutcome::Done {
                reply,
                binding: Some(binding),
            }
        } else {
            match adopt(self, &req).await {
                Ok(reply) => OwnerOutcome::Done {
                    reply,
                    binding: None,
                },
                Err(error) => error.outcome(),
            }
        }
    }

    async fn discard(&self, _: &str) -> OwnerOutcome {
        panic!("legacy adoption has no preparation to discard")
    }
}

#[async_trait::async_trait]
impl Effects for Owner {
    async fn compose_plan(&self, binding: &RunnerHeadBinding) -> Result<ImportPlan> {
        let mut script = self.script.lock().unwrap();
        script.calls.push("compose".into());
        script.composed += 1;
        let n = script.composed;
        let mut value = json!({"senders": [], "revision": n,
            "compaction_item": {"provider": MAGIC_CONTEXT, "preset": "head", "params": {}}});
        if binding.harness == BROCA {
            if script.no_compaction {
                value.as_object_mut().unwrap().remove("compaction_item");
            }
            if !script.legacy_import || n != 1 {
                value["model"] = binding.model.clone();
                value["model"]["service_tier"] = json!("fast");
            }
            value["senders"] =
                json!([
                    cortexkit_role_llm_runner::delivery_order::PlanSender::new("app-server")
                        .with_idle_start()
                        .with_interrupt()
                ]);
            value["system_text_items"] =
                json!([{"provider":prefrontal_core::MODULE_ID, "params":{"options":{}}}]);
        }
        Ok(ImportPlan {
            value,
            identity: format!("plan-{n}"),
            routes: Some(prefrontal_core_store::runner_head_typed::RouteProjection {
                protected: true,
                ..Default::default()
            }),
            catalog_guard: Some(prefrontal_core_store::catalog_plan::Guard {
                inputs: self.store.catalog_plan_inputs(AGENT).unwrap(),
                projection: None,
                persona: Some(prefrontal_core_store::PersonaRevisionWrite {
                    source_revision_hash: PERSONA.into(),
                    role: "swe-head".into(),
                    payload_json: "{}".into(),
                    template_bundle_json: "{}".into(),
                    created_at: NOW,
                }),
                signature: Default::default(),
            }),
            declares_adopt: script.declares_adopt,
        })
    }

    async fn approve(&self, root: &str, project: &str) -> Result<()> {
        assert!(Path::new(root).is_dir());
        assert_eq!(project, "project-1");
        let mut script = self.script.lock().unwrap();
        script.calls.push("approve".into());
        if std::mem::take(&mut script.change_persona_once) {
            self.store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "UPDATE agent SET persona_ref='@cortexkit/persona-base' WHERE agent_id=?1",
                        [AGENT],
                    )?;
                    Ok(())
                })
                .unwrap();
        }
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        let live = live(&self.store);
        assert!(row(&self.store, "head").record_committed);
        assert_eq!(live.host_started_at_ms, None);
        assert_eq!(live.adopted_at_ms, None);
        self.script.lock().unwrap().calls.push("sync".into());
        Ok(())
    }

    async fn runner_call(
        &self,
        binding: &RunnerHeadBinding,
        op: &str,
        params: Value,
    ) -> Result<Value> {
        assert_eq!(binding.harness, "pi");
        assert_eq!(binding.native_session, "installed-session");
        assert_eq!(live(&self.store).plan_identity, binding.plan_identity);
        assert!(
            row(&self.store, "head").calls[OwnerCall::SyncBinding.as_str()]
                .reply
                .is_some()
        );
        assert_eq!(params["plan"], binding.plan);
        // The runner reads the persona's text while it answers this call.
        assert_eq!(
            prefrontal_base::persona::ledger::applied_head_revision(&self.store, AGENT)
                .unwrap()
                .as_deref(),
            Some(PERSONA)
        );
        let lose = {
            let mut script = self.script.lock().unwrap();
            if let Some((_, previous)) = script
                .runner_requests
                .iter()
                .find(|(_, body)| body["send_id"] == params["send_id"])
            {
                assert_eq!(previous, &params);
                return Err(WireError::refusal("already_adopted"));
            }
            script.runner_requests.push((op.into(), params));
            script.calls.push(op.into());
            if op == OP_HOST_START && std::mem::take(&mut script.refuse_start_once) {
                return Err(WireError::refusal("fetch_unavailable"));
            }
            if op == OP_SESSION_ADOPT && std::mem::take(&mut script.stale_once) {
                return Err(WireError::refusal("plan_stale"));
            }
            op == OP_SESSION_ADOPT && std::mem::take(&mut script.lose_adopt_reply)
        };
        if lose {
            self.interrupted.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(json!({"applied_plan_digest": binding.plan_identity}))
    }

    async fn await_first_send(&self, binding: &RunnerHeadBinding) -> Result<()> {
        assert!(self
            .store
            .await_typed_runner_head_first_send(binding, NOW)
            .unwrap());
        self.script.lock().unwrap().calls.push("await".into());
        Ok(())
    }

    async fn register(&self, binding: &RunnerHeadBinding) -> Result<()> {
        let pause = std::mem::take(&mut self.script.lock().unwrap().pause_register);
        if pause {
            self.interrupted.notify_one();
            std::future::pending::<()>().await;
        }
        assert_eq!(binding.adopted_at_ms.is_some(), binding.harness != BROCA);
        self.script.lock().unwrap().calls.push("register".into());
        Ok(())
    }

    async fn adopt_imported_chat(
        &self,
        binding: &RunnerHeadBinding,
    ) -> std::result::Result<(), ErrorBody> {
        let previous = binding;
        let sealed = sealed_import_model(&self.store, binding)?;
        adopt_import_with(&self.store, binding, self, sealed, |_, model| async move {
            let mut composed = self.compose_plan(previous).await.unwrap();
            composed.value["model"] = model.selection();
            let agent = self.store.get_agent_row(AGENT).unwrap().unwrap();
            replace_plan(
                &self.store,
                previous,
                agent.residence.as_ref().unwrap(),
                FetchPlan {
                    catalog_guard: composed.catalog_guard,
                    head_route_projection: composed.routes,
                    value: composed.value,
                    identity: composed.identity,
                    composition_digest: String::new(),
                    tool_names: vec![],
                    provider_observations: Default::default(),
                    left_out_providers: None,
                    retained_providers: Default::default(),
                    unavailable_system_text: Default::default(),
                    system_text_preset_required: None,
                    provider_fingerprints: Default::default(),
                    tool_definitions: Default::default(),
                    app_server_state: Default::default(),
                    module_hooks: Default::default(),
                    tool_routes: Default::default(),
                },
                &model,
            )
        })
        .await
    }
}

#[async_trait::async_trait]
impl RunnerHeadPort for Owner {
    async fn call(&self, method: &str, params: Value) -> std::result::Result<Value, ErrorBody> {
        let mut script = self.script.lock().unwrap();
        script.import_ops.push(method.into());
        match method {
            OP_ROLE_DESCRIBE => Ok(json!({"capabilities": if script.import_group {
                vec![ADOPT_IMPORT_GROUP, crate::llm_runner_consumer::session_retention::GROUP]
            } else { vec![] }})),
            OP_SESSION_BASELINE => {
                Ok(json!({"state":"ready","baseline":{"composition_digest":"owners-plan"}}))
            }
            OP_SESSION_ADOPT => {
                let binding = live(&self.store);
                assert_eq!(params["plan"], binding.plan);
                assert_eq!(params["plan"]["senders"][0]["module"], "app-server");
                assert_eq!(
                    params["plan"]["model"],
                    json!({
                        "provider":"provider","model":"model","variant":"large","service_tier":"fast"
                    })
                );
                assert_eq!(params["plan"]["compaction_item"]["preset"], "head");
                assert!(params.get("retention_policy").is_none());
                if let Some(repeat) = script
                    .import_requests
                    .iter()
                    .find(|r| r["send_id"] == params["send_id"])
                {
                    assert_eq!(repeat, &params);
                }
                script.import_requests.push(params);
                match std::mem::take(&mut script.import_reply) {
                    ImportReply::Success => (),
                    ImportReply::Lost => {
                        return Err(ErrorBody::new("runner_head_outcome_unknown", "lost reply"))
                    }
                    ImportReply::Stale => return Err(ErrorBody::new("plan_stale", "stale plan")),
                    ImportReply::Drift => {
                        return Err(ErrorBody::new("plan_drift", "owner has a different plan"))
                    }
                    ImportReply::Refused => {
                        return Err(ErrorBody::new("retention_required", "missing policy"))
                    }
                    ImportReply::MoveModelMismatch => {
                        return Err(ErrorBody::new(
                            "move_model_mismatch",
                            "sealing disagreement",
                        ))
                    }
                    ImportReply::Recorded(error) => {
                        return Err(serde_json::from_str(error).unwrap())
                    }
                    ImportReply::OwnerReserved => {
                        let first =
                            prefrontal_core_store::runner_head_typed::PreparedFirstSend::new(
                                &binding.plan_identity,
                                &json!({"send_id":"owner-first", "plan":binding.plan}),
                            )
                            .unwrap();
                        assert!(self
                            .store
                            .record_typed_runner_head_first_send(&binding, &first)
                            .unwrap());
                    }
                }
                Ok(json!({"applied_plan_digest": binding.plan_identity}))
            }
            _ => panic!("import adoption called {method}"),
        }
    }
}

async fn run_until_interrupted(fixture: &Fixture) {
    let (driver, owner) = fixture.driver();
    tokio::select! {
        result = driver.run(RUN) => panic!("the driver returned before the interruption: {result:?}"),
        _ = owner.interrupted.notified() => (),
    }
}

#[tokio::test]
async fn thalamus_reopens_after_lost_adopt_reply_without_starting_or_registering_twice() {
    let f = Fixture::new(
        "pi",
        Script {
            declares_adopt: true,
            lose_adopt_reply: true,
            ..Default::default()
        },
    );
    run_until_interrupted(&f).await;
    assert_eq!(f.live().host_started_at_ms, Some(NOW));
    assert_eq!(f.live().adopted_at_ms, None);

    let f = f.reopen();
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().adopted_at_ms, Some(NOW));
    let imported = f.live();
    let (plan, routes) = f.store.applied_head_route_plan(&imported).unwrap();
    let unprotected = f
        .store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "unprotected-fixture".into(),
                native_session: "unprotected-session".into(),
                ..imported
            },
            false,
            NOW,
            None,
            Some(Default::default()),
        )
        .unwrap();
    let (same_plan, unprotected_routes) = f.store.applied_head_route_plan(&unprotected).unwrap();
    assert_eq!(same_plan, plan);
    let modules = [json!({"module_id":prefrontal_core::MODULE_ID,
        "capabilities":{"provides":["call-modes/v1"]},
        "roles":[{"role":"tool_provider","tools":[{"name":"ask","modes":["codemode"]}]}]
    })];
    let admitted =
        crate::codemode_scope::catalog_with_head_plan(&modules, None, Some(&plan), &routes)
            .unwrap();
    assert_eq!(
        admitted
            .iter()
            .map(|route| route.tool.as_str())
            .collect::<Vec<_>>(),
        ["ask"]
    );
    assert!(crate::codemode_scope::catalog_with_head_plan(
        &modules,
        None,
        Some(&same_plan),
        &unprotected_routes
    )
    .unwrap()
    .is_empty());
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    let script = f.script.lock().unwrap();
    assert_eq!(
        script.calls,
        [
            "compose",
            "approve",
            "sync",
            OP_HOST_START,
            OP_SESSION_ADOPT,
            "register"
        ]
    );
    assert_eq!(
        script.runner_requests[0].1["model"],
        json!({"provider":"provider","model":"model","variant":"large"})
    );
}

#[tokio::test]
async fn broca_reopens_after_await_and_never_starts_a_host_or_a_turn() {
    let f = Fixture::new(
        "broca",
        Script {
            pause_register: true,
            ..Default::default()
        },
    );
    run_until_interrupted(&f).await;
    assert!(
        row(&f.store, "head").calls[OwnerCall::AwaitFirstSend.as_str()]
            .reply
            .is_some()
    );

    let f = f.reopen();
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().adopted_at_ms, None);
    assert_eq!(f.live().host_started_at_ms, None);
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    let script = f.script.lock().unwrap();
    assert!(script.runner_requests.is_empty());
    assert_eq!(script.import_ops, [OP_ROLE_DESCRIBE]);
    assert_eq!(
        script.calls,
        ["compose", "approve", "sync", "await", "register"]
    );
}

#[tokio::test]
async fn broca_adopt_import_applies_app_senders_without_starting_a_turn() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    let binding = f.live();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(binding.host_started_at_ms, binding.adopted_at_ms);
    assert!(f
        .store
        .typed_runner_head_first_send(&binding)
        .unwrap()
        .unwrap()
        .awaited_identity
        .is_none());
    let script = f.script.lock().unwrap();
    assert_eq!(script.import_ops, [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT]);
    assert_eq!(
        script.import_requests[0]["plan"]["senders"][0]["module"],
        "app-server"
    );
}

#[tokio::test]
async fn broca_adopt_import_backfills_and_replays_a_lost_reply_at_start() {
    for lost in [false, true] {
        let f = Fixture::new(
            "broca",
            Script {
                import_group: lost,
                legacy_import: !lost,
                import_reply: if lost {
                    ImportReply::Lost
                } else {
                    ImportReply::Success
                },
                ..Default::default()
            },
        );
        assert!(f
            .store
            .imported_chats_awaiting_adoption(All)
            .unwrap()
            .is_empty());
        f.driver().0.run(RUN).await.unwrap();
        assert_eq!(
            f.store.import_run(RUN).unwrap().unwrap().state,
            ImportRunState::Done
        );
        assert_eq!(f.live().adopted_at_ms, None);
        if !lost {
            // Older imports keep the installed model in the import checkpoint
            // even when the runner's describe did not put a model in the plan.
            assert!(f.live().plan.get("model").is_none());
        }

        let f = f.reopen();
        assert_eq!(
            f.store.imported_chats_awaiting_adoption(All).unwrap(),
            [AGENT]
        );
        f.script.lock().unwrap().import_group = true;
        let (_, owner) = f.driver();
        let owner = &owner;
        adopt_waiting_imports(&f.store, All, |binding| async move {
            owner.adopt_imported_chat(&binding).await
        })
        .await
        .unwrap();
        assert!(f.live().adopted_at_ms.is_some());
        assert!(f
            .store
            .imported_chats_awaiting_adoption(All)
            .unwrap()
            .is_empty());
        adopt_waiting_imports(&f.store, All, |_| async {
            panic!("the candidate list is empty")
        })
        .await
        .unwrap();
        let script = f.script.lock().unwrap();
        assert_eq!(script.import_requests.len(), if lost { 2 } else { 1 });
        if lost {
            assert_eq!(script.import_requests[0], script.import_requests[1]);
        }
    }
}

#[tokio::test]
async fn broca_adopt_import_does_not_repeat_a_move_model_mismatch() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            import_reply: ImportReply::MoveModelMismatch,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );

    let f = f.reopen();
    let binding = f.live();
    assert_eq!(binding.adopted_at_ms, None);
    assert!(f
        .store
        .typed_runner_head_first_send(&binding)
        .unwrap()
        .unwrap()
        .is_awaiting(&binding));
    adopt_waiting_imports(&f.store, All, |_| async {
        panic!("a plan rejected for move_model_mismatch must not be sent again")
    })
    .await
    .unwrap();
    assert_eq!(
        f.script.lock().unwrap().import_ops,
        [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT]
    );
}

/// Model Runner's own answers to a first plan on an imported chat.
#[tokio::test]
async fn broca_adopt_import_replays_the_recorded_answers() {
    macro_rules! sample {
        ($name:literal) => {
            include_str!(concat!(
                "../../../../../test-vectors/broca-adopt-import-v1/",
                $name
            ))
        };
    }
    let read = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    let describe = read(sample!("role.describe.00-capabilities.reply.json"));
    assert!(crate::runner_head::declares_group(
        &describe["result"],
        ADOPT_IMPORT_GROUP
    ));
    for (request, reply) in [
        (
            sample!("session.adopt.03-accepted.request.json"),
            sample!("session.adopt.03-accepted.reply.json"),
        ),
        (
            sample!("session.adopt.04-repeated.request.json"),
            sample!("session.adopt.04-repeated.reply.json"),
        ),
    ] {
        let identity =
            crate::fetch_plan::plan::plan_identity(&read(request)["params"]["plan"]).unwrap();
        crate::runner_head::check_applied(OP_SESSION_ADOPT, &read(reply)["result"], &identity)
            .unwrap();
    }

    let asked = [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT];
    let baseline = [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT, OP_SESSION_BASELINE];
    for (answer, tried_again, calls) in [
        (
            sample!("session.adopt.01-other-owner.error.json"),
            Some(true),
            &asked[..],
        ),
        (
            sample!("session.adopt.02-other-model.error.json"),
            Some(false),
            &asked[..],
        ),
        (
            sample!("session.adopt.05-plan-exists.error.json"),
            None,
            &baseline[..],
        ),
    ] {
        let f = Fixture::new(
            "broca",
            Script {
                import_group: true,
                import_reply: ImportReply::Recorded(answer),
                ..Default::default()
            },
        );
        f.driver().0.run(RUN).await.unwrap();
        assert_eq!(
            f.store.import_run(RUN).unwrap().unwrap().state,
            ImportRunState::Done,
            "{answer}"
        );
        assert_eq!(f.live().adopted_at_ms, None, "{answer}");
        assert_eq!(f.script.lock().unwrap().import_ops, calls, "{answer}");
        if let Some(tried_again) = tried_again {
            let waiting = f.store.imported_chats_awaiting_adoption(All).unwrap();
            assert_eq!(!waiting.is_empty(), tried_again, "{answer}");
        }
    }
}

#[tokio::test]
async fn broca_unadopted_import_refuses_set_model() {
    let f = Fixture::new("broca", Script::default());
    f.driver().0.run(RUN).await.unwrap();
    let before = f.live();
    let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
        Arc::clone(&f.store),
        f.scratch.join("subc.json"),
        f.scratch.join("store.db"),
        f.scratch.to_path_buf(),
    );
    // The runner seals the import's model until its first adoption.
    let error = runtime
        .runner_head_set_model(
            json!({
                "agent_id":AGENT,"model":{"provider":"provider","model":"another-model"}
            }),
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_not_runner_head");
    assert_eq!(before, f.live());
}

#[tokio::test]
async fn broca_adopt_import_recomposes_a_stale_plan_once_with_a_new_id() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            import_reply: ImportReply::Stale,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    let binding = f.live();
    assert_eq!(binding.plan_identity, "plan-2");
    assert!(binding.adopted_at_ms.is_some());
    let script = f.script.lock().unwrap();
    assert_eq!(
        script.import_ops,
        [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT, OP_SESSION_ADOPT]
    );
    assert_eq!(script.composed, 2);
    assert_ne!(
        script.import_requests[0]["send_id"],
        script.import_requests[1]["send_id"]
    );
}

#[tokio::test]
async fn broca_adopt_import_leaves_a_different_applied_plan_to_owner_refresh() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            import_reply: ImportReply::Drift,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    assert_eq!(f.live().adopted_at_ms, None);
    assert_eq!(f.live().plan_identity, "plan-1");
    assert_eq!(
        f.script.lock().unwrap().import_ops,
        [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT, OP_SESSION_BASELINE]
    );
}

#[tokio::test]
async fn broca_adopt_import_does_not_win_over_a_first_send_reservation() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            import_reply: ImportReply::OwnerReserved,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    let binding = f.live();
    assert_eq!(binding.adopted_at_ms, None);
    let first = f
        .store
        .typed_runner_head_first_send(&binding)
        .unwrap()
        .unwrap();
    assert!(first.is_awaiting(&binding));
    assert_eq!(first.send_id.as_deref(), Some("owner-first"));
    assert!(f
        .store
        .imported_chats_awaiting_adoption(All)
        .unwrap()
        .is_empty());
    assert!(f
        .store
        .accept_typed_runner_head_first_send(&binding, "owner-first", NOW)
        .unwrap());
    assert_eq!(f.live().adopted_at_ms, Some(NOW));
}

#[tokio::test]
async fn broca_adopt_import_refusal_leaves_the_import_done_and_waiting() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            import_reply: ImportReply::Refused,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    assert_eq!(f.live().adopted_at_ms, None);
    assert_eq!(
        f.store.imported_chats_awaiting_adoption(All).unwrap(),
        [AGENT]
    );
    assert_eq!(
        f.script.lock().unwrap().import_ops,
        [OP_ROLE_DESCRIBE, OP_SESSION_ADOPT]
    );
}

#[tokio::test]
async fn broca_adopt_import_waits_for_the_sealed_compaction_preset_without_polling() {
    let f = Fixture::new(
        "broca",
        Script {
            import_group: true,
            no_compaction: true,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        f.store.import_run(RUN).unwrap().unwrap().state,
        ImportRunState::Done
    );
    assert_eq!(f.live().adopted_at_ms, None);
    assert_eq!(f.script.lock().unwrap().import_ops, [OP_ROLE_DESCRIBE]);

    let f = f.reopen();
    assert_eq!(
        f.store
            .imported_chats_awaiting_adoption(CompactionWait)
            .unwrap(),
        [AGENT]
    );
    adopt_waiting_imports(&f.store, Backstop, |_| async {
        panic!("a compaction wait retries on catalog changes, not the backstop")
    })
    .await
    .unwrap();
    f.script.lock().unwrap().no_compaction = false;
    let (_, owner) = f.driver();
    let owner = &owner;
    adopt_waiting_imports(&f.store, CompactionWait, |binding| async move {
        owner.adopt_imported_chat(&binding).await
    })
    .await
    .unwrap();
    assert!(f.live().adopted_at_ms.is_some());
    assert_eq!(
        f.script.lock().unwrap().import_ops,
        [OP_ROLE_DESCRIBE, OP_ROLE_DESCRIBE, OP_SESSION_ADOPT]
    );
}

#[tokio::test]
async fn stale_adopt_recomposes_and_sends_both_runner_calls_under_new_keys() {
    let f = Fixture::new(
        "pi",
        Script {
            declares_adopt: true,
            stale_once: true,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().plan_identity, "plan-2");
    assert_eq!(f.live().adopted_at_ms, Some(NOW));
    let script = f.script.lock().unwrap();
    assert_eq!(
        script.calls,
        [
            "compose",
            "approve",
            "sync",
            OP_HOST_START,
            OP_SESSION_ADOPT,
            "compose",
            "approve",
            "sync",
            OP_HOST_START,
            OP_SESSION_ADOPT,
            "register"
        ]
    );
    for (i, (op, params)) in script.runner_requests.iter().enumerate() {
        assert_eq!(
            params["send_id"],
            format!("import:{RUN}:head:{op}:{}", i / 2)
        );
        assert_eq!(params["plan"]["revision"], i / 2 + 1);
    }
}

#[tokio::test]
async fn a_retry_after_a_refused_start_composes_the_plan_again() {
    let f = Fixture::new(
        "pi",
        Script {
            declares_adopt: true,
            refuse_start_once: true,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(
        row(&f.store, "head").failure.unwrap().code,
        "fetch_unavailable"
    );
    retry_row(&f.store, RUN, "head", None, None, None, NOW)
        .unwrap()
        .unwrap();
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().plan_identity, "plan-2");
    assert_eq!(f.live().adopted_at_ms, Some(NOW));
}

#[tokio::test]
async fn a_persona_that_changed_after_the_plan_was_composed_is_composed_again() {
    let f = Fixture::new(
        "pi",
        Script {
            declares_adopt: true,
            change_persona_once: true,
            ..Default::default()
        },
    );
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().plan_identity, "plan-2");
    assert_eq!(f.live().adopted_at_ms, Some(NOW));
}

#[tokio::test]
async fn missing_adopt_declaration_stops_final_without_registering() {
    let f = Fixture::new("pi", Script::default());
    f.driver().0.run(RUN).await.unwrap();
    assert_eq!(f.live().host_started_at_ms, Some(NOW));
    assert_eq!(f.live().adopted_at_ms, None);
    let failure = row(&f.store, "head").failure.unwrap();
    assert_eq!(failure.code, "adopt_pending");
    assert!(!failure.retryable);
    assert_eq!(
        f.script.lock().unwrap().calls,
        ["compose", "approve", "sync", OP_HOST_START]
    );
}
