use std::sync::{Arc, Mutex};

use prefrontal_base::agent_identity_relay::{IdentityRelay, RelayFailure};
use prefrontal_base::import_run::{retry_row, Driver, OwnerOutcome, Owners, Sources};
use prefrontal_core_store::import_run::{
    FrozenPick, FrozenProject, ImportAdvance, ImportCall, ImportChat, ImportRow, ImportRowState,
    ImportRunState, ImportStep, NewImportRun,
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use tokio::sync::Notify;

use super::*;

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
}

impl Fixture {
    fn new(harness: &str, script: Script) -> Self {
        let scratch = ScratchDir::new("chat-import-adopt");
        let store = open(&scratch);
        let root = scratch.to_str().unwrap();
        let pick = FrozenPick {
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
    async fn compose_plan(&self, _: &RunnerHeadBinding) -> Result<ImportPlan> {
        let mut script = self.script.lock().unwrap();
        script.calls.push("compose".into());
        script.composed += 1;
        let n = script.composed;
        Ok(ImportPlan {
            value: json!({"senders": [], "revision": n,
                "compaction_item": {"provider": MAGIC_CONTEXT, "preset": "head", "params": {}}}),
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
    assert_eq!(
        script.calls,
        ["compose", "approve", "sync", "await", "register"]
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
    assert_eq!(f.live().plan_identity, "plan-1");
    assert_eq!(f.live().adopted_at_ms, None);
    assert_eq!(row(&f.store, "head").failure.unwrap().code, "plan_stale");
    retry_row(&f.store, RUN, "head", None, None, NOW)
        .unwrap()
        .unwrap();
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
    retry_row(&f.store, RUN, "head", None, None, NOW)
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
    assert_eq!(row(&f.store, "head").failure.unwrap().code, "plan_stale");
    assert!(f.store.runner_head_binding(AGENT).unwrap().is_none());
    retry_row(&f.store, RUN, "head", None, None, NOW)
        .unwrap()
        .unwrap();
    f.driver().0.run(RUN).await.unwrap();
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
