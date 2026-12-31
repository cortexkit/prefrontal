mod converting;
mod knowledge;
mod media;
mod model_retry;
mod owners;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use std::{fs, future};

use prefrontal_base::import_run::{Driver, OwnerCall, Owners};
use prefrontal_core_module::projects_consumer::{EnumeratedProject, ProjectsEnumerateResult};
use prefrontal_core_store::import_run::{
    ImportAdvance, ImportCall, ImportFailure, ImportRowState, ImportStep,
};
use prefrontal_test_support::ScratchDir;
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

use self::owners::{Owner, RefuseOnce, Relay};
use super::*;

const NOW: i64 = 1_800_000_000_001;
const PROJECT: &str = "pj-ada";
const HEAD: &str = "agent_imported";

#[derive(Default)]
struct Fixed(AtomicU8);

impl Sources for Fixed {
    fn now_ms(&self) -> i64 {
        NOW
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        bytes.fill(self.0.fetch_add(1, Ordering::SeqCst) + 1);
    }
}

struct Fixture {
    root: PathBuf,
    _scratch: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    fixed: Arc<Fixed>,
    relay: Arc<Relay>,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("import-app-samples");
        let path = scratch.join("store.db");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "import-app",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        Self::with_store(scratch, store)
    }

    fn with_store(scratch: ScratchDir, store: Arc<AlfonsoCoreStore>) -> Self {
        let relay = Arc::new(Relay::new(Arc::clone(&store)));
        let root = scratch.join("project");
        fs::create_dir_all(root.join("nested")).unwrap();
        Self {
            root,
            _scratch: scratch,
            store,
            fixed: Arc::default(),
            relay,
        }
    }

    fn ops(&self) -> Ops<'_> {
        Ops {
            store: &self.store,
            sources: self.fixed.as_ref(),
            kick: &|| {},
            missing: Arc::new(|_| false),
        }
    }

    fn project(&self, id: &str) -> EnumeratedProject {
        self.relay.set_project_workspace(id, Some("workspace-1"));
        EnumeratedProject {
            rootless: false,
            project_id: id.into(),
            name: id.into(),
            workspace_id: Some("workspace-1".into()),
            roots: vec![self.root.to_str().unwrap().into()],
            root_records: None,
            implicit: false,
            ref_kind: "registered".into(),
            device_fingerprint: None,
            last_route_activity_ms: None,
        }
    }

    fn census(&self, id: &str) -> Result<ProjectsEnumerateResult, ()> {
        Ok(ProjectsEnumerateResult {
            workspaces: vec![],
            projects: vec![self.project(id)],
            generation: 1,
        })
    }

    fn params(&self) -> Value {
        json!({"requestKey": "sample-start", "projects": [{"projectId": PROJECT,
            "head": {"name": "Ada", "tag": "ADA", "folder": self.root.join("nested"),
                "model": {"provider": "anthropic", "model": "claude", "variant": "fast"},
                "chat": {"harness": "pi", "session": "chat-049"}, "avatar": {"type": "creature.classic", "version": 2}},
            "hires": []}]})
    }

    async fn start(&self, params: Value) -> Reply<Value> {
        self.ops()
            .start(params, future::ready(self.census(PROJECT)))
            .await
    }

    fn driver(&self, check_conflict: bool) -> Driver {
        self.driver_with(Arc::new(Owner::new(check_conflict)))
    }

    fn driver_with(&self, owner: Arc<dyn Owners>) -> Driver {
        Driver::new(
            Arc::clone(&self.store),
            self.relay.clone(),
            owner,
            self.fixed.clone(),
        )
    }

    fn head_id(&self, id: &str) -> String {
        self.store.import_run(id).unwrap().unwrap().projects[0]
            .head
            .as_ref()
            .unwrap()
            .row_id
            .clone()
    }

    fn seed_legacy_create(&self, id: &str) {
        // Simulate rows checkpointed by a driver that created before checking.
        for row in self
            .store
            .import_run(id)
            .unwrap()
            .unwrap()
            .rows
            .iter()
            .filter(|row| row.role.is_some())
        {
            let mut legacy = row.clone();
            legacy.step = ImportStep::Create;
            legacy.calls.insert(
                "agent.create".into(),
                ImportCall {
                    attempted_at_ms: NOW,
                    request_key: None,
                    install_claimed: false,
                    reply: None,
                },
            );
            assert_eq!(
                self.store.advance_import_row(row, &legacy, NOW).unwrap(),
                ImportAdvance::Applied
            );
        }
    }
}

#[derive(Default)]
struct Samples(BTreeMap<String, String>);

impl Samples {
    fn add(
        &mut self,
        case: &str,
        method: &str,
        mut params: Value,
        replies: Vec<Value>,
        root: &Path,
    ) {
        // The handler receives real paths. Only the captured request's fixture
        // folders use the portable spelling; no reply text is rewritten.
        if method == "import.start" {
            if let Some(projects) = params.get_mut("projects") {
                let fixture_folder = json!(root.join("nested"));
                for project in projects.as_array_mut().unwrap() {
                    let capture_folder = |row: &mut Value| {
                        if let Some(folder) = row.get_mut("folder") {
                            if case != "start-relative-folder" {
                                assert_eq!(*folder, fixture_folder, "{case}");
                                *folder = json!("/import-sample/nested");
                            }
                        }
                    };
                    if let Some(head) = project.get_mut("head") {
                        capture_folder(head);
                    }
                    if let Some(hires) = project.get_mut("hires").and_then(Value::as_array_mut) {
                        for hire in hires {
                            capture_folder(hire);
                        }
                    }
                }
            }
        }
        let value = json!({"consumers": ["desktop"], "request": {"method": method, "params": params}, "replies": replies});
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        assert!(self.0.insert(format!("{case}.json"), bytes).is_none());
    }

    fn refusal(
        &mut self,
        case: &str,
        method: &str,
        params: Value,
        reply: Reply<Value>,
        code: &str,
        root: &Path,
    ) -> Value {
        let refusal = reply.unwrap_err();
        let error = error_body(Refusal(refusal.0, refusal.1.clone()).outcome());
        assert_eq!(error["code"], code);
        let recorded = if matches!(method, "import.start" | "import.retry") {
            error_body(crate::management_request::refusal_causes::add(
                method,
                refusal.outcome(),
            ))
        } else {
            error.clone()
        };
        if code == "too_many_chats" {
            assert_eq!(recorded["detail"]["causes"][0]["code"], "too_many_chats");
            assert_eq!(
                recorded["detail"]["causes"][0]["values"]["most"],
                recorded["detail"]["most"]
            );
            assert!(recorded["detail"]["most"].is_u64());
        }
        self.add(case, method, params, vec![recorded], root);
        error
    }

    fn check_or_record(mut self, subdir: &str, directory_var: &str, record_var: &str) {
        // Build servers record into a writable copy of the checked-in vectors.
        let root = std::env::var_os(directory_var)
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../../test-vectors")
                    .join(subdir)
            });
        self.0.insert(
            "README.md".into(),
            fs::read_to_string(root.join("README.md")).unwrap(),
        );
        let sums = self
            .0
            .iter()
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect();
        self.0.insert("SHA256SUMS".into(), sums);
        if std::env::var_os(record_var).is_some() {
            for (name, bytes) in self.0 {
                if name != "README.md" {
                    fs::write(root.join(name), bytes).unwrap();
                }
            }
        } else {
            for (name, bytes) in self.0.iter().filter(|(name, _)| *name != "SHA256SUMS") {
                assert_eq!(
                    fs::read(root.join(name)).unwrap(),
                    bytes.as_bytes(),
                    "{name}"
                );
            }
            assert_eq!(
                fs::read(root.join("SHA256SUMS")).unwrap(),
                self.0["SHA256SUMS"].as_bytes(),
                "SHA256SUMS"
            );
            let mut actual = fs::read_dir(&root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect::<Vec<_>>();
            actual.sort();
            assert_eq!(actual, self.0.into_keys().collect::<Vec<_>>());
        }
    }
}

fn error_body(outcome: HandlerOutcome) -> Value {
    match outcome {
        HandlerOutcome::Error { code, message } => json!({"code": code, "message": message}),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => json!({"code": code, "message": message, "detail": detail}),
        _ => panic!("expected a wire error"),
    }
}

fn text(value: &Value, key: &str) -> String {
    value[key].as_str().unwrap().into()
}

#[tokio::test]
async fn prepare_refusal_status_and_retry() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let f = Fixture::with_store(
        ScratchDir::new("prepare-refusal-status"),
        handler.state().unwrap().store.clone(),
    );
    let mut start = f.params();
    let head = &mut start["projects"][0]["head"];
    head["chat"] = json!({"harness":"opencode2", "session":"ses_00000000000000000000000000000002"});
    head.as_object_mut().unwrap().remove("avatar");
    let mut hire = head.clone();
    hire["name"] = json!("Carol");
    hire["tag"] = json!("CAROL");
    hire["chat"]["session"] = json!("another-chat");
    start["projects"][0]["hires"] = json!([hire]);
    let id = text(&f.start(start).await.unwrap(), "importId");
    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            204,
            "desktop",
            "prepare-refusal-status",
        ))
        .await;
    f.driver(false).run(&id).await.unwrap();
    let params = json!({"importId": id});
    let stopped = management_result(&mut module, route, STATUS, params.clone()).await;
    let rows = stopped["import"]["rows"].as_array().unwrap();
    let head = rows.iter().find(|row| row["role"] == "head").unwrap();
    assert_eq!(
        head["agentId"],
        Value::Null,
        "refused preparation must not create a Fonso"
    );
    assert_eq!(head["step"], "prepare");
    assert_eq!(head["stopped"]["code"], "unsupported");
    assert_eq!(head["stopped"]["detail"]["code"], "unproven_version");
    assert_eq!(head["stopped"]["retryable"], true);
    let hire = rows.iter().find(|row| row["role"] == "hire").unwrap();
    assert_eq!(hire["state"], "waiting");
    assert_eq!(hire["agentId"], Value::Null);
    assert_eq!(hire["waitingOn"], head["rowId"]);
    assert_eq!(hire["blocked"]["code"], "import_head_stopped");
    assert!(f.store.import_live_project_head(PROJECT).unwrap().is_none());

    let retry = management_result(
        &mut module,
        route,
        RETRY,
        json!({"importId": id, "rowId": head["rowId"]}),
    )
    .await;
    assert_eq!(retry["row"]["step"], "check");
    Driver::new(
        f.store.clone(),
        f.relay.clone(),
        Arc::new(Owner::with_updated_reader()),
        f.fixed.clone(),
    )
    .run(&id)
    .await
    .unwrap();
    let completed = management_result(&mut module, route, STATUS, params.clone()).await;
    assert_eq!(completed["import"]["state"], "done");
    let rows = completed["import"]["rows"].as_array().unwrap();
    let head = rows.iter().find(|row| row["role"] == "head").unwrap();
    let hire = rows.iter().find(|row| row["role"] == "hire").unwrap();
    assert_eq!(head["agentId"], HEAD);
    assert_eq!(hire["supervisorAgentId"], HEAD);
    assert_eq!(hire["state"], "done");

    let mut samples = Samples::default();
    samples.add(
        "status-stopped-before-create",
        STATUS,
        params.clone(),
        vec![stopped],
        &f.root,
    );
    samples.add("status-completed", STATUS, params, vec![completed], &f.root);
    samples.check_or_record(
        "import-prepare-v1",
        "IMPORT_PREPARE_SAMPLES_DIR",
        "RECORD_IMPORT_PREPARE_SAMPLES",
    );
}

#[tokio::test]
async fn import_uses_the_census_root_containing_the_nested_folder() {
    let f = Fixture::new();
    let first_root = f._scratch.join("unrelated-root");
    fs::create_dir(&first_root).unwrap();
    let mut census = f.census(PROJECT).unwrap();
    census.projects[0]
        .roots
        .insert(0, first_root.to_str().unwrap().into());
    census.projects[0]
        .roots
        .insert(1, f.root.parent().unwrap().to_str().unwrap().into());

    let started = f
        .ops()
        .start(f.params(), future::ready(Ok::<_, ()>(census)))
        .await
        .unwrap();
    let run = f
        .store
        .import_run(started["importId"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        Path::new(&run.projects[0].head.as_ref().unwrap().project_root),
        f.root,
        "the bound root must contain the selected chat folder"
    );
}

#[tokio::test]
async fn retiring_the_head_during_host_start_does_not_block_other_imports() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let driver = Driver::new(
        Arc::clone(&f.store),
        f.relay.clone(),
        Arc::new(owners::RetireDuringHostStart::new(f.relay.clone())),
        f.fixed.clone(),
    );
    let result = driver.run(&id).await;

    let mut unrelated = other_start(&f);
    unrelated["projects"][0]["head"]["chat"]["session"] = json!("unrelated-chat");
    let next = f
        .ops()
        .start(unrelated, future::ready(f.census("pj-other")))
        .await;
    assert!(
        next.is_ok(),
        "a retired head blocked a different project's import: {next:?}; driver result: {result:?}"
    );
}

#[tokio::test]
async fn successful_import_retry_retires_the_try_again_notice() {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["name"] = json!("Taken");
    let id = text(&f.start(params).await.unwrap(), "importId");
    let driver = f.driver(false);
    driver.run(&id).await.unwrap();
    let read = || f.store.list_user_notices(None, 20, NOW).unwrap().notices;
    let old_notice = read()
        .into_iter()
        .map(|row| row.notice)
        .find(|notice| {
            notice
                .body
                .as_deref()
                .is_some_and(|body| body.contains("and try again"))
        })
        .expect("the stopped import should tell the operator to retry");
    assert_eq!(old_notice.state, "unread");

    f.ops()
        .retry(json!({"importId":id, "rowId":f.head_id(&id), "name":"Ada"}))
        .unwrap();
    driver.run(&id).await.unwrap();
    assert_eq!(
        f.ops().status(json!({"importId":id})).unwrap()["import"]["state"],
        "done"
    );
    assert!(
        !read().iter().any(|row| row.notice.id == old_notice.id
            && row.notice.resolved_at.is_none()
            && row
                .notice
                .body
                .as_deref()
                .is_some_and(|body| body.contains("and try again"))),
        "the successful import still has an open attention notice asking the operator to try again"
    );
}

#[tokio::test]
async fn a_committed_retry_answers_with_its_row_even_when_the_run_cannot_be_read_afterwards() {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["name"] = json!("Taken");
    let id = text(&f.start(params).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let row_id = f.head_id(&id);
    // The driver is woken right after the commit, so breaking the stored run
    // here fails every read of it that follows the retry.
    let kick = || {
        f.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE import_run SET frozen_projects_json='unreadable' WHERE import_id=?1",
                    [&id],
                )
            })
            .unwrap();
    };
    let ops = Ops {
        kick: &kick,
        ..f.ops()
    };
    let reply = ops
        .retry(json!({"importId": id, "rowId": row_id, "name": "Ada"}))
        .unwrap();
    assert_eq!(reply["row"]["rowId"], row_id);
    assert_eq!(reply["row"]["state"], "pending");
    assert_eq!(reply["row"]["name"], "Ada");
    assert_eq!(
        ops.status(json!({"importId": id})).unwrap_err().0,
        "store_unavailable"
    );
}

#[tokio::test]
async fn code_history_owner_refusal_stores_message_and_keeps_attempt() {
    let f = Fixture::new();
    let owner = Arc::new(RefuseOnce::new(OwnerCall::CodeHistory, "invalid_params"));
    let driver = f.driver_with(owner.clone());
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    driver.run(&id).await.unwrap();
    let row_id = f.head_id(&id);
    let failed = f.store.import_row(&id, &row_id).unwrap().unwrap();
    let stopped = failed.failure.as_ref().unwrap();
    assert_eq!(stopped.code, "invalid_params");
    assert_eq!(stopped.failed_call.as_deref(), Some("code_history"));
    assert_eq!(
        stopped.detail,
        json!({"owner_message": "Folder is not in a registered project."})
    );
    assert!(stopped.retryable && stopped.retry_keeps_attempt);
    assert!(!stopped.message.contains("can't be imported again"));

    f.ops()
        .retry(json!({"importId": id, "rowId": row_id}))
        .unwrap();
    driver.run(&id).await.unwrap();
    let key = format!("import:{id}:{row_id}:code_history:{}", failed.attempt);
    assert_eq!(
        *owner.sends.lock().unwrap(),
        [(key.clone(), false), (key, true)]
    );
}

#[tokio::test]
async fn invalid_params_at_install_is_still_final() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    f.driver_with(Arc::new(RefuseOnce::new(
        OwnerCall::Install,
        "invalid_params",
    )))
    .run(&id)
    .await
    .unwrap();
    let row_id = f.head_id(&id);
    let failed = f.store.import_row(&id, &row_id).unwrap().unwrap();
    let stopped = failed.failure.as_ref().unwrap();
    assert_eq!(stopped.code, "invalid_params");
    assert_eq!(stopped.failed_call.as_deref(), Some("install"));
    assert!(!stopped.retryable);
    assert_eq!(
        f.ops()
            .retry(json!({"importId": id, "rowId": row_id}))
            .unwrap_err()
            .0,
        "row_not_retryable"
    );
}

#[tokio::test]
async fn real_handler_samples() {
    let mut samples = Samples::default();
    media::capture_statuses(&mut samples).await;
    capture_legacy_retry(&mut samples, OwnerCall::CodeHistory).await;
    capture_legacy_retry(&mut samples, OwnerCall::History).await;
    capture_invalid_starts(&mut samples).await;
    capture_runs(&mut samples).await;
    knowledge::capture(&mut samples).await;
    capture_sprouts_avatar(&mut samples).await;
    capture_installing_persona(&mut samples).await;
    converting::capture(&mut samples).await;
    capture_create_stops(&mut samples).await;
    capture_retries(&mut samples).await;
    model_retry::capture(&mut samples).await;
    capture_route_refusals(&mut samples).await;
    samples.check_or_record(
        "import-run-app-v1",
        "IMPORT_RUN_APP_SAMPLES_DIR",
        "RECORD_IMPORT_RUN_APP_SAMPLES",
    );
}

#[tokio::test]
async fn an_imported_chat_starts_on_the_service_tier_the_person_picked() {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["model"]["service_tier"] = json!("priority");
    let id = text(&f.start(params.clone()).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let row = f.store.import_row(&id, &f.head_id(&id)).unwrap().unwrap();
    assert_eq!(
        row.binding.unwrap().model,
        json!({"provider": "anthropic", "model": "claude", "variant": "fast", "service_tier": "priority"})
    );
    params["requestKey"] = json!("another-start");
    params["projects"][0]["head"]["model"]["service_tier"] = json!("no-such-tier");
    assert_eq!(f.start(params).await.unwrap_err().0, "invalid_params");
}

#[tokio::test]
async fn import_without_avatar_version_preserves_the_seeded_avatar() {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["avatar"] = json!({"type": "creature.classic"});
    let id = text(&f.start(params).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let row = f.store.import_row(&id, &f.head_id(&id)).unwrap().unwrap();
    assert_eq!(row.state, ImportRowState::Done);
    assert!(!row.calls.contains_key("agent.set_avatar"));
    let avatar = f.store.get_agent_avatar(HEAD).unwrap().unwrap();
    assert_eq!(avatar.genome, "cd".repeat(1024));
    assert_eq!(avatar.version, Some(2));
}

#[tokio::test]
async fn app_import_views_do_not_decode_history_or_plan_checkpoints() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let head = f.head_id(&id);
    f.driver(false).run(&id).await.unwrap();
    let ops = f.ops();
    let checkpoint = f.store.import_run(&id).unwrap().unwrap();
    let expected = run_view(&checkpoint.into(), &ops.missing);
    let count = || AlfonsoCoreStore::import_body_decodes_for_test(&head);
    let before = count();
    assert_eq!(
        ops.status(json!({"importId":id})).unwrap(),
        json!({"import":expected})
    );
    assert_eq!(ops.list(json!({})).unwrap(), json!({"imports":[expected]}));
    let mut watch = ops.watch(json!({"importId":id})).unwrap();
    assert_eq!(
        watch.next().await.unwrap(),
        Some(json!({"kind":"resync","import":expected}))
    );
    assert_eq!(
        watch.next().await.unwrap(),
        Some(json!({"kind":"import","import":expected}))
    );
    assert_eq!(count(), before);
}

#[tokio::test]
async fn a_chat_names_the_persona_it_waits_for_until_its_fonso_exists() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let is_missing = Arc::new(AtomicBool::new(true));
    let missing: MissingPersona = {
        let is_missing = is_missing.clone();
        Arc::new(move |package| {
            assert_eq!(package, "@cortexkit/persona-swe-head");
            is_missing.load(Ordering::SeqCst)
        })
    };
    let installing = |step, agent: Option<&str>| {
        let mut run = f.store.import_run(&id).unwrap().unwrap();
        let head = f.head_id(&id);
        let row = run.rows.iter_mut().find(|row| row.row_id == head).unwrap();
        row.state = ImportRowState::Running;
        row.step = step;
        row.agent_id = agent.map(str::to_owned);
        let view = run_view(&run.into(), &missing);
        let rows = view["rows"].as_array().unwrap();
        rows.iter().find(|row| row["rowId"] == head).unwrap()["installing"].clone()
    };
    assert_eq!(
        installing(ImportStep::Create, None),
        json!({"package": "@cortexkit/persona-swe-head"})
    );
    assert!(installing(ImportStep::Check, None).is_null());
    assert!(installing(ImportStep::Create, Some(HEAD)).is_null());
    is_missing.store(false, Ordering::SeqCst);
    assert!(installing(ImportStep::Create, None).is_null());
}

async fn capture_installing_persona(samples: &mut Samples) {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let mut run = f.store.import_run(&id).unwrap().unwrap();
    let head = f.head_id(&id);
    for row in &mut run.rows {
        if row.row_id == head {
            row.state = ImportRowState::Running;
            row.step = ImportStep::Create;
        } else if row.role.is_none() {
            row.state = ImportRowState::Done;
        }
    }
    let missing: MissingPersona = Arc::new(|_| true);
    samples.add(
        "status-installing-persona",
        "import.status",
        json!({"importId": id}),
        vec![json!({"import": run_view(&run.clone().into(), &missing)})],
        &f.root,
    );
    let row = run.rows.iter_mut().find(|row| row.row_id == head).unwrap();
    row.state = ImportRowState::Failed;
    row.failure = Some(ImportFailure {
        code: "persona_install_failed".into(),
        message: String::new(),
        detail: json!({"reason": "publisher_trust_required", "package": "@cortexkit/persona-swe-head"}),
        retryable: true,
        failed_call: Some("agent.create".into()),
        retry_keeps_attempt: false,
    });
    samples.add(
        "status-persona-needs-the-person",
        "import.status",
        json!({"importId": id}),
        vec![json!({"import": run_view(&run.into(), &missing)})],
        &f.root,
    );
}

async fn capture_sprouts_avatar(samples: &mut Samples) {
    let f = Fixture::new();
    let avatar =
        json!({"type":"creature.sprouts","genome":"0123456789abcdef".repeat(2048),"version":1});
    let mut params = f.params();
    params["projects"][0]["head"]["avatar"] = avatar.clone();
    let reply = f.start(params.clone()).await.unwrap();
    let id = text(&reply, "importId");
    samples.add(
        "start-avatar-sprouts",
        "import.start",
        params,
        vec![reply],
        &f.root,
    );

    f.driver(false).run(&id).await.unwrap();
    let row = f.store.import_row(&id, &f.head_id(&id)).unwrap().unwrap();
    assert_eq!(row.state, ImportRowState::Done);
    let reply = row.calls["agent.set_avatar"].reply.as_ref().unwrap();
    assert_eq!(reply["avatar"], avatar);
}

#[tokio::test]
async fn import_avatar_refusal_keeps_the_seed_and_completes() {
    let f = Fixture::new();
    let mut params = f.params();
    params["projects"][0]["head"]["avatar"] =
        json!({"type": "creature.classic", "genome": "ab", "version": 2});
    let id = text(&f.start(params).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let row = f.store.import_row(&id, &f.head_id(&id)).unwrap().unwrap();
    assert_eq!(row.state, ImportRowState::Done);
    let refusal = row.calls["agent.set_avatar"].reply.as_ref().unwrap();
    assert_eq!(refusal["code"], "invalid_request");
    assert_eq!(
        refusal["message"],
        "The genome has the wrong length for that avatar type."
    );
    let avatar = f.store.get_agent_avatar(HEAD).unwrap().unwrap();
    assert_eq!(avatar.genome, "cd".repeat(1024));
    assert_eq!(avatar.version, Some(2));
}

async fn capture_invalid_starts(samples: &mut Samples) {
    let f = Fixture::new();
    let before = f.store.writer_access_call_count();
    let base = f.params();
    for (field, name) in [
        ("tag", "missing-tag"),
        ("model", "missing-model"),
        ("folder", "missing-folder"),
    ] {
        let mut p = base.clone();
        p["projects"][0]["head"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        samples.refusal(
            &format!("start-{name}"),
            "import.start",
            p.clone(),
            f.start(p).await,
            "invalid_params",
            &f.root,
        );
    }
    for (field, value, name) in [
        ("tag", json!(" "), "blank-tag"),
        (
            "model",
            json!({"provider": "anthropic", "model": " "}),
            "blank-model",
        ),
        ("folder", json!("relative/folder"), "relative-folder"),
        ("folder", json!(f.root.parent().unwrap()), "outside-folder"),
        ("persona", json!("catalog-persona"), "catalog-persona"),
        ("avatar", json!({"type": "unknown"}), "unknown-avatar"),
        (
            "avatar",
            json!({"type": "creature.classic", "genome": "abc"}),
            "short-genome",
        ),
    ] {
        let mut p = base.clone();
        p["projects"][0]["head"][field] = value;
        if name == "outside-folder" {
            assert_eq!(f.start(p).await.unwrap_err().0, "invalid_params");
        } else {
            samples.refusal(
                &format!("start-{name}"),
                "import.start",
                p.clone(),
                f.start(p).await,
                "invalid_params",
                &f.root,
            );
        }
    }
    for version in [json!(null), json!("1"), json!(1.5)] {
        let mut p = base.clone();
        p["projects"][0]["head"]["avatar"]["version"] = version;
        assert_eq!(f.start(p).await.unwrap_err().0, "invalid_params");
    }
    for genome in [
        json!(null),
        json!(""),
        json!("AB"),
        json!("gg"),
        json!("ab".repeat(16_385)),
    ] {
        let mut p = base.clone();
        p["projects"][0]["head"]["avatar"]["genome"] = genome;
        assert_eq!(f.start(p).await.unwrap_err().0, "invalid_params");
    }
    let mut p = base.clone();
    p["projects"] = json!([]);
    samples.refusal(
        "start-empty-projects",
        "import.start",
        p.clone(),
        f.start(p).await,
        "invalid_params",
        &f.root,
    );
    let mut p = base.clone();
    p["projects"] = json!([base["projects"][0], base["projects"][0]]);
    samples.refusal(
        "start-duplicate-project",
        "import.start",
        p.clone(),
        f.start(p).await,
        "invalid_params",
        &f.root,
    );
    let mut p = base.clone();
    p["projects"][0]["hires"] = json!([base["projects"][0]["head"]]);
    samples.refusal(
        "start-duplicate-chat",
        "import.start",
        p.clone(),
        f.start(p).await,
        "invalid_params",
        &f.root,
    );
    let mut p = base.clone();
    p["projects"][0]["hires"] = json!((0..21)
        .map(|n| {
            let mut hire = base["projects"][0]["head"].clone();
            hire.as_object_mut().unwrap().remove("avatar");
            hire["chat"]["session"] = json!(format!("hire-{n}"));
            hire
        })
        .collect::<Vec<_>>());
    samples.refusal(
        "start-too-many-chats",
        "import.start",
        p.clone(),
        f.start(p).await,
        "too_many_chats",
        &f.root,
    );
    let mut p = base.clone();
    p["projects"][0]["projectId"] = json!("pj-unknown");
    let error = samples.refusal(
        "start-project-not-found",
        "import.start",
        p.clone(),
        f.start(p).await,
        "project_not_found",
        &f.root,
    );
    assert_eq!(error["detail"], json!({"projectId": "pj-unknown"}));
    let reply = f
        .ops()
        .start(
            base.clone(),
            future::ready(Err::<ProjectsEnumerateResult, _>(())),
        )
        .await;
    samples.refusal(
        "start-projects-unavailable",
        "import.start",
        base,
        reply,
        "projects_unavailable",
        &f.root,
    );
    assert!(f.store.list_import_runs().unwrap().is_empty());
    assert_eq!(f.store.writer_access_call_count(), before);
}

async fn capture_runs(samples: &mut Samples) {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let f = Fixture::with_store(
        ScratchDir::new("import-watch-samples"),
        handler.state().unwrap().store.clone(),
    );
    let ops = f.ops();
    let start = f.params();
    let reply = f.start(start.clone()).await.unwrap();
    let id = text(&reply, "importId");
    assert_eq!(id, format!("import-{}", "04".repeat(16)));
    let frozen = f.store.import_run(&id).unwrap().unwrap().projects.remove(0);
    let head = frozen.head.unwrap();
    let avatar = head.avatar.unwrap();
    assert_eq!(avatar.genome, "01".repeat(1024));
    assert_eq!(avatar.version, Some(2));
    assert_eq!(head.project_root, f.root.to_str().unwrap());
    samples.add(
        "start-accepted",
        "import.start",
        start.clone(),
        vec![reply.clone()],
        &f.root,
    );
    assert_eq!(
        ops.start(
            start.clone(),
            future::pending::<Result<ProjectsEnumerateResult, ()>>()
        )
        .await
        .unwrap(),
        reply
    );

    let mut other = start.clone();
    other["projects"][0]["head"]["name"] = json!("Different");
    samples.refusal(
        "start-request-key-conflict",
        "import.start",
        other.clone(),
        f.start(other).await,
        "request_key_conflict",
        &f.root,
    );
    let other = other_start(&f);
    let error = samples.refusal(
        "start-import-in-progress",
        "import.start",
        other.clone(),
        f.start(other).await,
        "import_in_progress",
        &f.root,
    );
    assert_eq!(error["detail"], json!({"importId": id}));
    assert_eq!(f.store.list_import_runs().unwrap().len(), 1);

    let params = json!({"importId": id});
    let running = ops.status(params.clone()).unwrap();
    samples.add(
        "status-running",
        "import.status",
        params.clone(),
        vec![running.clone()],
        &f.root,
    );
    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            202,
            "desktop",
            "import-samples",
        ))
        .await;
    let corr = request(&mut module, route, "import.watch", params.clone()).await;
    let first = frame(&mut module, route, corr).await;
    assert_eq!(
        first,
        (
            FrameType::StreamData,
            json!({"kind": "resync", "import": running["import"]})
        )
    );

    f.driver(false).run(&id).await.unwrap();
    let mut frames = vec![first.1];
    loop {
        let (ty, body) = frame(&mut module, route, corr).await;
        if ty == FrameType::StreamEnd {
            break;
        }
        assert_eq!(ty, FrameType::StreamData);
        frames.push(body);
    }
    assert_eq!(frames[1]["row"]["state"], "running");
    assert_eq!(frames[2]["row"]["state"], "done");
    assert_eq!(frames.iter().filter(|f| f["kind"] == "row").count(), 14);
    assert_eq!(frames.iter().filter(|f| f["kind"] == "import").count(), 1);
    assert_eq!(frames.last().unwrap()["import"]["state"], "done");
    let done = ops.status(params.clone()).unwrap();
    assert_eq!(frames.last().unwrap()["import"], done["import"]);
    samples.add(
        "watch-row-changes",
        "import.watch",
        params.clone(),
        frames,
        &f.root,
    );
    samples.add(
        "status-done",
        "import.status",
        params.clone(),
        vec![done],
        &f.root,
    );
    samples.add(
        "list",
        "import.list",
        json!({}),
        vec![ops.list(json!({})).unwrap()],
        &f.root,
    );

    let corr = request(&mut module, route, "import.watch", params.clone()).await;
    let mut terminal = Vec::new();
    for kind in ["resync", "import"] {
        let (ty, body) = frame(&mut module, route, corr).await;
        assert_eq!(ty, FrameType::StreamData);
        assert_eq!(body["kind"], kind);
        terminal.push(body);
    }
    assert_eq!(
        frame(&mut module, route, corr).await.0,
        FrameType::StreamEnd
    );
    samples.add("watch-terminal", "import.watch", params, terminal, &f.root);
}

#[tokio::test]
async fn causes_baseline_blocked_import() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let run = f.store.import_run(&id).unwrap().unwrap();
    let row = run.rows.iter().find(|r| r.role.is_some()).unwrap();
    let missing: super::view::MissingPersona = Arc::new(|_| false);
    let view = super::view::row_view(&run.projects, &row.into(), true, &missing);
    assert_eq!(
        view["blocked"],
        json!({
            "code": "import_head_stopped",
            "message": "This chat waits for the project's Fonso. Try again on that chat first; this one continues when the Fonso exists.",
            "causes": [{"code":"import_waits_for_main_fonso", "group":"wait"}]
        })
    );

    let mut row = prefrontal_core_store::import_run::ImportRowSnapshot::from(row);
    row.state = ImportRowState::Failed;
    row.step = ImportStep::History;
    row.agent_id = Some("imported-agent".into());
    let detail = json!({"summary":2003, "causes":[
        {"code":"not valid","group":"other"},
        {"code":"copy_needs_refresh","group":"wait"},
    ]});
    row.failure = Some(prefrontal_core_store::import_run::ImportFailure {
        code: "list_mismatch".into(),
        message: "Previous diagnostic".into(),
        detail: detail.clone(),
        retryable: true,
        retry_keeps_attempt: true,
        failed_call: Some(OwnerCall::History.as_str().into()),
    });
    let view = super::view::row_view(&run.projects, &row, false, &missing);
    assert_eq!(
        view["stopped"],
        json!({
            "code":"list_mismatch", "retryable":true, "detail":detail,
            "message":"The import stopped while copying this chat's summaries. The Fonso stays, and Try again continues from this step without creating another Fonso. If it stops here once more, try again after the next update of CortexKit.",
            "causes":[{"code":"import_summaries_stopped", "group":"wait"},
                      {"code":"copy_needs_refresh", "group":"wait", "module":"magic-context"}]
        })
    );
}

#[tokio::test]
async fn role_shape_reader_import_preserves_detail_on_stopped_rows() {
    use crate::agent_create_reader_tests::role_shape_refusals;

    for sample in role_shape_refusals() {
        let expected = sample.body();
        let f = Fixture::new();
        let started = f.start(f.params()).await.unwrap();
        let id = text(&started, "importId");
        let driver = Driver::new(
            f.store.clone(),
            Arc::new(sample),
            Arc::new(Owner::new(false)),
            f.fixed.clone(),
        );
        driver.run(&id).await.unwrap();

        let stopped = f.ops().status(json!({"importId": id})).unwrap();
        assert_eq!(stopped["import"]["state"], "stopped");
        let row = &stopped["import"]["rows"][1];
        assert_eq!(row["step"], "create");
        assert!(row["agentId"].is_null());
        let mut detail = expected["detail"].clone();
        detail["owner_message"] = expected["message"].clone();
        assert_eq!(
            row["stopped"],
            json!({
                "code":"invalid_role_shape", "detail":detail, "retryable":true,
                "message":"This chat's import stopped (invalid_role_shape).",
                "causes":[{"code":"import_stopped", "group":"other"}]
            })
        );
    }
}

#[tokio::test(start_paused = true)]
async fn status_and_list_preserve_owner_deadline_detail() {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    f.driver_with(Arc::new(Owner::with_running_history()))
        .run(&id)
        .await
        .unwrap();

    let row = f.store.import_row(&id, &f.head_id(&id)).unwrap().unwrap();
    let failure = row.failure.unwrap();
    assert_eq!(
        failure.detail["gave_up_after"]["last_retry_code"],
        "running"
    );
    let status = f.ops().status(json!({"importId": id})).unwrap();
    let list = f.ops().list(json!({})).unwrap();
    for run in [&status["import"], &list["imports"][0]] {
        let stopped = &run["rows"][1]["stopped"];
        assert_eq!(stopped["code"], "owner_unavailable");
        assert_eq!(stopped["retryable"], true);
        assert_eq!(stopped["detail"], failure.detail);
    }
}

async fn capture_create_stops(samples: &mut Samples) {
    for (name, tag, workspace, code, detail, retryable) in [
        (
            "Taken",
            "ADA",
            "workspace-1",
            "name_conflict",
            json!({"holder": "agent_existing", "owner_message": "private owner text"}),
            true,
        ),
        (
            "Ada",
            "ADA",
            "workspace-missing",
            "unresolved_workspace",
            json!({"owner_message": "project has no resolved workspace"}),
            false,
        ),
        (
            "?",
            "ADA",
            "workspace-1",
            "invalid_name",
            json!({"owner_message": "private owner text"}),
            true,
        ),
        (
            "Ada",
            "OWNER-INVALID",
            "workspace-1",
            "invalid_tag",
            json!({"owner_message": "private owner text"}),
            true,
        ),
    ] {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let f = Fixture::with_store(
            ScratchDir::new("import-create-stop-samples"),
            handler.state().unwrap().store.clone(),
        );
        let mut start = f.params();
        start["projects"][0]["head"]["name"] = json!(name);
        start["projects"][0]["head"]["tag"] = json!(tag);
        let mut census = f.census(PROJECT).unwrap();
        census.projects[0].workspace_id = Some(workspace.into());
        if code == "unresolved_workspace" {
            f.relay.set_project_workspace(PROJECT, None);
        }
        let started = f
            .ops()
            .start(start, future::ready(Ok::<_, ()>(census)))
            .await
            .unwrap();
        let id = text(&started, "importId");
        let row_id = f.head_id(&id);
        let params = json!({"importId": id});

        let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
        let route = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                203,
                "desktop",
                "import-create-stop-samples",
            ))
            .await;
        let corr = request(&mut module, route, "import.watch", params.clone()).await;
        let (ty, resync) = frame(&mut module, route, corr).await;
        assert_eq!(ty, FrameType::StreamData);
        assert_eq!(resync["kind"], "resync");
        assert_eq!(resync["import"]["state"], "running");

        f.driver(false).run(&id).await.unwrap();
        let mut frames = vec![resync];
        loop {
            let (ty, body) = frame(&mut module, route, corr).await;
            if ty == FrameType::StreamEnd {
                break;
            }
            assert_eq!(ty, FrameType::StreamData);
            frames.push(body);
        }
        let stopped = management_result(&mut module, route, "import.status", params.clone()).await;
        assert_eq!(stopped["import"]["state"], "stopped");
        let row = &stopped["import"]["rows"][1];
        assert_eq!(row["rowId"], row_id);
        assert_eq!(row["step"], "create");
        assert_eq!(row["state"], "failed");
        assert_eq!(row["stopped"]["code"], code);
        assert_eq!(row["stopped"]["detail"], detail);
        assert_eq!(row["stopped"]["retryable"], retryable);
        assert_eq!(
            &frames[frames.len() - 2],
            &json!({"kind": "row", "row": row})
        );
        assert_eq!(
            frames.last().unwrap(),
            &json!({"kind": "import", "import": stopped["import"]})
        );
        let case = code.replace('_', "-");
        samples.add(
            &format!("status-{case}"),
            "import.status",
            params.clone(),
            vec![stopped],
            &f.root,
        );
        if matches!(code, "name_conflict" | "unresolved_workspace") {
            samples.add(
                &format!("watch-{case}"),
                "import.watch",
                params,
                frames,
                &f.root,
            );
        }

        if code == "name_conflict" {
            let retry = json!({"importId": id, "rowId": row_id, "name": "Ada", "tag": "Ada"});
            let reply = management_result(&mut module, route, "import.retry", retry.clone()).await;
            assert_eq!(reply["row"]["rowId"], row_id);
            assert_eq!(reply["row"]["name"], "Ada");
            assert_eq!(reply["row"]["tag"], "Ada");
            assert_eq!(reply["row"]["state"], "pending");
            assert!(reply["row"].get("stopped").is_none());
            samples.add(
                "retry-name-and-tag-accepted",
                "import.retry",
                retry,
                vec![reply],
                &f.root,
            );
        }
    }
}

async fn capture_legacy_retry(samples: &mut Samples, call: OwnerCall) {
    let step = call.as_str();
    let case = step.replace('_', "-");
    let (handler, db_root) = crate::bind_identity_tests::initialized_handler_at();
    let f = Fixture::with_store(
        ScratchDir::new("import-legacy-retry-samples"),
        handler.state().unwrap().store.clone(),
    );
    // Let the store release the staged session as it did for the old final
    // refusal, then replace the failure with the exact legacy document.
    let final_code = match call {
        OwnerCall::History => "checkpoint_mismatch",
        _ => "not_allowed",
    };
    let owner = Arc::new(RefuseOnce::new(call, final_code));
    let driver = f.driver_with(owner.clone());
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let row_id = f.head_id(&id);
    driver.run(&id).await.unwrap();
    let legacy_failure = json!({
        "code": "invalid_params",
        "message": "The import stopped (invalid_params) after this chat's Alfonso was created. The Alfonso stays, but this chat can't be imported again in this version.",
        "detail": null,
        "retryable": false,
        "failed_call": step,
        "retry_keeps_attempt": false,
    });
    assert_eq!(
        rusqlite::Connection::open(db_root.join("store.sqlite"))
            .unwrap()
            .execute(
                "UPDATE import_run_row SET failure_json=?3,
                   calls_json=json_set(calls_json, ?4, 1)
                 WHERE import_id=?1 AND row_id=?2 AND state='failed' AND step=?5",
                rusqlite::params![
                    id,
                    row_id,
                    legacy_failure.to_string(),
                    format!("$.{step}.attempted_at_ms"),
                    step
                ],
            )
            .unwrap(),
        1
    );
    let failed = f.store.import_row(&id, &row_id).unwrap().unwrap();
    let stopped = failed.failure.as_ref().unwrap();
    assert!(!stopped.retryable && !stopped.retry_keeps_attempt);

    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            203,
            "desktop",
            "import-legacy-retry-samples",
        ))
        .await;
    let params = json!({"importId": id});
    let stopped_status =
        management_result(&mut module, route, "import.status", params.clone()).await;
    let failure = &stopped_status["import"]["rows"][1]["stopped"];
    assert_eq!(failure["retryable"], true, "legacy {step} invalid_params");
    assert_eq!(failure["detail"], Value::Null);
    if call == OwnerCall::History {
        assert_eq!(failure["message"], "The import stopped while copying this chat's summaries. The Fonso stays, and Try again continues from this step without creating another Fonso. If it stops here once more, try again after the next update of CortexKit.");
    } else {
        assert!(!text(failure, "message").contains("can't be imported again"));
    }
    let stopped_list = management_result(&mut module, route, "import.list", json!({})).await;
    let mut watch = f.ops().watch(params.clone()).unwrap();
    let retry = management_result(
        &mut module,
        route,
        "import.retry",
        json!({"importId": id, "rowId": row_id}),
    )
    .await;
    assert_eq!(retry["row"]["state"], "pending");
    let running_status =
        management_result(&mut module, route, "import.status", params.clone()).await;
    let running_list = management_result(&mut module, route, "import.list", json!({})).await;

    assert_eq!(
        watch.next().await.unwrap().unwrap()["import"],
        stopped_status["import"]
    );
    assert_eq!(stopped_status["import"]["state"], "stopped");
    assert_eq!(running_status["import"]["state"], "running");
    assert_eq!(running_status["import"]["rows"][1], retry["row"]);
    assert_eq!(stopped_list["imports"], json!([stopped_status["import"]]));
    assert_eq!(running_list["imports"], json!([running_status["import"]]));
    for (state, status, list) in [
        ("stopped", stopped_status, stopped_list),
        ("pending", running_status, running_list),
    ] {
        if call == OwnerCall::History && state == "pending" {
            continue;
        }
        samples.add(
            &format!("status-{case}-{state}"),
            "import.status",
            params.clone(),
            vec![status],
            &f.root,
        );
        samples.add(
            &format!("list-{case}-{state}"),
            "import.list",
            json!({}),
            vec![list],
            &f.root,
        );
    }
    if call == OwnerCall::History {
        samples.add(
            "retry-history-accepted",
            "import.retry",
            json!({"importId": id, "rowId": row_id}),
            vec![retry],
            &f.root,
        );
    }

    let pending = f.store.import_row(&id, &row_id).unwrap().unwrap();
    assert_eq!(pending.attempt, failed.attempt);
    assert_eq!(pending.step, failed.step);
    assert_eq!(pending.agent_id, failed.agent_id);
    assert!(pending.calls[step].attempted_at_ms > 1);
    for (name, checkpoint) in &failed.calls {
        if name != step {
            assert_eq!(&pending.calls[name], checkpoint, "prior checkpoint {name}");
        }
    }
    Driver::new(
        f.store.clone(),
        f.relay.clone(),
        owner.clone(),
        Arc::new(SystemSources),
    )
    .run(&id)
    .await
    .unwrap();
    let key = format!("import:{id}:{row_id}:{step}:{}", failed.attempt);
    assert_eq!(
        *owner.sends.lock().unwrap(),
        [(key.clone(), false), (key, true)]
    );
    assert_eq!(f.ops().status(params).unwrap()["import"]["state"], "done");
}

async fn management_result(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> Value {
    let corr = request(module, route, method, params).await;
    let (ty, mut body) = frame(module, route, corr).await;
    assert_eq!(ty, FrameType::Response, "{method}: {body}");
    body.as_object_mut().unwrap().remove("result").unwrap()
}

fn other_start(f: &Fixture) -> Value {
    let mut p = f.params();
    p["requestKey"] = json!("another-start");
    p["projects"][0]["projectId"] = json!("pj-other");
    p
}

async fn capture_retries(samples: &mut Samples) {
    let f = Fixture::new();
    let id = text(&f.start(f.params()).await.unwrap(), "importId");
    let row_id = f.head_id(&id);
    let retry = json!({"importId": id, "rowId": row_id});
    let ops = f.ops();
    for (method, result) in [
        ("import.status", ops.status(json!({"importId":"missing"}))),
        (
            "import.watch",
            ops.watch(json!({"importId":"missing"}))
                .map(|_| Value::Null),
        ),
    ] {
        samples.refusal(
            &format!("{}-import-not-found", &method[7..]),
            method,
            json!({"importId":"missing"}),
            result,
            "import_not_found",
            &f.root,
        );
    }
    let missing =
        json!({"importId":"missing", "rowId":"missing", "name":"unallowed", "tag":"unallowed"});
    samples.refusal(
        "retry-import-not-found",
        "import.retry",
        missing.clone(),
        ops.retry(missing),
        "import_not_found",
        &f.root,
    );
    let missing = json!({"importId":id, "rowId":"missing", "name":"unallowed", "tag":"unallowed"});
    samples.refusal(
        "retry-row-not-found",
        "import.retry",
        missing.clone(),
        ops.retry(missing),
        "row_not_found",
        &f.root,
    );
    let mut overrides = retry.clone();
    overrides["name"] = json!("unallowed");
    overrides["tag"] = json!("unallowed");
    samples.refusal(
        "retry-row-not-failed",
        "import.retry",
        overrides.clone(),
        ops.retry(overrides.clone()),
        "row_not_failed",
        &f.root,
    );

    f.seed_legacy_create(&id);
    f.driver(true).run(&id).await.unwrap();
    let params = json!({"importId": id});
    let stopped = ops.status(params.clone()).unwrap();
    assert_eq!(stopped["import"]["state"], "stopped");
    assert_eq!(stopped["import"]["rows"][1]["agentId"], HEAD);
    assert_eq!(
        stopped["import"]["rows"][1]["stopped"]["detail"]["agentId"],
        "agent_old"
    );
    samples.add(
        "status-stopped",
        "import.status",
        params,
        vec![stopped],
        &f.root,
    );
    samples.refusal(
        "retry-row-not-retryable",
        "import.retry",
        overrides.clone(),
        ops.retry(overrides),
        "row_not_retryable",
        &f.root,
    );
    let other = other_start(&f);
    let error = samples.refusal(
        "start-chat-already-imported",
        "import.start",
        other.clone(),
        f.start(other).await,
        "chat_already_imported",
        &f.root,
    );
    assert_eq!(
        error["detail"],
        json!({"chat":{"harness":"pi","session":"chat-049"},"agentId":HEAD,"importId":id,"rowId":row_id})
    );
    capture_existing_head(samples, &f).await;

    for (name, tag, field, accepted) in [
        ("Taken", "ADA", "name", "retry-accepted"),
        ("?", "ADA", "name", "retry-invalid-name"),
        ("Ada", "OWNER-INVALID", "tag", "retry-invalid-tag"),
    ] {
        let f = Fixture::new();
        let ops = f.ops();
        let mut p = f.params();
        p["projects"][0]["head"]["name"] = json!(name);
        p["projects"][0]["head"]["tag"] = json!(tag);
        let id = text(&f.start(p.clone()).await.unwrap(), "importId");
        f.driver(false).run(&id).await.unwrap();
        let row_id = f.head_id(&id);
        let retry = json!({"importId":id, "rowId":row_id, "name":"Ada", "tag":"ADA"});
        if name == "Taken" {
            p["requestKey"] = json!("new-request");
            let error = samples.refusal(
                "start-project-head-pending",
                "import.start",
                p.clone(),
                f.start(p).await,
                "project_head_pending",
                &f.root,
            );
            assert_eq!(
                error["detail"],
                json!({"projectId":PROJECT,"importId":id,"rowId":row_id})
            );
        } else if field == "tag" {
            samples.refusal(
                "retry-name-not-allowed",
                "import.retry",
                retry.clone(),
                ops.retry(retry.clone()),
                "name_not_allowed",
                &f.root,
            );
        }
        let mut retry = retry;
        retry
            .as_object_mut()
            .unwrap()
            .remove(if field == "name" { "tag" } else { "name" });
        let reply = ops.retry(retry.clone()).unwrap();
        assert_eq!(reply["row"]["state"], "pending");
        assert_eq!(reply["row"][field], retry[field]);
        assert!(ops.status(json!({"importId":id})).unwrap()["import"]["endedAtMs"].is_null());
        samples.add(accepted, "import.retry", retry, vec![reply], &f.root);
    }

    let f = Fixture::new();
    let mut p = f.params();
    p["projects"][0]["head"]["chat"]["session"] = json!("changed-source");
    let id = text(&f.start(p).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let retry = json!({"importId": id, "rowId": f.head_id(&id), "tag": "OTHER"});
    samples.refusal(
        "retry-tag-not-allowed",
        "import.retry",
        retry.clone(),
        f.ops().retry(retry),
        "tag_not_allowed",
        &f.root,
    );

    let f = Fixture::new();
    let mut p = f.params();
    p["projects"][0]["head"]["name"] = json!("Taken");
    let id = text(&f.start(p).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let mut p = other_start(&f);
    p["projects"][0]["head"]["chat"]["session"] = json!("other-chat");
    let running = f
        .ops()
        .start(p, future::ready(f.census("pj-other")))
        .await
        .unwrap();
    let retry = json!({"importId":id, "rowId":"missing", "name":"unallowed", "tag":"unallowed"});
    let error = samples.refusal(
        "retry-import-in-progress",
        "import.retry",
        retry.clone(),
        f.ops().retry(retry),
        "import_in_progress",
        &f.root,
    );
    assert_eq!(error["detail"], running);
    let list = f.ops().list(json!({})).unwrap();
    assert_eq!(list["imports"][0]["importId"], running["importId"]);
    assert_eq!(list["imports"][1]["importId"], id);
}

async fn capture_existing_head(samples: &mut Samples, f: &Fixture) {
    let mut start = f.params();
    start["requestKey"] = json!("same-project");
    let project = &mut start["projects"][0];
    project["head"]["chat"]["session"] = json!("different-chat");
    project["head"]["name"] = json!("Bob");
    project["head"].as_object_mut().unwrap().remove("avatar");
    let mut report = project["head"].clone();
    report["chat"]["session"] = json!("another-chat");
    report["name"] = json!("Carol");
    project["hires"] = json!([report]);
    let id = text(&f.start(start).await.unwrap(), "importId");
    let params = json!({"importId": id});
    let ops = f.ops();
    let mut watch = ops.watch(params.clone()).unwrap();
    let initial = watch.next().await.unwrap().unwrap();
    for row in &initial["import"]["rows"].as_array().unwrap()[1..] {
        assert_eq!(row["role"], "hire");
        assert_eq!(row["supervisorAgentId"], HEAD);
    }
    f.driver(false).run(&id).await.unwrap();
    let done = ops.status(params.clone()).unwrap();
    assert_eq!(done["import"]["state"], "done", "{done:#}");
    let rows = done["import"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    for row in &rows[1..] {
        assert_eq!(row["role"], "hire");
        assert_eq!(row["supervisorAgentId"], HEAD);
        assert_ne!(text(row, "agentId"), HEAD);
    }
    while let Some(frame) = watch.next().await.unwrap() {
        if frame["row"]["kind"] == "chat" {
            assert_eq!(frame["row"]["supervisorAgentId"], HEAD);
        }
        if frame["kind"] == "import" {
            assert_eq!(frame["import"], done["import"]);
        }
    }
    samples.add(
        "status-under-existing-head",
        "import.status",
        params,
        vec![done],
        &f.root,
    );
}

async fn request(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> u64 {
    let bytes = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    module.send_request(route, bytes).await
}

async fn frame(module: &mut ModuleHarness, route: RouteHandle, corr: u64) -> (FrameType, Value) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let frame = module.next_frame().await.expect("handler stays connected");
            if frame.header.channel == route.channel && frame.header.corr == corr {
                let body = if frame.body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&frame.body).unwrap()
                };
                break (frame.header.ty, body);
            }
        }
    })
    .await
    .expect("handler must send or end stream")
}

async fn capture_route_refusals(samples: &mut Samples) {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    for (channel, identity, principal) in [
        (
            210,
            BindIdentity::new("fed-phone:00f1e2d3c4b5a697", "ckios-install"),
            Principal::Reserved {
                module_id: "callosum".into(),
            },
        ),
        (
            211,
            BindIdentity::new("desktop", "unstamped"),
            Principal::Direct,
        ),
    ] {
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    identity,
                )
                .with_principal(principal),
            )
            .await;
        for (op, method) in OPS {
            let params = json!({});
            let from_phone = channel == 210;
            let on_every_device = matches!(op, Op::Status | Op::Retry);
            let corr = request(&mut module, route, method, params.clone()).await;
            let reply = module.read_reply(route, corr).await;
            assert_eq!(reply.header.ty, FrameType::Error, "{method}");
            let error: Value = serde_json::from_slice(&reply.body).unwrap();
            if from_phone && on_every_device {
                // The person's phone gets as far as the empty request.
                assert_eq!(error["code"], "invalid_params", "{method}");
                continue;
            }
            assert_eq!(error["code"], "operator_required", "{method}");
            if from_phone || on_every_device {
                samples.add(
                    &format!("{}-operator-required", &method[7..]),
                    method,
                    params,
                    vec![error],
                    &root,
                );
            }
        }
    }
}

#[tokio::test]
async fn start_rechecks_after_concurrent_registry_reads() {
    let f = Fixture::new();
    let barrier = tokio::sync::Barrier::new(2);
    let ops = f.ops();
    let mut p = other_start(&f);
    p["projects"][0]["head"]["chat"]["session"] = json!("other-chat");
    let f = &f;
    let barrier = &barrier;
    let projects = |project| async move {
        barrier.wait().await;
        f.census(project)
    };
    let (a, b) = tokio::join!(
        ops.start(f.params(), projects(PROJECT)),
        ops.start(p, projects("pj-other"))
    );
    let (accepted, error) = match (a, b) {
        (Ok(accepted), Err(error)) | (Err(error), Ok(accepted)) => (accepted, error),
        other => panic!("a single start must win: {other:?}"),
    };
    assert_eq!(error.0, "import_in_progress");
    assert_eq!(error.1, accepted);
    assert_eq!(f.store.list_import_runs().unwrap().len(), 1);
}

#[tokio::test]
async fn retry_writer_rechecks_a_run_started_after_the_row_was_read() {
    let f = Fixture::new();
    let mut p = f.params();
    p["projects"][0]["head"]["name"] = json!("Taken");
    let id = text(&f.start(p).await.unwrap(), "importId");
    f.driver(false).run(&id).await.unwrap();
    let row_id = f.head_id(&id);
    let failed = f.store.import_row(&id, &row_id).unwrap().unwrap();
    assert_eq!(failed.state, ImportRowState::Failed);
    let mut pending = failed.clone();
    pending.state = ImportRowState::Pending;
    pending.failure = None;
    pending.name_override = Some("Ada".into());
    pending.attempt += 1;

    let mut p = other_start(&f);
    p["projects"][0]["head"]["chat"]["session"] = json!("other-chat");
    let started = f
        .ops()
        .start(p, future::ready(f.census("pj-other")))
        .await
        .unwrap();
    let ImportAdvance::Refused(error) = f.store.advance_import_row(&failed, &pending, NOW).unwrap()
    else {
        panic!("the writer must refuse the retry while another run is running");
    };
    assert_eq!(error.code, "import_in_progress");
    assert_eq!(error.detail, started);
    assert_eq!(f.store.import_row(&id, &row_id).unwrap(), Some(failed));
}
