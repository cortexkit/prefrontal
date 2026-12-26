//! What prefrontal runs on while the service refuses a settings file.

use super::*;
use prefrontal_core_module::core_config::applied::fixtures::view;
use prefrontal_core_module::projects_consumer::DisabledProjectsConsumer;
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};
use subc_protocol::config::{ConfigChanged, ConfigGetReply};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};

type Answer = Result<Value, (&'static str, &'static str)>;

const REFUSED: Answer = Err(("value_invalid", "/workers/max_running must be at least 1."));

/// The settings part of the service, with one user file and one file for every
/// project.
struct Service {
    user: std::sync::Mutex<Answer>,
    /// `None` leaves the request without an answer.
    project: std::sync::Mutex<Option<Answer>>,
    project_requests: AtomicUsize,
    changed: tokio::sync::mpsc::UnboundedSender<Option<String>>,
}

impl Service {
    async fn start(
        scratch: &Path,
        storage: Value,
        user: Answer,
        project: Option<Answer>,
    ) -> (Arc<Self>, PathBuf) {
        let connection_file = scratch.join("service.json");
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let (key, id) = ([0x41; 32], [0x42; 16]);
        prefrontal_base::private_state::write_private_file(
            &connection_file,
            json!({"schema": 1,
                "endpoints": [{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}],
                "key": key, "daemon_id": id, "pid": std::process::id(), "daemon_ver": "1"})
            .to_string()
            .as_bytes(),
        )
        .unwrap();
        let (changed, mut announce) = tokio::sync::mpsc::unbounded_channel::<Option<String>>();
        let service = Arc::new(Self {
            user: std::sync::Mutex::new(user),
            project: std::sync::Mutex::new(project),
            project_requests: AtomicUsize::new(0),
            changed,
        });
        let answers = Arc::clone(&service);
        tokio::spawn(async move {
            let (mut wire, _) = listener.accept().await.unwrap();
            authenticate_server(&mut wire, &key, &id, "test", Duration::from_secs(3))
                .await
                .unwrap();
            let hello = read_frame(&mut wire).await.unwrap().unwrap();
            let version = hello.header.ver;
            let build = |ty, corr, body: Value| {
                Frame::build_with_version(
                    version,
                    ty,
                    Flags::new(false, Priority::Interactive, false),
                    0,
                    0,
                    corr,
                    body.to_string().into_bytes(),
                )
                .unwrap()
            };
            let ack = build(
                FrameType::HelloAck,
                hello.header.corr,
                json!({"negotiated_ver": version, "subc_ops": ["catalog.update"],
                    "subc_capabilities": [CONFIG_GATE_CAPABILITY, applied::PROJECT_SETTINGS],
                    "storage": storage}),
            );
            write_frame(&mut wire, &ack).await.unwrap();
            let (mut read, mut write) = wire.into_split();
            let (send, mut outgoing) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(async move {
                while let Some(frame) = outgoing.recv().await {
                    if write_frame(&mut write, &frame).await.is_err() {
                        return;
                    }
                }
            });
            loop {
                let frame = tokio::select! {
                    project = announce.recv() => {
                        let Some(project) = project else { return };
                        let mut hint = ConfigChanged::new(2, vec![]);
                        hint.project_id = project;
                        send.send(build(FrameType::Push, 0, json!(hint))).unwrap();
                        continue;
                    }
                    frame = read_frame(&mut read) => match frame {
                        Ok(Some(frame)) => frame,
                        _ => return,
                    },
                };
                if frame.header.ty != FrameType::Request {
                    continue;
                }
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                let (ty, reply) = match body["op"].as_str() {
                    Some(op @ ("config.declare" | "catalog.update")) => {
                        (FrameType::Response, json!({ "op": op }))
                    }
                    Some("config.get") => match answers.settings(body["project_id"].as_str()) {
                        Some(Ok(view)) => (
                            FrameType::Response,
                            json!(ConfigGetReply::new(Some(view), None)),
                        ),
                        Some(Err((code, message))) => {
                            (FrameType::Error, json!({"code": code, "message": message}))
                        }
                        None => continue,
                    },
                    _ => (
                        FrameType::Error,
                        json!({"code": "not_supported", "message": "not offered by this test"}),
                    ),
                };
                send.send(build(ty, frame.header.corr, reply)).unwrap();
            }
        });
        (service, connection_file)
    }

    fn settings(
        &self,
        project: Option<&str>,
    ) -> Option<Result<ConfigView, (&'static str, &'static str)>> {
        match project {
            None => Some(
                self.user
                    .lock()
                    .unwrap()
                    .clone()
                    .map(|user| view(Some(user), None)),
            ),
            Some(project) => {
                self.project_requests.fetch_add(1, Ordering::SeqCst);
                let answer = self.project.lock().unwrap().clone()?;
                Some(answer.map(|value| view(None, Some((project, value)))))
            }
        }
    }
}

struct Started {
    handler: CoreHandler,
    result: Result<(), ModuleError>,
    took: Duration,
    service: Arc<Service>,
}

impl Started {
    fn manager(&self) -> Arc<ManagerRuntime> {
        Arc::clone(&self.handler.state().expect("prefrontal serves").manager)
    }

    fn user_level(&self) -> Value {
        self.manager().core_config_files().latest(None).unwrap()["autonomy"]["level"].clone()
    }

    async fn findings(&self) -> Vec<Value> {
        let reply = self
            .manager()
            .dispatch("diagnostics.findings", json!({}))
            .await
            .unwrap();
        reply["findings"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|finding| {
                finding["check"]
                    .as_str()
                    .is_some_and(|check| check.ends_with("_settings_refused"))
            })
            .cloned()
            .collect()
    }

    async fn until(&self, what: &str, mut done: impl FnMut(&Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done(self) {
            assert!(Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn storage(scratch: &prefrontal_test_support::ScratchDir) -> StorageDescriptor {
    prefrontal_core_store::production_descriptor(scratch.path().join("store.db").to_string_lossy())
}

async fn start(scratch: &prefrontal_test_support::ScratchDir, user: Answer) -> Started {
    let (service, connection_file) =
        Service::start(scratch.path(), json!(storage(scratch)), user, None).await;
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.to_owned(),
        scratch.path().join("missing-connection.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    let (early, mut initial) = tokio::sync::mpsc::channel(1);
    assert!(handler.inner.initial_config.set(early).is_ok());
    let (handle, serving) = subc_client_rs::serve_with_handle(
        &connection_file,
        ModuleManifest::builder(PREFRONTAL_MODULE_ID, "1").build(),
        handler.clone(),
    )
    .await
    .unwrap();
    tokio::spawn(serving);
    let started = Instant::now();
    let result = handler.startup_with_config(&handle, &mut initial).await;
    Started {
        handler,
        result,
        took: started.elapsed(),
        service,
    }
}

#[tokio::test]
async fn a_start_with_a_refused_user_file_runs_on_the_defaults_until_it_is_corrected() {
    let scratch = prefrontal_test_support::ScratchDir::new("refused-user-first");
    let started = start(&scratch, REFUSED).await;
    started.result.as_ref().expect("prefrontal starts");
    assert!(
        started.took < STARTUP_WAIT,
        "the refusal ends the wait: {:?}",
        started.took
    );
    let settings = started.manager();
    let settings = settings.core_config_files();
    assert!(settings.uses_builtin_defaults());
    assert_eq!(
        settings.latest(None).unwrap(),
        core_config::schema::managed_schema().defaults()
    );
    let findings = started.findings().await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    let path = core_config::global_config_path();
    assert_eq!(
        findings[0]["summary"],
        format!("The settings file {} was refused: /workers/max_running must be at least 1. Prefrontal runs on its default settings.", path.display())
    );
    assert_eq!(findings[0]["severity"], "warn");

    *started.service.user.lock().unwrap() = Ok(json!({"autonomy": {"level": 0.4}}));
    started.service.changed.send(None).unwrap();
    started
        .until("the corrected file applies", |started| {
            started.user_level() == json!(0.4)
        })
        .await;
    assert!(started.findings().await.is_empty());
}

#[tokio::test]
async fn a_start_with_a_refused_user_file_keeps_the_last_settings_that_worked() {
    let scratch = prefrontal_test_support::ScratchDir::new("refused-user-later");
    {
        // An earlier start applied these settings and saved them.
        let store: SharedStore =
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&storage(&scratch)).unwrap());
        let manager = ManagerRuntime::new_for_tests(
            store,
            scratch.path().join("conn.json"),
            scratch.path().join("store.db"),
            scratch.path().to_path_buf(),
        );
        manager
            .apply_managed_settings(view(
                Some(json!({"autonomy": {"level": 0.7}, "remote_exec": {"enabled": true}})),
                None,
            ))
            .unwrap();
    }
    let started = start(&scratch, REFUSED).await;
    started.result.as_ref().expect("prefrontal starts");
    assert_eq!(started.user_level(), json!(0.7));
    let effective = started.manager().core_config_files().latest(None).unwrap();
    assert_eq!(effective["remote_exec"]["enabled"], true);
    let findings = started.findings().await;
    assert_eq!(findings.len(), 1, "{findings:?}");
    assert!(findings[0]["summary"]
        .as_str()
        .unwrap()
        .ends_with("Prefrontal runs on the last settings that worked."));
}

#[test]
fn saved_settings_that_no_longer_fit_the_schema_are_not_used() {
    use prefrontal_core_module::core_config::review::read_again;
    let mut saved = view(Some(json!({"autonomy": {"level": 0.7}})), None);
    // An older program saved values that this one works out differently.
    saved.effective = json!({"autonomy": {"level": 0.7}});
    let read = read_again(saved.clone()).expect("the saved file still fits");
    assert_eq!(
        read.effective,
        view(Some(json!({"autonomy": {"level": 0.7}})), None).effective
    );
    saved.layers[0].bytes = Some(br#"{"a_setting_that_is_gone": 1}"#.to_vec());
    assert!(read_again(saved).is_none());
}

/// A running prefrontal with one bound project.
async fn with_project(
    label: &str,
    answer: Option<Answer>,
) -> (
    CoreHandler,
    PathBuf,
    Arc<Service>,
    prefrontal_test_support::ScratchDir,
) {
    let scratch = prefrontal_test_support::ScratchDir::new(label);
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let (service, connection_file) = Service::start(
        scratch.path(),
        Value::Null,
        Ok(json!({"autonomy": {"level": 0.9}})),
        answer,
    )
    .await;
    let (handle, serving) = subc_client_rs::serve_with_handle(
        &connection_file,
        ModuleManifest::builder(PREFRONTAL_MODULE_ID, "1").build(),
        handler.clone(),
    )
    .await
    .unwrap();
    tokio::spawn(serving);
    let manager = Arc::clone(&handler.state().unwrap().manager);
    let settings = manager.core_config_files();
    let deadline = Instant::now() + Duration::from_secs(10);
    while settings.user_view().is_none() {
        assert!(Instant::now() < deadline, "the user settings arrive");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    settings.enable_projects(
        handle,
        SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer)),
    );
    settings.bind_project(&root, "p");
    (handler, root, service, scratch)
}

#[tokio::test]
async fn a_refused_project_file_delays_no_call() {
    let (handler, root, service, _scratch) = with_project("refused-project", Some(REFUSED)).await;
    let state = handler.state().unwrap();
    let settings = state.manager.core_config_files();
    let started = Instant::now();
    for _ in 0..20 {
        settings.ensure_project(&root, "p").await.unwrap();
    }
    assert!(
        started.elapsed() < applied::VIEW_WAIT,
        "calls waited {:?} for a view that was refused",
        started.elapsed()
    );
    assert_eq!(service.project_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        settings.latest(Some(&root)).unwrap()["autonomy"]["level"],
        json!(0.9)
    );
    let findings = || {
        prefrontal_core_module::diagnostics_findings::refused_project_settings(
            settings,
            now_ms() as i64,
        )
    };
    assert!(
        findings().is_empty(),
        "a project without a settings file has nothing to correct"
    );
    let file = prefrontal_core_module::core_config::paths::project_config_path(&root);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "{}").unwrap();
    let findings = findings();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0]["severity"], "warn");
    assert_eq!(findings[0]["samples"][0]["code"], "value_invalid");

    *service.project.lock().unwrap() = Some(Ok(json!({"autonomy": {"level": 0.0}})));
    service.changed.send(Some("p".into())).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while settings.project_view("p").is_none() {
        assert!(Instant::now() < deadline, "the corrected file applies");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(settings.refused_projects().is_empty());
}

#[tokio::test]
async fn only_the_first_call_waits_for_a_service_that_doesnt_answer() {
    let (handler, root, _service, _scratch) = with_project("silent-project", None).await;
    let state = handler.state().unwrap();
    let settings = state.manager.core_config_files();
    let started = Instant::now();
    settings.ensure_project(&root, "p").await.unwrap();
    assert!(started.elapsed() >= applied::VIEW_WAIT);
    let started = Instant::now();
    for _ in 0..20 {
        settings.ensure_project(&root, "p").await.unwrap();
    }
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(settings.refused_projects().is_empty());
}

/// A project whose settings are still on their way holds up only its own launches.
#[tokio::test]
async fn a_queued_launch_waits_for_no_other_projects_settings() {
    use prefrontal_base::task_lifecycle::work_delivery_items::QueuedTask;
    let (handler, root, service, _scratch) = with_project("cold-queue", None).await;
    let manager = Arc::clone(&handler.state().unwrap().manager);
    let mut cold = QueuedTask::new("mock/model".into(), 1);
    cold.project = Some("p".into());
    cold.project_root = Some(root.to_string_lossy().into_owned());
    let queue = &manager.work.queued;
    queue.lock().unwrap().extend([
        ("bg_cold_a".to_owned(), cold.clone()),
        ("bg_cold_b".to_owned(), cold),
        // The pass drops a queued launch without a task row as soon as it reaches it.
        (
            "bg_later".to_owned(),
            QueuedTask::new("mock/model".into(), 2),
        ),
    ]);

    let started = Instant::now();
    manager
        .work
        .promote_queued_now(manager.owned_work_ports())
        .await;
    assert!(
        started.elapsed() < applied::VIEW_WAIT,
        "the pass waited for the settings"
    );
    let left = || {
        let mut left: Vec<_> = queue.lock().unwrap().keys().cloned().collect();
        left.sort();
        left
    };
    assert_eq!(left(), ["bg_cold_a", "bg_cold_b"]);
    while service.project_requests.load(Ordering::SeqCst) == 0 {
        assert!(started.elapsed() < Duration::from_secs(10), "never asked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    manager
        .work
        .promote_queued_now(manager.owned_work_ports())
        .await;
    assert_eq!(service.project_requests.load(Ordering::SeqCst), 1);
}
