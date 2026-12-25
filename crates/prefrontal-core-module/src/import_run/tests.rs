use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use prefrontal_base::entorhinal_sessions::{self, Registration};
use prefrontal_base::fetch_plan::plan::{build_plan, PlanItem, PlanSpec, RunnerCapabilities};
use prefrontal_core_store::import_run::{
    FrozenProject, ImportCall, ImportChat, ImportRow, ImportRowState, ImportStep, NewImportRun,
};
use prefrontal_test_support::ScratchDir;
use sha2::{Digest, Sha256};

use super::*;

const RUN: &str = "import-example";
const ROOT: &str = "/projects/example";
const AGENT: &str = "agent-example";
const SESSION: &str = "ses_00000000000000000000000000000042";
const SESSION_REF: &str = "session:example/opaque";
const LIST_SHA: &str = "8c5f59c268a6e9c03f6f748b0bc7ac9484925fe5d02e643f58f0f6947f06c719";
const DONE: &str = include_str!("mc_samples/run.done.reply.json");
const RUNNING: &str = include_str!("mc_samples/run.running.reply.json");

fn parse(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

struct Fixture {
    project: FrozenProject,
    preflight: ImportRow,
    row: ImportRow,
}

impl Fixture {
    fn new() -> Self {
        let project = FrozenProject {
            row_id: "row-project".into(),
            project_id: "pj-example".into(),
            workspace_id: "workspace-example".into(),
            roots: vec![ROOT.into()],
            old_projects: vec![],
            head: Some(FrozenPick {
                row_id: "row-head".into(),
                chat: ImportChat {
                    harness: "opencode2".into(),
                    session: "ses_legacy_example".into(),
                },
                name: "Import head".into(),
                tag: "TEST".into(),
                model: json!({"provider":"anthropic","model":"claude","variant":"fast"}),
                persona: "alfonso".into(),
                avatar: None,
                folder: ROOT.into(),
                project_root: ROOT.into(),
            }),
            hires: vec![],
        };
        let scratch = ScratchDir::new("import-request-fixture");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "import-requests",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        store
            .start_import_run(&NewImportRun {
                import_id: RUN.into(),
                request_key: "start-example".into(),
                body_digest: "digest-example".into(),
                projects: vec![project.clone()],
                started_at_ms: 10,
            })
            .unwrap()
            .unwrap();
        let head = project.head.as_ref().unwrap();
        let mut row = store.import_row(RUN, &head.row_id).unwrap().unwrap();
        assert_eq!(row.step, ImportStep::Check);
        let preflight = row.clone();
        row.state = ImportRowState::Running;
        row.step = ImportStep::History;
        row.waiting_on = None;
        row.agent_id = Some(AGENT.into());
        let plan = build_plan(&PlanSpec {
            system_text_items: vec![PlanItem::new(
                prefrontal_core::MODULE_ID,
                "head",
                json!({"model":{"provider":"anthropic","id":"claude"}}),
            )],
            compaction_item: Some(PlanItem::new(MAGIC_CONTEXT, "head", json!({}))),
            runner_capabilities: RunnerCapabilities {
                declares_compaction: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        row.binding = Some(ImportBinding {
            runner_module: THALAMUS.into(),
            harness: "opencode2".into(),
            native_session: Some(SESSION.into()),
            project_root: ROOT.into(),
            model: head.model.clone(),
            plan: plan.value,
            plan_identity: plan.identity,
            route_projection: None,
            catalog_guard: None,
            host_started_at_ms: None,
            adopted_at_ms: None,
            broca_session_name: None,
        });
        for (call, reply) in [
            (OwnerCall::Check, json!({"ok":true,"floor":33})),
            (
                OwnerCall::Prepare,
                json!({"prepared": {"prepare_id":"prep_example","expires_at_ms":1000}}),
            ),
            (
                OwnerCall::Install,
                json!({
                    "harness":"opencode2", "session_id_new":SESSION, "session_ref_new":SESSION_REF,
                    "native_session":"opencode-storage-session", "tag_highest":44,
                    "list":{"served_by":"destination","id":"list-example","messages":9,"bytes":1039,"sha256":LIST_SHA},
                }),
            ),
            (OwnerCall::CodeHistory, json!({"done":{}})),
            (OwnerCall::History, wire::decode(parse(DONE)).unwrap()),
            (OwnerCall::Compose, json!({"declares_adopt":true})),
        ] {
            row.calls.insert(
                call.as_str().into(),
                ImportCall {
                    attempted_at_ms: 10,
                    request_key: None,
                    install_claimed: false,
                    reply: Some(reply),
                },
            );
        }
        Self {
            project,
            preflight,
            row,
        }
    }

    fn request<'a>(&'a self, call: OwnerCall, key: &'a str) -> OwnerRequest<'a> {
        OwnerRequest {
            call,
            project: &self.project,
            pick: (call != OwnerCall::Knowledge).then(|| self.project.head.as_ref().unwrap()),
            row: &self.row,
            request_key: key,
            is_resend: false,
        }
    }
}

fn encoded((op, params): (&str, Value)) -> Value {
    serde_json::from_slice(&wire::body("method", op, params)).unwrap()
}

#[test]
fn knowledge_without_a_head_uses_the_project_import_contract() {
    let mut f = Fixture::new();
    f.project.head = None;
    f.row.role = None;
    f.row.chat = None;
    f.row.agent_id = None;
    f.row.step = ImportStep::Knowledge;
    let (method, params) =
        magic_context_request(&f.request(OwnerCall::Knowledge, "unused")).unwrap();
    assert_eq!(method, "import.project");
    assert_eq!(
        params,
        json!({"import_id": RUN, "project_id": f.project.project_id, "folders": [ROOT]})
    );
    let already_present = json!({"done": {
        "memories": 0, "notes": 0, "primers": 0, "commits": 0, "user_memories": 0,
        "already_present": {"memories": 812, "notes": 14, "primers": 3, "commits": 2210, "user_memories": 40},
    }});
    assert_eq!(
        magic_context_reply(OwnerCall::Knowledge, already_present.clone()).unwrap(),
        already_present
    );
}

#[test]
fn import_project_sends_old_projects_unchanged_and_omits_empty() {
    let mut f = Fixture::new();
    let expected_without = r#"{"method":"import.project","params":{"folders":["/projects/example"],"import_id":"import-example","project_id":"pj-example"}}"#;
    let (method, params) =
        magic_context_request(&f.request(OwnerCall::Knowledge, "unused")).unwrap();
    assert_eq!(method, "import.project");
    assert_eq!(
        wire::body("method", method, params).as_slice(),
        expected_without.as_bytes()
    );

    f.project.old_projects = vec!["mc-old-2".into(), " mc-old-1 ".into(), "é-old".into()];
    let expected_with = r#"{"method":"import.project","params":{"folders":["/projects/example"],"import_id":"import-example","old_projects":["mc-old-2"," mc-old-1 ","é-old"],"project_id":"pj-example"}}"#;
    for is_resend in [false, true] {
        let req = OwnerRequest {
            is_resend,
            ..f.request(OwnerCall::Knowledge, "unused")
        };
        let (method, params) = magic_context_request(&req).unwrap();
        assert_eq!(method, "import.project");
        assert_eq!(
            wire::body("method", method, params).as_slice(),
            expected_with.as_bytes()
        );
    }

    // A project without a chat uses the same knowledge contract.
    f.project.head = None;
    f.row.role = None;
    f.row.chat = None;
    f.row.agent_id = None;
    f.row.step = ImportStep::Knowledge;
    let (method, params) =
        magic_context_request(&f.request(OwnerCall::Knowledge, "unused")).unwrap();
    assert_eq!(
        wire::body("method", method, params).as_slice(),
        expected_with.as_bytes()
    );
    f.project.old_projects.clear();
    let (method, params) =
        magic_context_request(&f.request(OwnerCall::Knowledge, "unused")).unwrap();
    assert_eq!(
        wire::body("method", method, params).as_slice(),
        expected_without.as_bytes()
    );
}

#[test]
fn import_project_unknown_member_refusal_decodes_to_owner_stop() {
    for reply in [
        json!({"error": {
            "code": "invalid_params",
            "message": "Unknown parameter: old_projects",
            "detail": {"field": "old_projects"},
        }}),
        json!({
            "code": "invalid_params",
            "message": "Unknown parameter: old_projects",
            "detail": {"field": "old_projects"},
        }),
    ] {
        let OwnerOutcome::Stop { code, detail } = wire::decode(reply).unwrap_err().outcome() else {
            panic!("expected a refusal stop");
        };
        assert_eq!(code, "invalid_params");
        assert_eq!(
            detail,
            json!({
                "field": "old_projects",
                "owner_message": "Unknown parameter: old_projects",
            })
        );
    }
}

#[test]
fn thalamus_install_requires_a_prepare_id() {
    let mut f = Fixture::new();
    f.row.calls.remove(OwnerCall::Prepare.as_str()).unwrap();
    assert!(matches!(
        install::thalamus_import_request(&f.request(OwnerCall::Install, "install-key")),
        Err(wire::WireError::MissingCheckpoint("prepare"))
    ));
}

#[test]
fn magic_context_requests_match_the_frozen_frames() {
    let f = Fixture::new();
    let preflight = OwnerRequest {
        row: &f.preflight,
        ..f.request(OwnerCall::Check, "unused")
    };
    assert_eq!(
        encoded(magic_context_request(&preflight).unwrap()),
        parse(include_str!("mc_samples/check.request.json"))
    );
    for (call, mut expected) in [
        (
            OwnerCall::History,
            parse(include_str!("mc_samples/run.request.json")),
        ),
        (
            OwnerCall::Check,
            parse(include_str!("mc_samples/check.request.json")),
        ),
        (
            OwnerCall::Knowledge,
            parse(include_str!("mc_samples/project.request.json")),
        ),
    ] {
        if call == OwnerCall::History {
            // The frozen sample uses illustrative route IDs, not this runner's IDs.
            expected["params"]["destination"]["session"] = json!(SESSION);
            expected["params"]["destination"]["runner"] = json!(THALAMUS);
        } else if call == OwnerCall::Check {
            // A Check replay after Create carries the destination IDs.
            expected["params"]["project_id"] = json!("pj-example");
            expected["params"]["agent_id"] = json!(AGENT);
        }
        let req = f.request(call, "unused");
        assert_eq!(encoded(magic_context_request(&req).unwrap()), expected);
        let replay = OwnerRequest {
            is_resend: true,
            ..req
        };
        assert_eq!(encoded(magic_context_request(&replay).unwrap()), expected);
    }
}

#[test]
fn magic_context_call_timeout_leaves_headroom_for_running_replies() {
    assert!(wire::options().timeout >= Duration::from_secs(15));
}

#[test]
fn history_and_first_view_use_the_prepared_install_reply() {
    let mut f = Fixture::new();
    let frame = parse(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/thalamus-reader-checks/import-prepare-captured-v1/install.reply.json"
    )));
    let installed = install::decode_thalamus_install(wire::decode(frame).unwrap(), "pi").unwrap();
    let binding = f.row.binding.as_mut().unwrap();
    binding.harness = "pi".into();
    binding.native_session = Some("ses_b41066f2a4574af0b44884966ac0baeb".into());
    f.row
        .calls
        .get_mut(OwnerCall::Install.as_str())
        .unwrap()
        .reply = Some(installed);

    let history = encoded(magic_context_request(&f.request(OwnerCall::History, "unused")).unwrap());
    assert_eq!(
        history["params"]["destination"],
        json!({
            "harness": "pi",
            "runner": THALAMUS,
            "session": "ses_b41066f2a4574af0b44884966ac0baeb",
            "session_ref": "d9096c9a58cc29d9d2accdd67ab09039",
        })
    );
    let view = encoded(
        install::install_view_request(&f.request(OwnerCall::FirstView, "view-key")).unwrap(),
    );
    assert_eq!(
        view["params"]["session_id_new"],
        "ses_b41066f2a4574af0b44884966ac0baeb"
    );
    assert_eq!(view["params"]["tag_checkpoint"], 4823);
}

#[test]
fn history_decodes_done_and_honors_the_running_delay() {
    let done = parse(DONE);
    let reply =
        magic_context_reply(OwnerCall::History, wire::decode(done.clone()).unwrap()).unwrap();
    assert_eq!(reply, done["result"]);
    let running = magic_context_reply(OwnerCall::History, wire::decode(parse(RUNNING)).unwrap());
    assert!(
        matches!(running.unwrap_err().outcome(), OwnerOutcome::Retry { code, retry_after: Some(delay), .. }
        if code == "running" && delay == Duration::from_secs(2))
    );
}

#[test]
fn host_start_does_not_send_a_plain_plan_for_an_imported_view() {
    let mut f = Fixture::new();
    f.row.binding.as_mut().unwrap().plan["compaction_item"] = Value::Null;
    let req = f.request(OwnerCall::HostStart, "key");
    let binding = adopt::runner_binding(&req).unwrap();
    assert!(matches!(adopt::runner_request(&req, &binding),
        Err(WireError::Refusal { code, .. }) if code == "plan_stale"));
}

#[test]
fn real_owner_request_samples() {
    let mut f = Fixture::new();
    let mut samples = BTreeMap::new();
    let mut add = |name, value| {
        samples.insert(
            name,
            format!("{}\n", serde_json::to_string_pretty(&value).unwrap()),
        );
    };
    let preflight = OwnerRequest {
        row: &f.preflight,
        ..f.request(OwnerCall::Check, "unused")
    };
    add(
        "preflight-import.check.request.json",
        encoded(magic_context_request(&preflight).unwrap()),
    );
    for (name, call) in [
        ("import.project.request.json", OwnerCall::Knowledge),
        ("import.check.request.json", OwnerCall::Check),
        ("import.run.request.json", OwnerCall::History),
    ] {
        add(
            name,
            encoded(magic_context_request(&f.request(call, "unused")).unwrap()),
        );
    }

    let attempt = f.row.attempt;
    let key = |call: OwnerCall| format!("import:{RUN}:row-head:{}:{attempt}", call.as_str());
    let mut preparing = f.preflight.clone();
    preparing.step = ImportStep::Prepare;
    preparing.calls.insert(
        OwnerCall::Check.as_str().into(),
        f.row.calls[OwnerCall::Check.as_str()].clone(),
    );
    let prepare_key = key(OwnerCall::Prepare);
    let prepare = OwnerRequest {
        row: &preparing,
        ..f.request(OwnerCall::Prepare, &prepare_key)
    };
    let prepare = encoded(install::thalamus_import_request(&prepare).unwrap());
    assert_eq!(prepare["method"], "import.prepare");
    assert_eq!(
        prepare["params"],
        json!({
            "request_key": prepare_key,
            "import_id": RUN,
            "source": f.project.head.as_ref().unwrap().chat,
            "tag_floor": 33,
        })
    );
    add("import.prepare.request.json", prepare.clone());
    let install_key = key(OwnerCall::Install);
    let install = encoded(
        install::thalamus_import_request(&f.request(OwnerCall::Install, &install_key)).unwrap(),
    );
    assert_eq!(install["method"], "import.install");
    let mut params = prepare["params"].clone();
    params["request_key"] = json!(install_key);
    params["prepare_id"] = json!("prep_example");
    assert_eq!(install["params"], params);
    add("import.install.request.json", install);

    let view = encoded(
        install::install_view_request(&f.request(OwnerCall::FirstView, &key(OwnerCall::FirstView)))
            .unwrap(),
    );
    assert_eq!(
        view["params"],
        json!({
            "request_key": key(OwnerCall::FirstView), "session_id_new": SESSION,
            "tag_checkpoint": 44, "view": parse(DONE)["result"]["done"]["view"],
        })
    );
    add("import.install_view.request.json", view);

    add(
        "compose-role.describe.request.json",
        serde_json::from_slice(
            &crate::message_marks::wire_body(crate::runner_head::OP_ROLE_DESCRIBE, json!({}))
                .unwrap(),
        )
        .unwrap(),
    );

    // Record resolves the frozen project root via Projects before the local write.
    add(
        "record-resolve.request.json",
        serde_json::to_value(cortexkit_project_identity::Request::new(
            "resolve",
            cortexkit_project_identity::ResolveParams::new(ROOT.to_owned(), None),
        ))
        .unwrap(),
    );
    for (name, call) in [
        ("harness.host_start.request.json", OwnerCall::HostStart),
        ("session.adopt.request.json", OwnerCall::SessionAdopt),
    ] {
        let key = key(call);
        let req = f.request(call, &key);
        let binding = adopt::runner_binding(&req).unwrap();
        let frame = encoded(adopt::runner_request(&req, &binding).unwrap());
        assert_eq!(frame["params"]["send_id"], key);
        assert_eq!(frame["params"]["plan"], binding.plan);
        let keys: Vec<_> = frame["params"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            if call == OwnerCall::HostStart {
                vec!["model", "plan", "send_id"]
            } else {
                vec!["plan", "send_id"]
            }
        );
        add(name, frame);
    }
    let register = |f: &Fixture| {
        let binding =
            adopt::runner_binding(&f.request(OwnerCall::RegisterSession, "unused")).unwrap();
        let params = Registration::runner_head(&binding).params();
        serde_json::from_slice::<Value>(&entorhinal_sessions::request_bytes(
            entorhinal_sessions::REGISTER,
            params,
        ))
        .unwrap()
    };
    add("agent.register_session.request.json", register(&f));

    f.project.head.as_mut().unwrap().chat = ImportChat {
        harness: "oh-my-pi".into(),
        session: "legacy-omp-session".into(),
    };
    let b = f.row.binding.as_mut().unwrap();
    b.runner_module = BROCA.into();
    b.harness = BROCA.into();
    b.broca_session_name = b.native_session.clone();
    f.row
        .calls
        .get_mut(OwnerCall::Install.as_str())
        .unwrap()
        .reply = Some(
        parse(include_str!(
            "omp_samples/import-omp-v1/omp.import.reply.json"
        ))["result"]
            .clone(),
    );
    let run = encoded(magic_context_request(&f.request(OwnerCall::History, "unused")).unwrap());
    let registration = register(&f);
    let reference = &registration["params"]["ref"];
    assert!(reference
        .as_str()
        .is_some_and(|s| !s.is_empty() && s != SESSION));
    assert_eq!(
        run["params"]["destination"],
        json!({
            "runner": BROCA, "harness": BROCA, "session": SESSION, "session_ref": reference,
        })
    );
    add("omp-import.run.request.json", run);
    add("omp-agent.register_session.request.json", registration);
    let omp_view =
        encoded(install::install_view_request(&f.request(OwnerCall::FirstView, "unused")).unwrap());
    assert_eq!(
        omp_view["params"],
        json!({
            "tag_checkpoint": 42, "view": parse(DONE)["result"]["done"]["view"],
        })
    );
    add("omp-session.install_view.request.json", omp_view);

    let root = std::env::var_os("IMPORT_REQUEST_SAMPLES_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/import-requests-v1")
        });
    let sums = samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    samples.insert("SHA256SUMS", sums);
    for (name, bytes) in samples {
        let path = root.join(name);
        if std::env::var_os("RECORD_IMPORT_REQUEST_SAMPLES").is_some() {
            fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(fs::read(path).unwrap(), bytes.as_bytes(), "{name}");
        }
    }
}
