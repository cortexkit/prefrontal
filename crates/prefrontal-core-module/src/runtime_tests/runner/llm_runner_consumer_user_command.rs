use crate::llm_runner_consumer::{build_send_payload, RawCallTransport};
use crate::runtime_tests::runner::llm_runner_consumer::{
    consumer_with_raw_call_transport, one_shot_runtime_with_transport,
};
use crate::user_commands::{INVOKE, STATUS};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const RUNNER: &str =
    include_str!("../../../../../test-vectors/user-commands-v1/llm-runner-v1/user-commands.json");
const PROVIDER: &str = include_str!(
    "../../../../../test-vectors/user-commands-v1/tool-provider-v1/user-commands.json"
);

fn vectors() -> Value {
    serde_json::from_str(RUNNER).unwrap()
}

#[test]
fn published_user_command_vectors_are_byte_pinned() {
    use sha2::{Digest, Sha256};
    for (bytes, sums, published) in [
        (
            RUNNER,
            include_str!("../../../../../test-vectors/user-commands-v1/llm-runner-v1/SHA256SUMS"),
            cortexkit_role_llm_runner::vectors::file("user-commands.json").unwrap(),
        ),
        (
            PROVIDER,
            include_str!(
                "../../../../../test-vectors/user-commands-v1/tool-provider-v1/SHA256SUMS"
            ),
            cortexkit_role_tool_provider::vectors::USER_COMMANDS_JSON,
        ),
    ] {
        let expected = sums
            .lines()
            .find(|line| line.ends_with("  user-commands.json"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes.as_bytes())), expected);
        assert_eq!(bytes.as_bytes(), published.as_bytes());
    }
    let data = vectors();
    for row in data["baselines"].as_array().unwrap() {
        let baseline: cortexkit_role_llm_runner::baseline::Baseline =
            serde_json::from_value(row["baseline"].clone()).unwrap();
        assert_eq!(serde_json::to_value(baseline).unwrap(), row["baseline"]);
    }
    let data: Value = serde_json::from_str(PROVIDER).unwrap();
    for row in data["catalogs"].as_array().unwrap() {
        let catalog: cortexkit_role_tool_provider::catalog::CatalogAnswer =
            serde_json::from_value(row["catalog"].clone()).unwrap();
        assert_eq!(serde_json::to_value(catalog).unwrap(), row["catalog"]);
    }
}

struct Runner {
    advertised: bool,
    calls: Mutex<Vec<(Value, BindIdentity, CallOptions)>>,
    invocations: Mutex<BTreeMap<String, Value>>,
    /// Which published `statuses` row the runner answers `session.user_command_status` with.
    status_row: Mutex<usize>,
}

impl Runner {
    fn new(advertised: bool) -> Arc<Self> {
        Arc::new(Self {
            advertised,
            calls: Mutex::new(vec![]),
            invocations: Mutex::new(BTreeMap::new()),
            status_row: Mutex::new(1),
        })
    }
    fn methods(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(body, _, _)| body["method"].as_str().unwrap().into())
            .collect()
    }
}

impl RawCallTransport for Runner {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&body).unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((body.clone(), bind, options.clone()));
            let result = match body["method"].as_str().unwrap() {
                "role.describe" => {
                    json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":if self.advertised { vec!["user_commands"] } else { vec![] }})
                }
                "session.baseline" => json!({"state":"not_yet"}),
                "session.send" => json!({"state":"active", "run_id":"run-1"}),
                INVOKE => {
                    let _: cortexkit_role_llm_runner::user_commands::UserCommandRequest =
                        serde_json::from_value(body["params"].clone()).unwrap();
                    assert!(body["params"].get("session_ref").is_none());
                    assert!(options.consumer_identity.is_none());
                    let id = body["params"]["invocation_id"].as_str().unwrap().to_owned();
                    let mut invocations = self.invocations.lock().unwrap();
                    invocations
                        .entry(id.clone())
                        .or_insert_with(|| {
                            let mut answer = vectors()["answer"].clone();
                            answer["call_key"] = json!(format!("runner/{id}"));
                            answer
                        })
                        .clone()
                }
                STATUS => {
                    let _: cortexkit_role_llm_runner::user_commands::UserCommandStatusRequest =
                        serde_json::from_value(body["params"].clone()).unwrap();
                    let key = body["params"]["call_key"].as_str().unwrap();
                    if !self
                        .invocations
                        .lock()
                        .unwrap()
                        .values()
                        .any(|answer| answer["call_key"] == key)
                    {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            "unknown_invocation",
                            "no such invocation",
                        )));
                    }
                    vectors()["statuses"][*self.status_row.lock().unwrap()].clone()
                }
                method => panic!("unexpected model/history/notice operation {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

fn head(runtime: &Arc<crate::manager_runtime::ManagerRuntime>, session: &str) {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = runtime.store.ensure_local_machine_binding().unwrap();
    let agent = runtime
        .store
        .create_agent_row(&CreateAgentRow {
            name: format!("Head {session}"),
            tag: format!("head-{session}"),
            role: AgentRole::Head,
            project_id: Some("pj-head".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::Broca,
                address_json: json!({"version":1,"lineage":session}).to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    runtime
        .store
        .register_head_session_scope(&agent.agent_id, 1)
        .unwrap();
    runtime
        .store
        .upsert_primary_session_evidence_with_project_identity(
            session,
            "/work/head",
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                "/work/head",
                "pj-head",
                false,
                None,
            )
            .unwrap(),
            1,
        )
        .unwrap();
}

fn request(session: &str) -> Value {
    let mut request = vectors()["request"].clone();
    request.as_object_mut().unwrap().remove("session_ref");
    request["session"] = json!(session);
    request
}

#[tokio::test]
async fn app_retry_preserves_runner_call_key_and_callers_do_not_collide() {
    let runner = Runner::new(true);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    head(&runtime, "lin_head");
    let first = runtime
        .work
        .session_user_command_op(INVOKE, request("lin_head"), Some("phone:verified-device"))
        .await
        .unwrap();
    let retry = runtime
        .work
        .session_user_command_op(INVOKE, request("lin_head"), Some("phone:verified-device"))
        .await
        .unwrap();
    assert_eq!(retry, first);
    let other = runtime
        .work
        .session_user_command_op(INVOKE, request("lin_head"), Some("desktop:verified-device"))
        .await
        .unwrap();
    assert_ne!(first["call_key"], other["call_key"]);
    assert_eq!(runner.invocations.lock().unwrap().len(), 2);
    assert_eq!(first["reply"], vectors()["answer"]["reply"]);
    for (call, bind, _) in runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(call, _, _)| call["method"] == INVOKE)
    {
        assert_eq!(call["params"]["input"], " 20\n ");
        assert!(call["params"].get("session_ref").is_none());
        let _: cortexkit_role_llm_runner::user_commands::UserCommandRequest =
            serde_json::from_value(call["params"].clone()).unwrap();
        assert_eq!(
            bind.session, "lin_head",
            "head never uses the worker alfonso prefix"
        );
    }
    assert!(runner
        .methods()
        .iter()
        .all(|method| matches!(method.as_str(), "role.describe" | INVOKE)));
}

#[tokio::test]
async fn worker_target_is_refused_before_any_runner_relay() {
    use prefrontal_core::manager::task_record::RecordTaskInput;
    let runner = Runner::new(true);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    let task = runtime
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg-command".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    runtime
        .store
        .set_task_session("bg-command", "worker-session", task.row_version, 2)
        .unwrap();
    // A stale registry entry must not turn a worker into a head.
    head(&runtime, "worker-session");
    for (method, request) in [
        (INVOKE, request("worker-session")),
        (
            STATUS,
            json!({"session":"worker-session","call_key":"runner/1"}),
        ),
    ] {
        assert_eq!(
            runtime
                .work
                .session_user_command_op(method, request, Some("phone"))
                .await
                .unwrap_err()
                .code,
            "no_person"
        );
    }
    assert!(runner.methods().is_empty());
}

/// TRANSITION: goes with the folder-based reference translation in
/// `crate::session_ref::current`, once no caller holds a folder-based reference.
#[tokio::test]
async fn a_folder_based_reference_finds_the_same_head_as_the_runner_based_one() {
    let runner = Runner::new(true);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    head(&runtime, "lin_v1");
    let current = crate::session_ref::broca("broca", "lin_v1");
    // The reference the head carried before the runner replaced the folder,
    // under the root core binds it to.
    let folder = crate::session_ref::legacy("broca", "/work/head", "lin_v1");
    assert_ne!(folder, current);
    let by_ref = |reference: &str| {
        let mut request = vectors()["request"].clone();
        request["session_ref"] = json!(reference);
        request
    };
    for (reference, caller) in [(&current, "phone:current"), (&folder, "phone:folder")] {
        runtime
            .work
            .session_user_command_op(INVOKE, by_ref(reference), Some(caller))
            .await
            .unwrap_or_else(|error| panic!("{caller}: {error:?}"));
    }
    let relayed: Vec<(Value, String)> = runner
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(call, _, _)| call["method"] == INVOKE)
        .map(|(call, bind, _)| (call["params"]["session_ref"].clone(), bind.session.clone()))
        .collect();
    assert_eq!(
        relayed,
        [
            (Value::Null, "lin_v1".to_owned()),
            (Value::Null, "lin_v1".to_owned())
        ],
        "both references select the same route without putting identity in the body"
    );

    // A reference no session answers to still finds nothing.
    let unknown = crate::session_ref::legacy("broca", "/work/other", "lin_v1");
    let error = runtime
        .work
        .session_user_command_op(INVOKE, by_ref(&unknown), Some("phone:unknown"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "user_commands_unsupported");
    assert_eq!(error.detail.unwrap()["reason"], "no_runner_for_session");
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(call, _, _)| call["method"] == INVOKE)
            .count(),
        2
    );
}

#[tokio::test]
async fn status_is_a_person_only_read_and_preserves_runner_refusals() {
    let runner = Runner::new(true);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    head(&runtime, "lin_status");
    let answer = runtime
        .work
        .session_user_command_op(INVOKE, request("lin_status"), Some("phone"))
        .await
        .unwrap();
    let session_ref = crate::session_ref::broca("broca", "lin_status");
    let status = runtime
        .work
        .session_user_command_op(
            STATUS,
            json!({"session_ref":session_ref,"call_key":answer["call_key"]}),
            Some("phone"),
        )
        .await
        .unwrap();
    assert_eq!(status, vectors()["statuses"][1]);
    let error = runtime
        .work
        .session_user_command_op(
            STATUS,
            json!({"session":"lin_status","call_key":"missing"}),
            Some("phone"),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "unknown_invocation");
    assert_eq!(runner.methods(), ["role.describe", INVOKE, STATUS, STATUS]);
}

/// Every status row llm-runner 0.4.0 publishes, including the `outcome_unknown` row the
/// release added, comes back to the app exactly as the runner sent it.
#[tokio::test]
async fn every_published_status_row_is_returned_unchanged() {
    let runner = Runner::new(true);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    head(&runtime, "lin_rows");
    let answer = runtime
        .work
        .session_user_command_op(INVOKE, request("lin_rows"), Some("phone"))
        .await
        .unwrap();
    let rows = vectors()["statuses"].as_array().unwrap().clone();
    assert!(rows.iter().any(|row| row["state"] == "outcome_unknown"));
    for (index, row) in rows.iter().enumerate() {
        *runner.status_row.lock().unwrap() = index;
        let status = runtime
            .work
            .session_user_command_op(
                STATUS,
                json!({"session":"lin_rows","call_key":answer["call_key"]}),
                Some("phone"),
            )
            .await
            .unwrap();
        assert_eq!(&status, row);
    }
}

#[tokio::test]
async fn unsupported_targets_and_runner_groups_are_typed_and_never_invoke() {
    let runner = Runner::new(false);
    let runtime = one_shot_runtime_with_transport(runner.clone());
    for method in [INVOKE, STATUS] {
        let error = runtime
            .work
            .session_user_command_op(method, request("no-runner"), Some("phone"))
            .await
            .unwrap_err();
        assert_eq!(error.code, "user_commands_unsupported");
        assert_eq!(error.detail.unwrap()["reason"], "no_runner_for_session");
    }
    assert!(runner.methods().is_empty());
    head(&runtime, "lin_legacy");
    for method in [INVOKE, STATUS] {
        let mut request = request("lin_legacy");
        request["call_key"] = json!("runner/1");
        let error = runtime
            .work
            .session_user_command_op(method, request, Some("phone"))
            .await
            .unwrap_err();
        assert_eq!(error.code, "user_commands_unsupported");
        assert_eq!(error.detail.unwrap()["reason"], "runner_group_missing");
    }
    assert_eq!(runner.methods(), ["role.describe"]);
    assert_eq!(
        runtime
            .work
            .session_user_command_op(INVOKE, request("lin_legacy"), None)
            .await
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
    assert_eq!(
        runtime
            .dispatch(INVOKE, request("lin_legacy"))
            .await
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
}

#[tokio::test]
async fn inline_autonomous_sends_remain_planless_even_when_user_commands_advertised() {
    for advertised in [false, true] {
        let runner = Runner::new(advertised);
        let consumer = consumer_with_raw_call_transport(runner.clone());
        for (class, session) in [
            ("mason", "mason-one"),
            ("oneshot", "oneshot-one"),
            ("sidekick", "sidekick-planner-one"),
            ("sidekick", "sidekick-review-one"),
            ("consult", "consult-one"),
            ("spec", "spec-one"),
        ] {
            let payload = json!({"prompt":"work", "system":"inline instructions", "model":{"provider":"anthropic","model":"model"}, "session_class":class});
            consumer
                .send_worker_turn(Path::new("/work"), session, "send-1", payload.clone())
                .await
                .unwrap();
            let frozen =
                build_send_payload(&format!("frozen-{session}"), "send-1", payload, json!([]))
                    .unwrap();
            consumer
                .send_frozen(Path::new("/work"), &format!("frozen-{session}"), &frozen)
                .await
                .unwrap();
        }
        let calls = runner.calls.lock().unwrap();
        let sends: Vec<_> = calls
            .iter()
            .filter(|(body, _, _)| body["method"] == "session.send")
            .collect();
        assert_eq!(sends.len(), 12);
        for (send, _, _) in sends {
            assert!(send["params"].get("plan").is_none());
            assert_eq!(send["params"]["system"], "inline instructions");
            assert!(send["params"]["tools"].is_array());
        }
    }
}

#[tokio::test]
async fn planned_autonomous_sends_negotiate_non_person_only_when_advertised() {
    use crate::fetch_plan::plan::*;
    for advertised in [false, true] {
        let runner = Runner::new(advertised);
        let consumer = consumer_with_raw_call_transport(runner.clone());
        for kind in [SessionKind::Worker, SessionKind::Reader] {
            let session = format!("planned-{}", kind.role_preset());
            let spec = session_spec(
                kind,
                worker_role_item("mason"),
                &Manifests::default(),
                RunnerCapabilities::default(),
            );
            let mut expected = build_plan(&spec).unwrap().value;
            let payload = build_send_payload(
                &session,
                "send-1",
                json!({"prompt":"work", "model":{"provider":"anthropic","model":"model"}}),
                json!([]),
            )
            .unwrap();
            let mut request: Value = serde_json::from_str(&payload).unwrap();
            crate::fetch_plan::admission::attach_plan(&mut request, &expected).unwrap();
            consumer
                .send_frozen(Path::new("/work"), &session, &request.to_string())
                .await
                .unwrap();
            if advertised {
                expected["interactive"] = json!(false);
            }
            let calls = runner.calls.lock().unwrap();
            let (send, _, _) = calls
                .iter()
                .rev()
                .find(|(body, _, _)| body["method"] == "session.send")
                .unwrap();
            assert_eq!(send["params"]["plan"], expected);
        }
    }
}

#[test]
fn head_plans_omit_interactive_and_non_person_presets_negotiate_it() {
    use crate::fetch_plan::plan::*;
    for advertised in [false, true] {
        for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
            let spec = session_spec(
                kind,
                worker_role_item("mason"),
                &Manifests::default(),
                RunnerCapabilities {
                    declares_user_commands: advertised,
                    ..Default::default()
                },
            );
            let plan = build_plan(&spec).unwrap();
            if advertised && kind != SessionKind::Head {
                assert_eq!(plan.value["interactive"], false);
            } else {
                assert!(plan.value.get("interactive").is_none());
            }
        }
    }
}
