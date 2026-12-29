use std::time::Duration;

use prefrontal_base::agent_hire::run_approved;
use prefrontal_base::agent_registry_ops::ApprovedHire;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::hire_request::{
    hire_create_relay_key, CatalogHireStartStatus, HirePlacement, HireStep,
};

use super::*;
use crate::agent_create_reader_tests::{role_shape_refusals, RoleShapeRefusal};

pub(super) mod generation;

const PACKAGE: &str = "@cortexkit/hire-persona";
const WIRES: &str = include_str!("../../../../../../test-vectors/catalog-hire-v1/hire.json");
const V2_WIRES: &str =
    include_str!("../../../../../../test-vectors/ento-catalog-0-1-142/hire.json");
const PERSON_WIRES: &str =
    include_str!("../../../../../../test-vectors/ento-catalog-review-v2.4/hire-person.json");
const WORKSPACE_PACKAGE: &str = "@example/persona-cto";
const REFUSALS: &str = include_str!("../../../../../../test-vectors/catalog-hire-v1/refusals.json");
const RETIRED: &str = include_str!("../../../../../../test-vectors/catalog-retired-v1/served.json");

fn is_retired(method: &str, body: &Value) -> bool {
    let rows = serde_json::from_str::<Vec<Value>>(RETIRED).unwrap();
    rows.iter().any(|row| {
        row["op"] == method
            && (method != "catalog.ack_activation"
                || body["target"] != "install"
                || body.get("agent_id").is_some())
    })
}

fn wire(case: &str, field: &str) -> Value {
    wire_from(WIRES, case, field)
}

fn response(case: &str) -> Value {
    wire(case, "reply_bytes")["result"].clone()
}

fn v2_wire(case: &str, field: &str) -> Value {
    wire_from(V2_WIRES, case, field)
}

fn wire_from(bytes: &str, case: &str, field: &str) -> Value {
    let rows: Vec<Value> = serde_json::from_str(bytes).unwrap();
    let row = rows.iter().find(|row| row["case"] == case).unwrap();
    serde_json::from_str(row[field].as_str().unwrap()).unwrap()
}

fn v2_review(body: &Value, workspace: bool, scenario: Scenario) -> Value {
    let case = if workspace {
        "hire-prepare-workspace"
    } else {
        "hire-prepare"
    };
    let result = v2_wire(case, "reply_bytes")["result"].clone();
    let name = body["package"].as_str().unwrap();
    let mut result: Value =
        serde_json::from_str(&result.to_string().replace(WORKSPACE_PACKAGE, name)).unwrap();
    result["requested_by"] = body["requested_by"].clone();
    result["change"]["add"]["version"] = body["version"].clone();
    if body.get("version").is_some() {
        result["review_digest"] = json!("c".repeat(64));
        result["review_id"] = json!("<review-pinned>");
    }
    if body["request_key"].as_str().unwrap().ends_with(":prepare") {
        result["review_id"] = json!("<review-refreshed>");
        if matches!(
            scenario,
            Scenario::DigestOnly | Scenario::ReviewContentChanged
        ) {
            result["review_digest"] = json!("d".repeat(64));
        }
        if matches!(scenario, Scenario::ReviewContentChanged) {
            result["sections"][1]["text"] = json!("Different effects after approval");
        }
    }
    if workspace {
        result["subject"]["title"] = json!("Engineering lead");
    } else {
        result["agent_id"] = response("prepare")["agent_id"].clone();
        if matches!(scenario, Scenario::WithChanges) {
            result.as_object_mut().unwrap().remove("picks");
            let packages = result["packages"].as_array_mut().unwrap();
            for (name, kind, title) in [
                (generation::REVIEW_SKILL, "skill", Some("Review skill")),
                (generation::REVIEW_FLOW, "flow", Some("Review automation")),
                (generation::MANDATORY_FLOW, "flow", None),
            ] {
                packages.push(
                    json!({"name":name,"kind":kind,"version":"1.0.0","status":"added",
                    "summary":"Fixture package","parents":[PACKAGE],"title":title}),
                );
            }
        } else {
            result["picks"] = response("prepare")["picks"].clone();
        }
    }
    result
}

fn refusal(code: &str) -> RelayFailure {
    let error = [WIRES, REFUSALS]
        .into_iter()
        .flat_map(|bytes| serde_json::from_str::<Vec<Value>>(bytes).unwrap())
        .find(|row| row["outcome"] == "error" && row["case"] == code)
        .map_or_else(
            || ErrorBody::new(code, "fixture refusal"),
            |row| serde_json::from_str(row["reply_bytes"].as_str().unwrap()).unwrap(),
        );
    RelayFailure::VerifiedEntorhinalRefusal(error)
}

#[derive(Clone, Copy)]
enum Scenario {
    WorkspaceHead,
    WorkspaceReview,
    WorkspacePersonReview,
    Installed,
    Already,
    AppReview,
    AppPicksReview,
    WithChanges,
    DigestOnly,
    ReviewContentChanged,
    CreateRefused(&'static str),
    Retry(Option<&'static str>),
}

struct CatalogRelay {
    relay: Arc<Relay>,
    scenario: Scenario,
    calls: Mutex<Vec<(String, Value)>>,
    committed: Mutex<Option<Value>>,
    read_at_create: Mutex<Option<prefrontal_core_store::catalog_reconcile::Selections>>,
    create_refusal: Mutex<Option<RoleShapeRefusal>>,
    reviewed: Mutex<Option<Arc<generation::ReviewedCatalog>>>,
}

#[subc_client_rs::async_trait]
impl IdentityRelay for CatalogRelay {
    async fn supervisor_advertised(&self) -> bool {
        matches!(
            self.scenario,
            Scenario::WorkspaceHead | Scenario::WorkspaceReview
        ) && self.relay.supervisor_advertised().await
    }

    async fn call(&self, method: &str, body: Value) -> Result<Value, RelayFailure> {
        assert!(
            !is_retired(method, &body),
            "sent retired request: {method} {body}"
        );
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), body.clone()));
        if method == "agent.create" {
            if let Some(sample) = self.create_refusal.lock().unwrap().as_ref() {
                return Err(sample.replay());
            }
        }
        let workspace_person = matches!(self.scenario, Scenario::WorkspacePersonReview);
        let workspace_review =
            workspace_person || matches!(self.scenario, Scenario::WorkspaceReview);
        let v2_create = if workspace_review {
            "create-workspace-head-with-review"
        } else {
            "create-with-review"
        };
        match method {
            "enumerate" | "agent.set_avatar" | "agent.set_supervisor"
                if matches!(
                    self.scenario,
                    Scenario::WorkspaceHead
                        | Scenario::WorkspaceReview
                        | Scenario::WorkspacePersonReview
                ) =>
            {
                self.relay.call(method, body).await
            }
            "agent.create" if matches!(self.scenario, Scenario::WorkspaceHead) => {
                assert_eq!(body["role"], "workspace_head");
                assert!(body.get("project_id").is_none());
                assert!(body.get("install").is_none());
                let reply = self.relay.create(body)?;
                if let Some(target) = self.read_at_create.lock().unwrap().take() {
                    self.relay
                        .store
                        .reconcile_catalog_selections(target, AT)
                        .unwrap();
                }
                Ok(reply)
            }
            "catalog.hire_prepare" => {
                assert!(self.committed.lock().unwrap().is_none());
                assert_eq!(body["review"], "v2");
                if matches!(self.scenario, Scenario::Already) {
                    assert!(body.get("requested_by").is_none());
                    assert_eq!(body["package"], PACKAGE);
                    assert_eq!(body["project_id"], PROJECT);
                    assert!(body.get("version").is_none());
                    return Ok(response("already"));
                }
                if matches!(
                    self.scenario,
                    Scenario::AppReview | Scenario::AppPicksReview
                ) {
                    assert!(body.get("requested_by").is_none());
                    assert_eq!(body["package"], PACKAGE);
                    assert_eq!(body["project_id"], PROJECT);
                    assert!(body.get("workspace_id").is_none());
                    let case = if matches!(self.scenario, Scenario::AppPicksReview) {
                        "prepare-person-with-picks"
                    } else {
                        "prepare-person"
                    };
                    return Ok(wire_from(PERSON_WIRES, case, "reply_bytes")["result"].clone());
                }
                if workspace_person {
                    assert!(body.get("requested_by").is_none());
                    assert_eq!(body["package"], WORKSPACE_PACKAGE);
                    assert_eq!(body["workspace_id"], WORKSPACE);
                    assert!(body.get("project_id").is_none());
                    let mut review =
                        v2_wire("hire-prepare-workspace", "reply_bytes")["result"].clone();
                    review.as_object_mut().unwrap().remove("requested_by");
                    return Ok(review);
                }
                let key = body["request_key"].as_str().unwrap();
                if matches!(self.scenario, Scenario::WithChanges) {
                    let catalog = self.reviewed.lock().unwrap().clone();
                    if let Some(catalog) = catalog {
                        catalog.check().await;
                    }
                    let mut review = v2_review(&body, false, self.scenario);
                    if body.get("requested_by").is_none() {
                        review.as_object_mut().unwrap().remove("requested_by");
                    }
                    return Ok(review);
                }
                assert!(key.starts_with("hire-proposal:") || key.starts_with("hire-ask:"));
                assert_v2_placement(&body, workspace_review);
                if key.ends_with(":resolve") {
                    assert!(body.get("version").is_none());
                    assert!(body.get("agent_id").is_none());
                } else {
                    assert_eq!(body["version"], "1.0.0");
                }
                if body["package"] == "@example/hire-persona" {
                    let mut error = ErrorBody::new("publisher_not_trusted", "fixture refusal");
                    error.detail = Some(json!({"publisher":{
                        "fingerprint":"e59aba440dbdcfead40e3951057f266b2319ba945125a5d551c369b8daa2423d",
                        "scope":"@example",
                    }}));
                    return Err(RelayFailure::VerifiedEntorhinalRefusal(error));
                }
                if body["package"] == "@cortexkit/not-a-persona" {
                    let mut review = v2_review(&body, workspace_review, self.scenario);
                    review["subject"]["kind"] = json!("flow");
                    return Ok(review);
                }
                assert_eq!(
                    body["package"],
                    if workspace_review {
                        WORKSPACE_PACKAGE
                    } else {
                        PACKAGE
                    }
                );
                let review = v2_review(&body, workspace_review, self.scenario);
                if key.ends_with(":prepare") {
                    assert_eq!(body["agent_id"], review["agent_id"]);
                }
                Ok(review)
            }
            "agent.create" => {
                let already = matches!(self.scenario, Scenario::Already);
                let app_review = matches!(self.scenario, Scenario::AppReview);
                let (sample, result) = if already {
                    (
                        wire("create_already", "request_bytes"),
                        response("create_already"),
                    )
                } else if app_review {
                    (
                        wire_from(PERSON_WIRES, "create-person", "request_bytes"),
                        wire_from(PERSON_WIRES, "create-person", "reply_bytes")["result"].clone(),
                    )
                } else if workspace_review {
                    (
                        v2_wire(v2_create, "request_bytes"),
                        v2_wire(v2_create, "reply_bytes")["result"].clone(),
                    )
                } else {
                    (
                        wire("create_installed", "request_bytes"),
                        response("create_installed"),
                    )
                };
                assert_eq!(body["agent_id"], result["agent"]["agent_id"]);
                let mut expected = sample["params"]["install"].clone();
                if workspace_person {
                    expected.as_object_mut().unwrap().remove("requested_by");
                } else if !already && !app_review {
                    expected = v2_wire(v2_create, "request_bytes")["params"]["install"].clone();
                    let calls = self.calls.lock().unwrap();
                    let prepare = &calls
                        .iter()
                        .rev()
                        .find(|(op, _)| op == "catalog.hire_prepare")
                        .unwrap()
                        .1;
                    assert!(prepare["request_key"]
                        .as_str()
                        .unwrap()
                        .ends_with(":prepare"));
                    let refreshed = v2_review(prepare, workspace_review, self.scenario);
                    if let Some(requester) = prepare.get("requested_by") {
                        expected["requested_by"] = requester.clone();
                    } else {
                        expected.as_object_mut().unwrap().remove("requested_by");
                    }
                    expected["review_id"] = refreshed["review_id"].clone();
                    expected["review_digest"] = refreshed["review_digest"].clone();
                    if !workspace_review && !matches!(self.scenario, Scenario::WithChanges) {
                        expected["selections"] = selections();
                    } else if matches!(self.scenario, Scenario::WithChanges) {
                        expected.as_object_mut().unwrap().remove("selections");
                    }
                }
                assert_eq!(body["install"], expected);
                if let Scenario::CreateRefused(code) = self.scenario {
                    return Err(refusal(code));
                }
                let reviewed = self.reviewed.lock().unwrap().clone();
                if let Some(catalog) = reviewed {
                    let (version, configuration): (String, String) = self.relay.store
                        .with_board_write_for_test(|conn| conn.query_row(
                            "SELECT version, configuration_json FROM catalog_hire_unfinished WHERE agent_id=?1",
                            [body["agent_id"].as_str().unwrap()],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )).unwrap();
                    assert_eq!(version, "1.0.0");
                    assert_eq!(
                        serde_json::from_str::<Value>(&configuration).unwrap()["changes"]
                            .as_array()
                            .unwrap()
                            .len(),
                        4
                    );
                    catalog.publish();
                    catalog.consumer.read_install_target().await.unwrap();
                    assert!(catalog
                        .consumer
                        .installed_packages()
                        .persona(PACKAGE)
                        .is_some());
                }
                let mut committed = self.committed.lock().unwrap();
                if let Some(reply) = committed.as_ref() {
                    return Ok(reply.clone());
                }
                self.relay.identity.lock().unwrap().generation =
                    result["generation"].as_i64().unwrap() - 1;
                if workspace_review {
                    assert_eq!(body["role"], "workspace_head");
                    assert_eq!(body["workspace_id"], WORKSPACE);
                    assert!(body.get("project_id").is_none());
                }
                let mut reply = self.relay.create(body)?;
                reply["install"] = result["install"].clone();
                if let Some(target) = self.read_at_create.lock().unwrap().take() {
                    self.relay
                        .store
                        .reconcile_catalog_selections(target, AT)
                        .unwrap();
                }
                *committed = Some(reply.clone());
                match self.scenario {
                    Scenario::Retry(None) => {
                        Err(RelayFailure::OutcomeUnknown("create reply lost".into()))
                    }
                    Scenario::Retry(Some(code)) => Err(refusal(code)),
                    _ => Ok(reply),
                }
            }
            other => panic!("unexpected call to fake Entorhinal: {other}"),
        }
    }
}

fn assert_v2_placement(body: &Value, workspace: bool) {
    assert_eq!(body["review"], "v2");
    assert!(body["requested_by"]["agent_id"]
        .as_str()
        .is_some_and(|id| !id.is_empty()));
    if workspace {
        assert_eq!(body["workspace_id"], WORKSPACE);
        assert!(body.get("project_id").is_none());
    } else {
        assert_eq!(body["project_id"], PROJECT);
        assert!(body.get("workspace_id").is_none());
    }
}

#[tokio::test]
async fn catalog_hire_person_v2_sends_no_requester_or_approval_marker() {
    capture_project_person_review(&mut Samples::new()).await;
}

pub(super) async fn capture_project_person_review(samples: &mut Samples) {
    let (f, _, _, relay) = setup(Scenario::AppReview).await;
    generation::attach(&f).await;
    let mut params = hire_cases::params("catalog-app-review", hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    let reply = hire_cases::capture(
        &f,
        samples,
        "catalog-app-review",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(
        reply["agent_id"],
        wire_from(PERSON_WIRES, "create-person", "reply_bytes")["result"]["agent"]["agent_id"],
        "{reply}; calls: {:?}",
        relay.calls.lock().unwrap()
    );
    let calls = relay.calls.lock().unwrap();
    let methods: Vec<_> = calls.iter().map(|(op, _)| op.as_str()).collect();
    assert_eq!(methods, ["catalog.hire_prepare", "agent.create"]);
}

#[tokio::test]
async fn catalog_hire_person_still_refuses_reviews_that_need_choices() {
    let (f, _, _, relay) = setup(Scenario::AppPicksReview).await;
    let mut params = hire_cases::params("catalog-app-picks", hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    let reply = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "catalog-app-picks",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(reply["code"], "hire_catalog_pick_required", "{reply}");
    let calls = relay.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "catalog.hire_prepare");
}

fn workspace_params(name: &str, workspace: &str, package: &str) -> Value {
    json!({
        "request_key":"workspace-catalog-app", "name":name, "tag":name,
        "placement":{"role":"workspace_head", "workspace_id":workspace},
        "persona":{"package":package}, "purpose":"Coordinate workspace engineering.",
        "harness":"broca", "model":{"provider":"anthropic","model":"claude-opus-5-5"},
        "avatar":{"type":"creature.classic","genome":"ab".repeat(1024),"version":1},
    })
}

async fn workspace_capture(
    f: &Fixture,
    samples: &mut Samples,
    name: &'static str,
    params: Value,
) -> Value {
    hire_cases::capture(
        f,
        samples,
        name,
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::AcceptWithCatalogPlan,
    )
    .await
}

#[tokio::test]
async fn catalog_hire_person_installs_an_uninstalled_workspace_persona() {
    capture_workspace_person_review(&mut Samples::new()).await;
}

pub(super) async fn capture_workspace_person_review(samples: &mut Samples) {
    let (f, _, _, relay) = setup(Scenario::WorkspacePersonReview).await;
    let publish = Arc::new(AtomicBool::new(false));
    generation::attach_uninstalled(&f, Arc::clone(&publish)).await;
    let mut params = workspace_params("Example Head", WORKSPACE, WORKSPACE_PACKAGE);
    params["model"] = json!({"provider":"example", "model":"example-model"});
    tokio::time::pause();
    let first = workspace_capture(
        &f,
        samples,
        "catalog-workspace-head-install-pending",
        params.clone(),
    )
    .await;
    tokio::time::resume();
    let agent_id = first["agent_id"].as_str().unwrap();
    assert_eq!(first, json!({"state":"started", "agent_id":agent_id}));
    assert!(matches!(
        f.store().catalog_hire_start_status(agent_id).unwrap(),
        Some(CatalogHireStartStatus::WaitingForPersona)
    ));
    let checks = f.checks("catalog-workspace-head-install-pending");
    let mut retries = Default::default();
    let resume = async |retries: &mut _| {
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::AcceptWithCatalogPlan,
            retries,
            AT,
        )
        .await
    };
    assert_eq!(resume(&mut retries).await, None);
    assert!(f.store().runner_head_binding(agent_id).unwrap().is_none());
    publish.store(true, std::sync::atomic::Ordering::SeqCst);
    f.manager()
        .persona
        .catalog_consumer()
        .unwrap()
        .read_install_target()
        .await
        .unwrap();
    assert_eq!(resume(&mut retries).await, None);
    assert!(f
        .store()
        .catalog_hire_start_status(agent_id)
        .unwrap()
        .is_none());
    let binding = f.store().runner_head_binding(agent_id).unwrap().unwrap();
    assert!(binding.host_started_at_ms.is_some());
    let reply = workspace_capture(
        &f,
        samples,
        "catalog-workspace-head-install-started",
        params,
    )
    .await;
    assert_eq!(reply, first);
    assert_eq!(
        f.store()
            .agent_configuration(agent_id)
            .unwrap()
            .unwrap()
            .persona_id,
        WORKSPACE_PACKAGE
    );
    let calls = relay.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(op, _)| op == "catalog.hire_prepare" || op == "agent.create")
            .map(|(op, _)| op.as_str())
            .collect::<Vec<_>>(),
        ["catalog.hire_prepare", "agent.create"]
    );
}

#[tokio::test]
async fn catalog_hire_starts_workspace_head_with_installed_persona() {
    let logs = prefrontal_base::log_capture::LogCapture::default();
    let _trace = tracing::subscriber::set_default(logs.clone());
    let (f, _, _, relay) = setup(Scenario::WorkspaceHead).await;
    let package = "@cortexkit/persona-cto";
    generation::attach_named(&f, package, Arc::new(AtomicBool::new(true))).await;
    let params = workspace_params("Frank", "cortexkit", package);
    let reply = workspace_capture(
        &f,
        &mut Samples::new(),
        "workspace-catalog-app",
        params.clone(),
    )
    .await;
    assert_eq!(
        reply["state"],
        "started",
        "{reply}; logs: {:?}",
        logs.entries()
    );
    let id = reply["agent_id"].as_str().unwrap();
    let row = f.store().get_agent_row(id).unwrap().unwrap();
    assert_eq!(row.role, AgentRole::WorkspaceHead);
    assert_eq!(row.workspace_id.as_deref(), Some("cortexkit"));
    assert!(row.project_id.is_none());
    let recorded = f
        .store()
        .hire_request("workspace-catalog-app")
        .unwrap()
        .unwrap();
    assert_eq!(recorded.params, params);
    assert_eq!(
        recorded.launch.as_ref().unwrap().bound_folder,
        f.root.to_str().unwrap()
    );
    assert_eq!(
        recorded.last_completed_step,
        Some(prefrontal_core_store::hire_request::HireStep::F)
    );
    let config = f.store().agent_configuration(id).unwrap().unwrap();
    assert_eq!(config.persona_id, package);
    assert_eq!(
        config.persona_incarnation.as_deref(),
        Some("fixture-incarnation")
    );
    assert!(config.items.is_empty());
    let binding = f.store().runner_head_binding(id).unwrap().unwrap();
    assert_eq!(binding.project_root, f.root.to_str().unwrap());
    assert_eq!(binding.model, params["model"]);
    assert!(binding.adopted_at_ms.is_some());
    let active = f
        .store()
        .active_persona_revision(&format!("agent:{id}"))
        .unwrap()
        .unwrap();
    let revision = f.store().persona_revision(&active).unwrap().unwrap();
    let payload: Value = serde_json::from_str(&revision.payload_json).unwrap();
    assert_eq!(payload["catalog_pin"]["head"]["name"], package);
    assert_eq!(payload["catalog_pin"]["head"]["version"], "1.0.0");
    assert_eq!(f.relay.avatar_calls.lock().unwrap().len(), 1);
    let calls = relay.calls.lock().unwrap();
    assert!(!calls.iter().any(|(op, _)| op == "catalog.hire_prepare"));
    let (_, create) = calls.iter().find(|(op, _)| op == "agent.create").unwrap();
    assert_eq!(create["workspace_id"], "cortexkit");
}

#[tokio::test]
async fn catalog_hire_does_not_switch_workspace_persona_when_installed_version_changes_at_create() {
    let (f, _, _, relay) = setup(Scenario::WorkspaceHead).await;
    generation::attach(&f).await;
    *relay.read_at_create.lock().unwrap() =
        Some(prefrontal_core_store::catalog_reconcile::Selections {
            generation: 13,
            locked: [(PACKAGE.into(), "fixture-incarnation".into())].into(),
            persona_versions: [(PACKAGE.into(), "2.0.0".into())].into(),
            ..Default::default()
        });
    let reply = workspace_capture(
        &f,
        &mut Samples::new(),
        "workspace-catalog-app",
        workspace_params("Example Head", WORKSPACE, PACKAGE),
    )
    .await;
    assert_eq!(reply["code"], "hire_persona_changed", "{reply}");
    let frozen = f
        .store()
        .frozen_hire_configuration("workspace-catalog-app")
        .unwrap()
        .unwrap();
    assert_eq!(frozen.persona_version.as_deref(), Some("1.0.0"));
    assert_eq!(
        frozen.persona_incarnation.as_deref(),
        Some("fixture-incarnation")
    );
    let recorded = f
        .store()
        .hire_request("workspace-catalog-app")
        .unwrap()
        .unwrap();
    let id = recorded.agent_id.as_deref().unwrap();
    assert!(f.store().agent_configuration(id).unwrap().is_none());
    assert!(f.store().runner_head_binding(id).unwrap().is_none());
}

#[tokio::test]
async fn catalog_hire_workspace_head_proposal_for_an_installed_persona_skips_review() {
    let f = Fixture::new();
    let default =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let lead = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "workspace-lead",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params(
            "workspace-lead",
            json!({"role":"workspace_head", "workspace_id":WORKSPACE}),
        ),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(lead["state"], "started", "{lead}");
    drop(default);
    let lead = lead["agent_id"].as_str().unwrap();
    let binding = f.store().runner_head_binding(lead).unwrap().unwrap();
    let route = RouteContext {
        session: binding.native_session,
        ..hire_cases::route("opencode2", false, false)
    };
    let relay = set_catalog_relay(&f, Scenario::WorkspaceHead);
    generation::attach(&f).await;
    let catalog = f.manager().persona.catalog_consumer().unwrap();
    let refresh = prefrontal_base::bus::entorhinal_changes::Refresh::default();
    let mut args = proposal_args(PACKAGE);
    args["placement"] =
        json!({"role":"workspace_head", "workspace_id":WORKSPACE, "reports_to":lead});
    let card = tokio::select! {
        card = propose(&f, &route, &args) => card.unwrap(),
        _ = catalog.follow_install_roles(&refresh) => unreachable!("catalog follower stopped"),
    };
    assert!(relay.calls.lock().unwrap().is_empty());
    let ask = card["requestID"].as_str().unwrap();
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let result = install(&f, &relay, ask, lead).await;
    let HireReply::Started { agent_id } = result else {
        panic!("expected a started hire: {result:?}");
    };
    let recorded = f
        .store()
        .hire_request(&format!("hire-ask:{ask}"))
        .unwrap()
        .unwrap();
    assert_eq!(recorded.params["persona"]["version"], "1.0.0");
    assert_eq!(
        f.store()
            .agent_configuration(&agent_id)
            .unwrap()
            .unwrap()
            .persona_id,
        PACKAGE
    );
}

async fn workspace_review_samples() -> serde_json::Map<String, Value> {
    use std::sync::atomic::{AtomicBool, Ordering};

    let f = Fixture::new();
    let default =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let mut samples = Samples::new();
    let lead = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "workspace-lead",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params(
            "workspace-lead",
            json!({"role":"workspace_head", "workspace_id":WORKSPACE}),
        ),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(lead["state"], "started", "{lead}");
    drop(default);
    let lead = lead["agent_id"].as_str().unwrap();
    let binding = f.store().runner_head_binding(lead).unwrap().unwrap();
    let route = RouteContext {
        session: binding.native_session,
        ..hire_cases::route("opencode2", false, false)
    };
    let relay = set_catalog_relay(&f, Scenario::WorkspaceReview);
    let publish = Arc::new(AtomicBool::new(false));
    generation::attach_uninstalled(&f, Arc::clone(&publish)).await;
    let catalog = f.manager().persona.catalog_consumer().unwrap();
    let refresh = prefrontal_base::bus::entorhinal_changes::Refresh::default();
    let mut args = proposal_args(WORKSPACE_PACKAGE);
    args["placement"] =
        json!({"role":"workspace_head", "workspace_id":WORKSPACE, "reports_to":lead});
    let card = tokio::select! {
        card = propose(&f, &route, &args) => card.unwrap(),
        _ = catalog.follow_install_roles(&refresh) => unreachable!("catalog follower stopped"),
    };
    assert!(card["request"]["context"]
        .as_str()
        .unwrap()
        .contains("Engineering lead (@example/persona-cto 1.0.0)"));
    record(
        &mut samples,
        "catalog-workspace-head-proposal",
        request("hire", args),
        json!({"result": card}),
    );
    let ask = card["requestID"].as_str().unwrap();
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    publish.store(true, Ordering::SeqCst);
    catalog.read_install_target().await.unwrap();
    let reply = install(&f, &relay, ask, lead).await;
    assert!(matches!(reply, HireReply::Started { .. }), "{reply:?}");
    let calls = relay.calls.lock().unwrap();
    for (op, body) in calls
        .iter()
        .filter(|(op, _)| op == "catalog.hire_prepare" || op == "agent.create")
    {
        let requester = if op == "agent.create" {
            &body["install"]["requested_by"]
        } else {
            &body["requested_by"]
        };
        assert_eq!(*requester, json!({"agent_id":lead}));
    }
    let mut value = serde_json::to_value(samples).unwrap();
    super::persona::normalize_catalog_sample(&mut value, ask, &route.session, &f.root);
    value.as_object_mut().map(std::mem::take).unwrap()
}

#[tokio::test(start_paused = true)]
async fn catalog_hire_with_installed_persona_waits_for_create_generation() {
    const KEY: &str = "installed-catalog-hire-fence";
    let (f, _, _, relay) = setup(Scenario::Already).await;
    generation::attach(&f).await;
    // The persona is already published, but the applied selection at create
    // lags the generation returned by Entorhinal's create reply.
    *relay.read_at_create.lock().unwrap() =
        Some(prefrontal_core_store::catalog_reconcile::Selections {
            generation: 1,
            locked: [(PACKAGE.into(), "fixture-incarnation".into())].into(),
            persona_versions: [(PACKAGE.into(), "1.0.0".into())].into(),
            ..Default::default()
        });
    let mut params = hire_cases::params(KEY, hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    let route = hire_cases::route("ck-desktop", true, false);
    let finishes = AtomicUsize::new(0);
    let run = async || {
        let checks = f.checks(KEY);
        let HandlerOutcome::Response(body) = dispatch_using(
            f.store(),
            f.manager(),
            Some(&route),
            params.clone(),
            &checks,
            |request| {
                finishes.fetch_add(1, Ordering::SeqCst);
                sample_runner::finish(
                    f.manager(),
                    request,
                    &checks,
                    None,
                    RunnerReply::AcceptWithCatalogPlan,
                )
            },
        )
        .await
        else {
            panic!("expected a hire reply")
        };
        let reply: Value = serde_json::from_slice(&body).unwrap();
        reply["result"].clone()
    };
    let first = run();
    tokio::pin!(first);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut first)
            .await
            .is_err(),
        "the hire must not reply while the catalog fence is up"
    );
    let row = f.store().hire_request(KEY).unwrap().unwrap();
    let agent = row.agent_id.as_deref().unwrap();
    assert_eq!(row.last_completed_step, Some(HireStep::C));
    assert!(row.reply.is_none());
    assert!(f.store().agent_hire_in_progress(agent).unwrap());
    let retry = run();
    tokio::pin!(retry);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), &mut retry)
            .await
            .is_err(),
        "a retry must wait for the in-flight hire"
    );
    assert_eq!(finishes.load(Ordering::SeqCst), 0);
    f.manager()
        .persona
        .catalog_consumer()
        .unwrap()
        .read_install_target()
        .await
        .unwrap();
    let (first, retry) =
        tokio::time::timeout(Duration::from_secs(1), async { tokio::join!(first, retry) })
            .await
            .expect("the install read should wake the hire before its activation timeout");
    assert_eq!(first, json!({"state":"started", "agent_id":agent}));
    assert_eq!(retry, first);
    assert_eq!(run().await, first);
    assert_eq!(finishes.load(Ordering::SeqCst), 1);
    let row = f.store().hire_request(KEY).unwrap().unwrap();
    assert_eq!(row.last_completed_step, Some(HireStep::F));
    assert!(matches!(
        row.terminal_reply(),
        Some(HireReply::Started { .. })
    ));
    let binding = f.store().runner_head_binding(agent).unwrap().unwrap();
    assert!(binding.host_started_at_ms.is_some());
    assert_eq!(
        relay
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "agent.create")
            .count(),
        1
    );
}

#[tokio::test]
async fn catalog_hire_release_completes_unready_already_hire_with_one_notice() {
    let (f, _, _, relay) = setup(Scenario::Already).await;
    generation::attach_with_projection(&f, false).await;
    let mut params = hire_cases::params("unready-catalog-app", hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    let route = hire_cases::route("ck-desktop", true, false);
    let run = async || {
        hire_cases::capture(
            &f,
            &mut Samples::new(),
            "unready-catalog-app",
            &route,
            params.clone(),
            RunnerReply::Accept,
        )
        .await
    };
    let reply = run().await;
    let agent = reply["agent_id"].as_str().unwrap_or_else(|| {
        panic!(
            "catalog hire did not complete before staging: {reply}; calls: {:?}",
            relay.calls.lock().unwrap()
        )
    });
    let row = f.store().agent_configuration(agent).unwrap().unwrap();
    assert_eq!(row.persona_id, PACKAGE);
    assert!(!f.store().agent_hire_in_progress(agent).unwrap());
    assert!(f.store().catalog_hire_waiting_for_persona(agent).unwrap());
    assert!(f.store().runner_head_binding(agent).unwrap().is_none());
    assert_eq!(run().await, reply);
    assert_eq!(f.store().agent_configuration(agent).unwrap().unwrap(), row);
    assert_eq!(
        relay
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(op, _)| op == "agent.create")
            .count(),
        1
    );
    let notices = f.store().with_board_write_for_test(|c| c.query_row(
        "SELECT count(*) FROM inbox_item WHERE idempotency_key='hire-notice:unready-catalog-app'", [], |r| r.get::<_, i64>(0),
    )).unwrap();
    assert_eq!(notices, 1);
}

#[tokio::test]
async fn deferred_catalog_hire_retries_until_folder_approved() {
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    assert_eq!(
        deferred_details_status(&f, &agent).await["state"],
        "waiting"
    );
    publish_persona(&f, &publish).await;
    approve_project(f.manager(), PROJECT, false);

    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    let next = AT + 1_000;
    assert_eq!(
        sample_runner::resume_deferred(f.manager(), &checks, RunnerReply::Accept, &mut retries, AT)
            .await,
        Some(next)
    );
    assert_deferred_waiting(&f, &agent, "folder_not_approved").await;

    approve_project(f.manager(), PROJECT, true);
    assert_eq!(
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::Accept,
            &mut retries,
            next
        )
        .await,
        None
    );
    assert!(f.store().runner_head_binding(&agent).unwrap().is_some());
    assert!(deferred_details_status(&f, &agent).await.is_null());
}

#[tokio::test]
async fn deferred_catalog_hire_retries_until_model_offered() {
    let (f, agent, publish) = deferred_operator_hire("lost-offer").await;
    let checks = f.checks("unready-catalog-app");
    // The test model is unavailable on rechecks but available on the first lookup.
    checks
        .model_reads
        .store(1, std::sync::atomic::Ordering::SeqCst);
    publish_persona(&f, &publish).await;

    let mut retries = Default::default();
    let next = AT + 1_000;
    assert_eq!(
        sample_runner::resume_deferred(f.manager(), &checks, RunnerReply::Accept, &mut retries, AT)
            .await,
        Some(next)
    );
    assert_deferred_waiting(&f, &agent, "model_not_offered").await;

    let checks = f.checks("unready-catalog-app");
    assert_eq!(
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::Accept,
            &mut retries,
            next
        )
        .await,
        None
    );
    assert!(f.store().runner_head_binding(&agent).unwrap().is_some());
    assert!(deferred_details_status(&f, &agent).await.is_null());
}

#[tokio::test]
async fn deferred_catalog_hire_starts_after_prolonged_runner_trouble() {
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    assert_eq!(
        f.manager()
            .resume_deferred_catalog_hires(&checks, &mut retries)
            .await,
        None
    );
    publish_persona(&f, &publish).await;

    let mut now = AT;
    for delay_secs in [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 600, 600] {
        let next = now + delay_secs * 1_000;
        assert_eq!(
            sample_runner::resume_deferred(
                f.manager(),
                &checks,
                RunnerReply::Busy,
                &mut retries,
                now
            )
            .await,
            Some(next),
            "busy runner at {} seconds",
            (now - AT) / 1_000
        );
        // An early wake from a catalog change must not start the agent or move its deadline.
        assert_eq!(
            sample_runner::resume_deferred(
                f.manager(),
                &checks,
                RunnerReply::Accept,
                &mut retries,
                now + 1
            )
            .await,
            Some(next)
        );
        now = next;
    }
    assert_deferred_waiting(&f, &agent, "runner_busy").await;
    assert_eq!(
        f.store().deferred_catalog_hire_starts().unwrap()[0].failed_attempts,
        12
    );
    let binding = || f.store().runner_head_binding(&agent).unwrap().unwrap();
    assert!(binding().host_started_at_ms.is_none());
    assert_eq!(
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::Accept,
            &mut retries,
            now
        )
        .await,
        None
    );
    assert!(binding().host_started_at_ms.is_some());
    assert!(!f
        .store()
        .runner_head_has_unfinished_hire(&agent, None)
        .unwrap());
    assert!(deferred_details_status(&f, &agent).await.is_null());
}

async fn assert_deferred_waiting(f: &Fixture, agent: &str, code: &str) {
    assert!(f.store().catalog_hire_waiting_for_persona(agent).unwrap());
    assert!(f
        .store()
        .runner_head_has_unfinished_hire(agent, None)
        .unwrap());
    let status = deferred_details_status(f, agent).await;
    // Agent details report the last failed start while the durable hire is still waiting.
    assert_eq!(status["state"], "failed");
    assert_eq!(status["code"], code);
    assert!(status.get("detail").is_none(), "{status}");
    let text = match code {
        "folder_not_approved" => {
            "Couldn't start its chat: the start folder isn't approved for this project. CortexKit tries again by itself."
        }
        "model_not_offered" => "Couldn't start its chat: the model isn't offered on this computer any more. CortexKit tries again by itself. If the model is gone for good, retire this Fonso and hire it with another one.",
        "runner_busy" => {
            "Couldn't start its chat: the program that runs it is busy. CortexKit tries again by itself."
        }
        _ => panic!("no text expected for {code}"),
    };
    assert_eq!(status["text"], text);
    assert_eq!(status["retrying"], true);
}

#[tokio::test]
async fn deferred_catalog_hire_settles_permanent_failure_and_notifies_proposer_once() {
    use prefrontal_core_store::hire_request::HireStep;

    let (f, route, head, relay) = setup(Scenario::Installed).await;
    let publish = Arc::new(std::sync::atomic::AtomicBool::new(false));
    generation::attach_switchable(&f, Arc::clone(&publish)).await;
    let ask = approve(&f, &route).await;
    let decision = f.store().active_approved_hire(&ask).unwrap().unwrap();
    crate::dispatch::agent_hire::approval::drive_hire_for_sample(
        f.store(),
        &decision,
        AT + 2,
        || install(&f, &relay, &ask, &head),
    )
    .await;
    let request_key = decision.request_key();
    let request = f.store().hire_request(&request_key).unwrap().unwrap();
    let agent = request.agent_id.unwrap();
    assert!(f.store().catalog_hire_waiting_for_persona(&agent).unwrap());
    publish_persona(&f, &publish).await;

    let checks = f.checks("catalog-hire");
    let mut retries = Default::default();
    assert_eq!(
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::WithoutHostStart,
            &mut retries,
            AT
        )
        .await,
        None
    );
    let request = f.store().hire_request(&request_key).unwrap().unwrap();
    assert_eq!(
        request.terminal_reply(),
        Some(&HireReply::failed(
            HireStep::D,
            "runner_unsupported",
            Some(agent.clone())
        ))
    );
    let status = deferred_details_status(&f, &agent).await;
    assert_eq!(status["state"], "failed");
    assert_eq!(status["code"], "runner_unsupported");
    assert_eq!(status["retrying"], false);
    assert_eq!(status["text"], "Couldn't start its chat: the program that runs it can't start new chats. Update it, then retire this Fonso and hire it again.");
    assert_eq!(
        sample_runner::resume_deferred(
            f.manager(),
            &checks,
            RunnerReply::Accept,
            &mut retries,
            AT + 1_000
        )
        .await,
        None
    );
    assert!(f.store().runner_head_binding(&agent).unwrap().is_none());
    assert!(f.store().pending_catalog_hires().unwrap().is_empty());
    let (resolution, notices): (String, i64) = f
        .store()
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT resolution, (SELECT count(*) FROM inbox_item WHERE idempotency_key=?2)
             FROM ask_requests WHERE request_id=?1",
                [&ask, &format!("hire-deferred-failure:{ask}")],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(
        resolution, "started",
        "the answered approval stays closed as originally recorded"
    );
    assert_eq!(notices, 1);
}

#[tokio::test]
async fn deferred_catalog_hire_starts_session_persona_when_it_publishes() {
    let (f, route, head, relay) = setup(Scenario::Installed).await;
    let publish = Arc::new(std::sync::atomic::AtomicBool::new(false));
    generation::attach_named_extending(
        &f,
        PACKAGE,
        Some("@cortexkit/persona-session"),
        Arc::clone(&publish),
    )
    .await;
    let ask = approve(&f, &route).await;
    let decision = f.store().active_approved_hire(&ask).unwrap().unwrap();
    crate::dispatch::agent_hire::approval::drive_hire_for_sample(
        f.store(),
        &decision,
        AT + 2,
        || install(&f, &relay, &ask, &head),
    )
    .await;
    let key = decision.request_key();
    let agent = f
        .store()
        .hire_request(&key)
        .unwrap()
        .unwrap()
        .agent_id
        .unwrap();
    assert!(f.store().catalog_hire_waiting_for_persona(&agent).unwrap());
    publish_persona(&f, &publish).await;

    let checks = f.checks("catalog-hire");
    let mut retries = Default::default();
    sample_runner::resume_deferred(
        f.manager(),
        &checks,
        RunnerReply::AcceptWithCatalogPlan,
        &mut retries,
        AT,
    )
    .await;
    let request = f.store().hire_request(&key).unwrap().unwrap();
    assert_eq!(
        request.terminal_reply(),
        Some(&HireReply::Started {
            agent_id: agent.clone()
        })
    );
    assert!(!f.store().catalog_hire_waiting_for_persona(&agent).unwrap());
    assert!(f.store().runner_head_binding(&agent).unwrap().is_some());
    let catalog = f.manager().persona.catalog_consumer().unwrap();
    let choices = prefrontal_base::agent_persona::choices(
        f.store(),
        &catalog.cache,
        &catalog.installed_packages(),
        json!({}),
    )
    .unwrap();
    let choices = choices["choices"].as_array().unwrap();
    assert!(choices
        .iter()
        .any(|row| row["id"] == PACKAGE && row["selectable"] == true));
    assert!(!choices
        .iter()
        .any(|row| row["id"] == "@cortexkit/persona-session"));
    let selection = f
        .manager()
        .agent_set_persona(
            json!({"agent_id":head,"persona":{"package":PACKAGE},"apply":"next_refresh"}),
            Some("operator"),
        )
        .await
        .unwrap();
    assert_eq!(selection["persona"]["package"], PACKAGE);
    assert_eq!(
        f.store()
            .agent_configuration(&head)
            .unwrap()
            .unwrap()
            .persona_id,
        PACKAGE
    );
}

pub(super) async fn deferred_operator_hire(
    model: &str,
) -> (Fixture, String, Arc<std::sync::atomic::AtomicBool>) {
    let (f, _, _, _relay) = setup(Scenario::Already).await;
    let publish = Arc::new(std::sync::atomic::AtomicBool::new(false));
    generation::attach_switchable(&f, Arc::clone(&publish)).await;
    let mut params = hire_cases::params("unready-catalog-app", hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    params["model"]["model"] = json!(model);
    let route = hire_cases::route("ck-desktop", true, false);
    let reply = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "unready-catalog-app",
        &route,
        params,
        RunnerReply::Accept,
    )
    .await;
    let agent = reply["agent_id"]
        .as_str()
        .unwrap_or_else(|| panic!("deferred hire did not reply with its agent: {reply}"))
        .to_owned();
    assert!(f.store().catalog_hire_waiting_for_persona(&agent).unwrap());
    (f, agent, publish)
}

#[tokio::test]
async fn replaced_computer_stops_the_deferred_first_note_of_an_adopted_hire() {
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    publish_persona(&f, &publish).await;
    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    sample_runner::resume_deferred(
        f.manager(),
        &checks,
        RunnerReply::NoteWaitsForModule,
        &mut retries,
        AT,
    )
    .await;
    assert!(f
        .store()
        .runner_head_binding(&agent)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_some());
    let requests = f.store().deferred_catalog_hire_starts().unwrap();
    assert_eq!(requests.len(), 1);
    let key = requests[0].request.request_key.clone();
    f.store()
        .observe_computer_replacement(
            Replacement {
                id: "old-computer".into(),
                by: Some("Studio".into()),
                at_ms: AT + 1,
                state: ReplacementState::Replaced,
            },
            AT + 1,
        )
        .unwrap();
    sample_runner::resume_deferred(
        f.manager(),
        &checks,
        RunnerReply::Accept,
        &mut retries,
        AT + 60_000,
    )
    .await;
    let pending = f.store().deferred_catalog_hire_starts().unwrap();
    assert_eq!(
        pending.len(),
        1,
        "the driver must leave the note untouched until the sweep"
    );
    assert_eq!(pending[0].failed_attempts, requests[0].failed_attempts);
    f.manager
        .sweep_computer_replacement(&prefrontal_core_module::harness_move_clients::registry(
            f.manager(),
        ))
        .await
        .unwrap();
    assert!(f.store().deferred_catalog_hire_starts().unwrap().is_empty());
    assert_eq!(
        f.store()
            .hire_request(&key)
            .unwrap()
            .unwrap()
            .terminal_reply(),
        Some(&HireReply::Started { agent_id: agent })
    );
}

pub(super) async fn publish_persona(f: &Fixture, publish: &std::sync::atomic::AtomicBool) {
    publish.store(true, std::sync::atomic::Ordering::SeqCst);
    f.manager()
        .persona
        .catalog_consumer()
        .unwrap()
        .read_install_target()
        .await
        .unwrap();
    assert!(f
        .manager()
        .persona
        .catalog_consumer()
        .unwrap()
        .installed_packages()
        .persona(PACKAGE)
        .is_some());
}

pub(super) async fn deferred_details_status(f: &Fixture, agent: &str) -> Value {
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "hire-app-desktop",
        ))
        .await;
    let reply = super::app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "deferred-details",
        "agent.details",
        json!({"agentId":agent}),
    )
    .await;
    assert!(reply["result"].is_object(), "{reply}");
    reply["result"]["status"].clone()
}

#[tokio::test]
async fn catalog_hire_fails_when_its_persona_was_removed_reinstalled_or_moved_before_the_start() {
    use prefrontal_core_store::catalog_reconcile::Selections;
    for (incarnation, version) in [
        (None, None),
        (Some("new-incarnation"), Some("1.0.0")),
        (Some("fixture-incarnation"), Some("2.0.0")),
    ] {
        let (f, _, _, relay) = setup(Scenario::Already).await;
        generation::attach_with_default(&f).await;
        *relay.read_at_create.lock().unwrap() = Some(Selections {
            generation: 13,
            locked: incarnation
                .into_iter()
                .map(|inc| (PACKAGE.into(), inc.into()))
                .chain([(DEFAULT_HEAD_PERSONA.into(), "fixture-incarnation".into())])
                .collect(),
            persona_versions: version
                .into_iter()
                .map(|ver| (PACKAGE.into(), ver.into()))
                .chain([(DEFAULT_HEAD_PERSONA.into(), "1.0.0".into())])
                .collect(),
            ..Selections::default()
        });
        let mut params = hire_cases::params("detached-catalog-app", hire_cases::hiree());
        params["persona"] = json!({"package":PACKAGE});
        let route = hire_cases::route("ck-desktop", true, false);
        let run = async || {
            hire_cases::capture(
                &f,
                &mut Samples::new(),
                "detached-catalog-app",
                &route,
                params.clone(),
                RunnerReply::Accept,
            )
            .await
        };
        let reply = run().await;
        let agent = reply["agent_id"]
            .as_str()
            .expect("the failed hire names its agent");
        assert_eq!(
            reply,
            json!({"state":"failed","step":"d","code":"persona_retracted",
                "detail":PERSONA_RETRACTED,"agent_id":agent,
                "causes":[{"code":"hire_chat_not_started","group":"other","values":{"again":"no"}}]})
        );
        assert!(f.store().runner_head_binding(agent).unwrap().is_none());
        assert!(!f.store().agent_hire_in_progress(agent).unwrap());
        assert_eq!(
            deferred_details_status(&f, agent).await,
            persona_retracted_status()
        );
        // The apps can send the same request again. That must not start it either.
        assert_eq!(run().await, reply);
        assert!(f.store().runner_head_binding(agent).unwrap().is_none());
        let notices: i64 = f
            .store()
            .with_board_write_for_test(|c| {
                c.query_row(
                    "SELECT count(*) FROM inbox_item WHERE idempotency_key='hire-notice:detached-catalog-app'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(notices, 0, "the supervisor isn't told of a start");
    }
}

const PERSONA_RETRACTED: &str =
    "Its persona @cortexkit/hire-persona was removed or changed before it could start.";

fn persona_retracted_status() -> Value {
    json!({"state":"failed","code":"persona_retracted","retrying":false,"detail":PERSONA_RETRACTED,
        "text":format!("Couldn't start its chat. {PERSONA_RETRACTED} Retire this Fonso and hire it again."),
        "causes":[{"code":"hire_chat_not_started", "group":"other", "values":{"again":"no"}}]})
}

#[tokio::test]
async fn deferred_catalog_hire_fails_when_its_persona_is_removed_while_it_waits() {
    let (f, agent, _publish) = deferred_operator_hire("claude-opus-4-7").await;
    f.store()
        .reconcile_catalog_selections(
            prefrontal_core_store::catalog_reconcile::Selections {
                generation: 14,
                ..Default::default()
            },
            AT,
        )
        .unwrap();
    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    assert_eq!(
        sample_runner::resume_deferred(f.manager(), &checks, RunnerReply::Accept, &mut retries, AT)
            .await,
        None
    );
    assert!(f.store().runner_head_binding(&agent).unwrap().is_none());
    let request = f
        .store()
        .hire_request("unready-catalog-app")
        .unwrap()
        .unwrap();
    assert!(matches!(
        request.terminal_reply(),
        Some(HireReply::Failed { code, .. }) if code == "persona_retracted"
    ));
    assert_eq!(
        deferred_details_status(&f, &agent).await,
        persona_retracted_status()
    );
}

#[tokio::test]
async fn deferred_catalog_hire_starts_with_the_persona_that_the_person_chose_instead() {
    let (f, agent, _publish) = deferred_operator_hire("claude-opus-4-7").await;
    let batch = f.store().deferred_catalog_hire_starts().unwrap();
    let old = &batch[0];
    assert_eq!(old.request.agent_id.as_deref(), Some(agent.as_str()));
    let _default =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    f.manager()
        .agent_set_persona(json!({"agent_id":agent,"persona":null}), Some("operator"))
        .await
        .unwrap();
    let stale = prefrontal_core_store::hire_request::HireFailure {
        code: "persona_retracted".into(),
        detail: None,
    };
    assert!(f
        .store()
        .record_deferred_catalog_hire_failure(
            &old.request.request_key,
            &agent,
            prefrontal_core_store::hire_request::HireStep::D,
            &stale,
            true,
            Some(&old.package),
            AT,
        )
        .is_err());
    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    assert_eq!(
        sample_runner::resume_deferred_batch(
            f.manager(),
            &checks,
            RunnerReply::Accept,
            &mut retries,
            AT,
            batch
        )
        .await,
        None
    );
    assert!(f.store().runner_head_binding(&agent).unwrap().is_some());
    assert_eq!(
        f.store()
            .agent_configuration(&agent)
            .unwrap()
            .unwrap()
            .persona_id,
        DEFAULT_HEAD_PERSONA
    );
    assert!(deferred_details_status(&f, &agent).await.is_null());
}

async fn setup(scenario: Scenario) -> (Fixture, RouteContext, String, Arc<CatalogRelay>) {
    let f = Fixture::new();
    let default =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let operator = hire_cases::route("ck-desktop", true, false);
    let head = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "fixture-identity",
        &operator,
        hire_cases::params("fixture-identity", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    drop(default);
    let head = head["agent_id"].as_str().unwrap().to_owned();
    let session = f
        .store()
        .runner_head_binding(&head)
        .unwrap()
        .unwrap()
        .native_session;
    let route = RouteContext {
        session,
        classified_project_id: Some(PROJECT.into()),
        route_origin_path: f.root.join("project"),
        provisional: false,
        ..hire_cases::route("opencode2", false, false)
    };
    let relay = set_catalog_relay(&f, scenario);
    (f, route, head, relay)
}

fn set_catalog_relay(f: &Fixture, scenario: Scenario) -> Arc<CatalogRelay> {
    let relay = Arc::new(CatalogRelay {
        relay: f.relay.clone(),
        scenario,
        calls: Default::default(),
        committed: Default::default(),
        read_at_create: Default::default(),
        create_refusal: Default::default(),
        reviewed: Default::default(),
    });
    f.manager().set_identity_relay(relay.clone());
    relay
}

fn proposal_args(package: &str) -> Value {
    let mut args = hire_cases::params("catalog-hire", hire_cases::hiree());
    args.as_object_mut().unwrap().remove("request_key");
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    args["persona"] = json!({"package":package});
    args
}

async fn propose(f: &Fixture, route: &RouteContext, args: &Value) -> Result<Value, ErrorBody> {
    crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        route,
        args,
        AT,
    )
    .await
    .map(|reply| reply.structured.unwrap())
}

fn selections() -> Value {
    wire("create_installed", "request_bytes")["params"]["install"]["selections"].clone()
}

async fn install(f: &Fixture, relay: &CatalogRelay, ask: &str, head: &str) -> HireReply {
    install_using(f, relay, ask, head, RunnerReply::Accept).await
}

async fn install_using(
    f: &Fixture,
    relay: &CatalogRelay,
    ask: &str,
    head: &str,
    reply: RunnerReply,
) -> HireReply {
    let checks = f.checks("catalog-hire");
    let authority = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    run_approved(f.store(), relay, &checks, &authority, |request| {
        sample_runner::finish(f.manager(), request, &checks, Some(head), reply)
    })
    .await
}

fn review_configuration() -> Value {
    use prefrontal_core_module::agent_configuration::test_support::MEDIA_CAPABILITY;
    json!([
        {"kind":"capability","id":MEDIA_CAPABILITY,"checked":false},
        {"kind":"skill","id":generation::REVIEW_SKILL,"delivery":"pinned"},
        {"kind":"flow","id":generation::REVIEW_FLOW,"checked":false},
        {"kind":"flow","id":generation::MANDATORY_FLOW,"checked":true},
    ])
}

fn attach_reviewed_catalog(f: &Fixture, relay: &CatalogRelay) -> Arc<generation::ReviewedCatalog> {
    let catalog = Arc::new(generation::ReviewedCatalog::attach(f));
    *relay.reviewed.lock().unwrap() = Some(catalog.clone());
    catalog
}

pub(super) async fn capture_review_configuration(samples: &mut Samples) {
    let (f, route, head, relay) = setup(Scenario::WithChanges).await;
    let _inventory =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let catalog = attach_reviewed_catalog(&f, &relay);
    assert!(catalog
        .consumer
        .installed_packages()
        .persona(PACKAGE)
        .is_none());
    let mut args = proposal_args(PACKAGE);
    args["configuration"] = review_configuration();
    let proposal = propose(&f, &route, &args).await.unwrap();
    let ask = proposal["requestID"].as_str().unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "persona-desktop",
        ))
        .await;
    let mut card_samples = Samples::new();
    let name = "catalog-card-with-changes";
    let reply = app_reads::capture(
        &mut module,
        desktop,
        &mut card_samples,
        name,
        "ask.get",
        json!({"requestID":ask,"clientFeatures":["hire-change-titles"]}),
    )
    .await;
    let card = &reply["result"];
    let context = card["context"].as_str().unwrap();
    assert!(context.contains("\nPersonas (Agent Coordination):"));
    assert!(context.contains(&format!(
        "\nChanges from the persona's defaults: {}",
        args["configuration"]
    )));
    let changes = &card["hireDecision"]["configuration"];
    let mut expected = review_configuration();
    expected[0]["title"] = json!("Make media");
    expected[1]["title"] = json!("Review skill");
    expected[2]["title"] = json!("Review automation");
    assert_eq!(changes, &expected, "{reply}");
    module.shutdown().await;
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let decision = f.store().active_approved_hire(ask).unwrap().unwrap();
    let prefrontal_core_store::hire_request::HireDecisionAction::Hire { params } = decision.action
    else {
        panic!("expected a hire proposal");
    };
    assert_eq!(decision.proposer, head);
    assert_eq!(params["configuration"], args["configuration"]);
    let mut sample = card_samples.remove(name).unwrap();
    super::persona::normalize_catalog_sample(&mut sample, ask, &route.session, &f.root);
    assert!(samples.insert(name, sample).is_none());
}

#[tokio::test]
async fn catalog_hire_review_changes_survive_restart_and_reach_the_first_plan() {
    let (mut f, route, head, relay) = setup(Scenario::WithChanges).await;
    let _inventory =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let original = attach_reviewed_catalog(&f, &relay);
    let mut args = proposal_args(PACKAGE);
    args["configuration"] = review_configuration();
    let proposal = propose(&f, &route, &args).await.unwrap();
    let ask = proposal["requestID"].as_str().unwrap();
    assert!(original
        .consumer
        .checked_persona(PACKAGE, "1.0.0")
        .is_some());
    drop(original);
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();

    f.manager = Arc::new(ManagerRuntime::new_for_tests(
        f.relay.store.clone(),
        f.root.join("subc.json"),
        f.root.join("store.sqlite"),
        f.root.clone(),
    ));
    approve_project(f.manager(), PROJECT, true);
    let relay = set_catalog_relay(&f, Scenario::WithChanges);
    let catalog = Arc::new(generation::ReviewedCatalog::attach(&f));
    assert!(catalog.consumer.checked_persona(PACKAGE, "1.0.0").is_none());
    let pending = install_using(
        &f,
        &relay,
        ask,
        &head,
        RunnerReply::AcceptWithConfiguredPlan,
    )
    .await;
    assert!(
        matches!(pending, HireReply::Failed { step: HireStep::B, code, agent_id: None, .. }
        if code == "hire_catalog_identity_pending")
    );
    assert!(relay.committed.lock().unwrap().is_none());
    assert!(relay
        .calls
        .lock()
        .unwrap()
        .iter()
        .all(|(op, _)| op != "agent.create"));

    *relay.reviewed.lock().unwrap() = Some(catalog.clone());
    let result = install_using(
        &f,
        &relay,
        ask,
        &head,
        RunnerReply::AcceptWithConfiguredPlan,
    )
    .await;
    let HireReply::Started { agent_id } = result else {
        panic!("{result:?}");
    };
    assert!(catalog.consumer.checked_persona(PACKAGE, "1.0.0").is_some());
    assert_reviewed_configuration(&f, &agent_id);
    let binding = f.store().runner_head_binding(&agent_id).unwrap().unwrap();
    let selection =
        prefrontal_base::fetch_plan::head_selection::HeadSelection::from_plan(&binding.plan)
            .unwrap()
            .expect("the first plan carries the pinned skill");
    assert_eq!(
        selection
            .pinned_skills
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        [generation::REVIEW_SKILL]
    );
}

fn assert_reviewed_configuration(f: &Fixture, agent: &str) {
    use prefrontal_core_module::agent_configuration::test_support::MEDIA_CAPABILITY;
    use prefrontal_core_store::agent_configuration::ConfigurationDelivery::Pinned;
    let configuration = f.store().agent_configuration(agent).unwrap().unwrap();
    assert_eq!(configuration.persona_id, PACKAGE);
    let item = |id| {
        configuration
            .items
            .iter()
            .find(|row| row.item_id == id)
            .unwrap_or_else(|| panic!("missing {id}: {configuration:?}"))
    };
    assert!(!item(MEDIA_CAPABILITY).checked);
    assert!(!item(generation::REVIEW_FLOW).checked);
    assert!(item(generation::MANDATORY_FLOW).checked);
    assert_eq!(item(generation::REVIEW_SKILL).delivery, Some(Pinned));
}

#[tokio::test]
async fn catalog_hire_review_changes_use_the_installed_configuration_refusals() {
    let (f, route, head, relay) = setup(Scenario::WithChanges).await;
    let _inventory =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let mut args = proposal_args(PACKAGE);
    args["configuration"] = review_configuration();
    let missing = propose(&f, &route, &args).await.unwrap_err();
    assert_eq!(missing.code, "hire_catalog_configuration_not_supported");
    assert_eq!(missing.message, "What this persona offers can't be read before it's installed. Propose the hire without changes; its configuration can change after it starts.");

    attach_reviewed_catalog(&f, &relay);
    for (change, code) in [
        (
            json!({"kind":"capability","id":"code.search/v1","checked":true}),
            "hire_catalog_configuration_not_supported",
        ),
        (
            json!({"kind":"flow","id":generation::MANDATORY_FLOW,"checked":false}),
            "item_locked",
        ),
        (
            json!({"kind":"capability","id":"shell.exec/v1","delivery":"pinned"}),
            "delivery_not_allowed",
        ),
        (
            json!({"kind":"capability","id":"shell.exec/v1","served_by":"gone"}),
            "served_by_unknown",
        ),
    ] {
        args["configuration"] = json!([change]);
        assert_eq!(
            propose(&f, &route, &args).await.unwrap_err().code,
            code,
            "{args}"
        );
    }
    assert!(f.store().hire_decision_list(&head).unwrap().is_empty());
}

#[tokio::test]
async fn catalog_hire_review_changes_are_applied_to_the_persons_own_hire() {
    let (f, _, _, relay) = setup(Scenario::WithChanges).await;
    let _inventory =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    attach_reviewed_catalog(&f, &relay);
    let mut params = hire_cases::params("catalog-review-changes", hire_cases::hiree());
    params["persona"] = json!({"package":PACKAGE});
    params["configuration"] = review_configuration();
    let result = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "catalog-review-changes",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(result["state"], "started", "{result}");
    assert_reviewed_configuration(&f, result["agent_id"].as_str().unwrap());
}

pub(super) async fn collect_vectors() -> serde_json::Map<String, Value> {
    let mut samples = Samples::new();
    {
        let (f, _, _, _) = setup(Scenario::WorkspaceHead).await;
        generation::attach(&f).await;
        let mut params = workspace_params("Example Head", WORKSPACE, PACKAGE);
        params["model"] = json!({"provider":"example", "model":"example-model"});
        let reply =
            workspace_capture(&f, &mut samples, "catalog-workspace-head-installed", params).await;
        assert_eq!(reply["state"], "started", "{reply}");
    }
    let (app, _, _, app_relay) = setup(Scenario::Already).await;
    generation::attach(&app).await;
    let mut app_params = hire_cases::params("catalog-app", hire_cases::hiree());
    app_params["persona"] = json!({"package":PACKAGE});
    let app_reply = hire_cases::capture(
        &app,
        &mut samples,
        "catalog-app-already",
        &hire_cases::route("ck-desktop", true, false),
        app_params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(
        app_reply["agent_id"],
        response("create_already")["agent"]["agent_id"],
        "{app_reply}; calls: {:?}",
        app_relay.calls.lock().unwrap()
    );
    let (f, route, head, relay) = setup(Scenario::Installed).await;
    let outside = proposal_args("@example/hire-persona");
    let error = propose(&f, &route, &outside).await.unwrap_err();
    assert_eq!(error.code, "publisher_not_trusted");
    let non_persona = propose(&f, &route, &proposal_args("@cortexkit/not-a-persona"))
        .await
        .unwrap_err();
    assert_eq!(non_persona.code, "kind_not_allowed");
    record(
        &mut samples,
        "catalog-publisher-refused",
        request("hire", outside),
        json!({"error":error}),
    );
    let mut config = proposal_args(PACKAGE);
    config["configuration"] = json!([{"kind":"capability","id":"code.read/v1","checked":false}]);
    assert_eq!(
        propose(&f, &route, &config).await.unwrap_err().code,
        "hire_catalog_configuration_not_supported"
    );
    assert!(f.store().hire_decision_list(&head).unwrap().is_empty());

    let args = proposal_args(PACKAGE);
    let proposal = propose(&f, &route, &args).await.unwrap();
    let ask = proposal["requestID"].as_str().unwrap();
    record(
        &mut samples,
        "catalog-proposal",
        request("hire", args),
        json!({"result":proposal}),
    );
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "persona-desktop",
        ))
        .await;
    let card = app_reads::capture(
        &mut module,
        desktop,
        &mut samples,
        "catalog-card-with-picks",
        "ask.list_pending_for_user",
        json!({}),
    )
    .await;
    let card = &card["result"][0];
    assert_eq!(card["hireDecision"]["picks"], response("prepare")["picks"]);
    assert_eq!(
        card["hireDecision"]["persona"],
        json!({"package":PACKAGE,"version":"1.0.0"})
    );
    assert!(card["context"]
        .as_str()
        .unwrap()
        .contains("\nPersonas (Agent Coordination): Adds @cortexkit/hire-persona"));

    let mut answer = json!({"requestID":ask,"answer":"Approve","answeredAt":AT + 1});
    let missing = app_reads::capture(
        &mut module,
        desktop,
        &mut samples,
        "catalog-approve-picks-required",
        "ask.persist_answer",
        answer.clone(),
    )
    .await;
    assert_eq!(missing["code"], "hire_catalog_pick_required", "{missing}");
    let mut unknown = selections();
    unknown["calendar"][0] = json!("not-on-the-card");
    answer["selections"] = unknown;
    let invalid = app_reads::capture(
        &mut module,
        desktop,
        &mut samples,
        "catalog-approve-pick-invalid",
        "ask.persist_answer",
        answer.clone(),
    )
    .await;
    assert_eq!(invalid["code"], "hire_catalog_pick_invalid", "{invalid}");
    assert!(AskStore::get(f.store(), ask)
        .unwrap()
        .unwrap()
        .answer
        .is_none());
    assert!(f.store().due_hire_decisions(AT + 1).unwrap().is_empty());
    assert!(relay.committed.lock().unwrap().is_none());

    answer["selections"] = selections();
    let approved = app_reads::capture(
        &mut module,
        desktop,
        &mut samples,
        "catalog-approve-with-picks",
        "ask.persist_answer",
        answer.clone(),
    )
    .await;
    assert_eq!(approved["result"]["ok"], true, "{approved}");
    let replay = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "catalog-answer-replay",
        "ask.persist_answer",
        answer.clone(),
    )
    .await;
    assert_eq!(replay["result"]["alreadyAnswered"], true, "{replay}");
    answer["selections"]["digest"] = json!(["room-planning"]);
    let changed = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "catalog-answer-change",
        "ask.persist_answer",
        answer,
    )
    .await;
    assert_eq!(changed["result"]["ok"], false, "{changed}");
    module.shutdown().await;

    let expected = generation::attach(&f).await;
    let decision = f.store().active_approved_hire(ask).unwrap().unwrap();
    crate::dispatch::agent_hire::approval::drive_hire_for_sample(
        f.store(),
        &decision,
        AT + 2,
        || install(&f, &relay, ask, &head),
    )
    .await;
    let request = f
        .store()
        .hire_request(&decision.request_key())
        .unwrap()
        .unwrap();
    let Some(HireReply::Started { agent_id }) = request.terminal_reply() else {
        panic!("expected a started catalog hire: {:?}", request.reply);
    };
    assert_eq!(*agent_id, expected["agent"]["agent_id"]);
    assert_eq!(
        f.store()
            .agent_configuration(agent_id)
            .unwrap()
            .unwrap()
            .persona_id,
        PACKAGE
    );
    // The test runner returns its own plan; hire setup must not advance the pointer.
    assert!(f
        .store()
        .active_persona_revision(&format!("agent:{agent_id}"))
        .unwrap()
        .is_none());
    let calls = relay.calls.lock().unwrap();
    let (method, create) = calls.last().unwrap();
    assert_eq!(method, "agent.create");
    assert_eq!(create["install"]["requested_by"], json!({"agent_id":head}));
    let (_, prepare) = calls
        .iter()
        .rev()
        .find(|(method, _)| method == "catalog.hire_prepare")
        .unwrap();
    let prepared = v2_review(prepare, false, Scenario::Installed);
    assert_eq!(create["install"]["review_id"], prepared["review_id"]);
    assert_eq!(
        create["install"]["review_digest"],
        prepared["review_digest"]
    );
    assert_eq!(
        create["request_key"],
        hire_create_relay_key(&decision.request_key())
    );
    let persisted = f
        .store()
        .agent_identity_relay_intent(create["request_key"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        persisted.outcome.unwrap()["install"]["generation"],
        expected["install"]["generation"]
    );

    drop(calls);
    let mut value = serde_json::to_value(samples).unwrap();
    super::persona::normalize_catalog_sample(&mut value, ask, &route.session, &f.root);
    let mut result = value.as_object_mut().map(std::mem::take).unwrap();
    result.extend(workspace_review_samples().await);
    result
}

async fn approve(f: &Fixture, route: &RouteContext) -> String {
    let proposal = propose(f, route, &proposal_args(PACKAGE)).await.unwrap();
    let ask = proposal["requestID"].as_str().unwrap().to_owned();
    f.store()
        .persist_answer_at_revision_with_selections(
            &ask,
            "Approve",
            AT + 1,
            Some("person"),
            None,
            None,
            &selections(),
        )
        .unwrap();
    ask
}

fn assert_create_refusal_logged(
    f: &Fixture,
    relay: &CatalogRelay,
    role: &str,
    install: bool,
    expected: &Value,
) {
    let calls = relay.calls.lock().unwrap();
    let mut creates = calls.iter().filter(|(op, _)| op == "agent.create");
    let (_, create) = creates.next().expect("hire must reach Entorhinal");
    assert!(creates.next().is_none());
    assert_eq!(create["role"], role);
    assert_eq!(create.get("install").is_some(), install);
    let intent = f
        .store()
        .agent_identity_relay_intent(create["request_key"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(intent.outcome_kind.as_deref(), Some("refusal"));
    assert_eq!(intent.outcome.as_ref(), Some(expected));
}

const CATALOG_ROLE_SHAPE_MESSAGE: &str =
    "The hire with this persona was refused, so no Fonso was hired.";

#[tokio::test]
async fn role_shape_reader_hire_app_projects_refusals() {
    let desktop = hire_cases::route("ck-desktop", true, false);
    for (scenario, role, with_install, catalog) in [
        (Scenario::Installed, "head", false, false),
        (Scenario::AppReview, "hiree", true, true),
        (Scenario::WorkspaceHead, "workspace_head", false, true),
        (
            Scenario::WorkspacePersonReview,
            "workspace_head",
            true,
            true,
        ),
    ] {
        for sample in role_shape_refusals() {
            let (f, relay) = if role == "head" {
                let f = Fixture::new();
                let relay = set_catalog_relay(&f, scenario);
                (f, relay)
            } else {
                let (f, _, _, relay) = setup(scenario).await;
                (f, relay)
            };
            let (params, runner) = match role {
                "head" => (
                    hire_cases::params("role-shape-hire", json!({"project_id": PROJECT})),
                    RunnerReply::Accept,
                ),
                "hiree" => {
                    generation::attach(&f).await;
                    let mut params = hire_cases::params("role-shape-hire", hire_cases::hiree());
                    params["persona"] = json!({"package": PACKAGE});
                    (params, RunnerReply::Accept)
                }
                _ => {
                    let (package, model) = if with_install {
                        generation::attach_uninstalled(&f, Arc::new(AtomicBool::new(false))).await;
                        (
                            WORKSPACE_PACKAGE,
                            json!({"provider":"example", "model":"example-model"}),
                        )
                    } else {
                        generation::attach(&f).await;
                        (
                            PACKAGE,
                            json!({"provider":"anthropic", "model":"claude-opus-5-5"}),
                        )
                    };
                    let mut params = workspace_params("Example Head", WORKSPACE, package);
                    params["model"] = model;
                    (params, RunnerReply::AcceptWithCatalogPlan)
                }
            };
            let expected = sample.body();
            *relay.create_refusal.lock().unwrap() = Some(sample);
            let reply = hire_cases::capture(
                &f,
                &mut Samples::new(),
                "role-shape-reader",
                &desktop,
                params,
                runner,
            )
            .await;
            let (code, detail) = if catalog {
                ("invalid_role_shape", CATALOG_ROLE_SHAPE_MESSAGE)
            } else {
                ("identity_refused", "invalid_role_shape")
            };
            assert_eq!(
                reply,
                json!({"state":"refused", "code":code, "detail":detail})
            );
            assert_create_refusal_logged(&f, &relay, role, with_install, &expected);
        }
    }
}

#[tokio::test]
async fn role_shape_reader_approved_catalog_hire_records_a_terminal_refusal() {
    for sample in role_shape_refusals() {
        let expected = sample.body();
        let (f, route, head, relay) = setup(Scenario::Installed).await;
        let ask = approve(&f, &route).await;
        let decision = f.store().active_approved_hire(&ask).unwrap().unwrap();
        *relay.create_refusal.lock().unwrap() = Some(sample);

        crate::dispatch::agent_hire::approval::drive_hire_for_sample(
            f.store(),
            &decision,
            AT + 2,
            || install(&f, &relay, &ask, &head),
        )
        .await;
        let request = f
            .store()
            .hire_request(&decision.request_key())
            .unwrap()
            .unwrap();
        assert_eq!(
            json!(request.terminal_reply().unwrap()),
            json!({"state":"refused", "code":"invalid_role_shape", "detail":CATALOG_ROLE_SHAPE_MESSAGE})
        );
        assert!(f.store().active_approved_hire(&ask).unwrap().is_none());
        assert_create_refusal_logged(&f, &relay, "hiree", true, &expected);

        let source: String = f.store().with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT source_json FROM inbox_item WHERE delegated_source='hire_outcome' AND target_id=?1",
                [&head], |row| row.get(0),
            )
        }).unwrap();
        let source: Value = serde_json::from_str(&source).unwrap();
        assert_eq!(source["outcome"], "invalid_role_shape");
        assert!(source.get("detail").is_none());
    }
}

#[tokio::test]
async fn catalog_hire_create_refusals_are_final_without_retrying() {
    for code in [
        "kind_not_allowed",
        "agent_id_taken",
        "publisher_not_trusted",
        "review_changed",
        "review_expired",
        "pick_invalid",
        "consumer_refused",
        "invalid_request",
        "request_key_conflict",
    ] {
        let (f, route, head, relay) = setup(Scenario::CreateRefused(code)).await;
        let ask = approve(&f, &route).await;
        let reply = install(&f, &relay, &ask, &head).await;
        assert!(
            matches!(&reply, HireReply::Refused { code: actual, detail: Some(_), .. } if actual == code),
            "{reply:?}"
        );
        assert_eq!(install(&f, &relay, &ask, &head).await, reply);
        let calls = relay.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|(op, _)| op.as_str()).collect::<Vec<_>>(),
            [
                "catalog.hire_prepare",
                "catalog.hire_prepare",
                "catalog.hire_prepare",
                "agent.create"
            ]
        );
        assert!(relay.committed.lock().unwrap().is_none());
        let expected = response("prepare");
        assert!(f
            .store()
            .get_agent_row(expected["agent_id"].as_str().unwrap())
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn catalog_hire_applies_the_refreshed_review_when_the_digest_matches() {
    check_review_refresh(Scenario::Installed, Some("c")).await;
}

#[tokio::test]
async fn catalog_hire_applies_the_refreshed_review_when_only_the_digest_changes() {
    check_review_refresh(Scenario::DigestOnly, Some("d")).await;
}

#[tokio::test]
async fn catalog_hire_refuses_changed_review_content_without_creating_an_agent() {
    check_review_refresh(Scenario::ReviewContentChanged, None).await;
}

async fn check_review_refresh(scenario: Scenario, expected_digest: Option<&str>) {
    let (f, route, head, relay) = setup(scenario).await;
    generation::attach(&f).await;
    let ask = approve(&f, &route).await;
    let reply = install(&f, &relay, &ask, &head).await;
    let calls = relay.calls.lock().unwrap();
    let prepares = calls
        .iter()
        .filter(|(op, _)| op == "catalog.hire_prepare")
        .map(|(_, body)| body)
        .collect::<Vec<_>>();
    assert_eq!(prepares.len(), 3);
    assert!(prepares[0].get("version").is_none());
    assert_eq!(prepares[1]["version"], "1.0.0");
    assert_eq!(prepares[2]["requested_by"], json!({"agent_id":head}));
    assert_ne!(prepares[1]["request_key"], prepares[2]["request_key"]);
    let without_key = |body: &Value| {
        let mut body = body.clone();
        body.as_object_mut().unwrap().remove("request_key");
        body
    };
    assert_eq!(without_key(prepares[1]), without_key(prepares[2]));
    if let Some(digest) = expected_digest {
        assert!(matches!(reply, HireReply::Started { .. }), "{reply:?}");
        let (op, create) = &calls[3];
        assert_eq!(op, "agent.create");
        assert_eq!(create["install"]["review_id"], "<review-refreshed>");
        assert_eq!(create["install"]["review_digest"], digest.repeat(64));
    } else {
        assert_eq!(
            reply,
            HireReply::Refused {
                code: "hire_review_content_changed".into(),
                detail: Some("The persona's install review changed after the person approved it (its packages, sections or choices differ), so no Fonso was hired. Propose the hire again so the person sees the new review.".into()),
                dependency: None,
                private_persona: Default::default(),
                placement_holder: None,
            }
        );
        assert_eq!(calls.len(), 3);
        assert!(relay.committed.lock().unwrap().is_none());
    }
}

#[tokio::test]
async fn catalog_hire_tagged_refusals_and_unknown_codes_are_final() {
    struct Reject(String);

    #[subc_client_rs::async_trait]
    impl IdentityRelay for Reject {
        async fn call(&self, _: &str, _: Value) -> Result<Value, RelayFailure> {
            Err(refusal(&self.0))
        }
    }

    let rows: Vec<Value> = serde_json::from_str(REFUSALS).unwrap();
    let codes = rows
        .into_iter()
        .map(|row| row["case"].as_str().unwrap().to_owned());
    let package = prefrontal_base::agent_hire::persona::Package {
        package: PACKAGE.into(),
        version: None,
    };
    for code in codes.chain(["unknown_future_refusal".to_owned()]) {
        let error = prefrontal_base::agent_hire::catalog::prepare(
            &Reject(code.clone()),
            &package,
            &HirePlacement::Hiree(PROJECT.into()),
            "fixture",
            "agent_fixture",
        )
        .await
        .err()
        .expect("coded refusal should not return a review");
        assert_eq!(error.code, code);
    }
}

#[tokio::test]
async fn catalog_hire_retries_ambiguous_create_with_identical_body_and_key() {
    for fault in [
        None,
        Some("storage_error"),
        Some("plan_stale"),
        Some("consumer_unavailable"),
        Some("store_error"),
        Some("gone"),
    ] {
        let (f, route, head, relay) = setup(Scenario::Retry(fault)).await;
        generation::attach(&f).await;
        let ask = approve(&f, &route).await;
        let first = install(&f, &relay, &ask, &head).await;
        assert!(
            matches!(first, HireReply::Failed { ref code, .. } if code == "hire_catalog_identity_pending"),
            "{first:?}"
        );
        let reply = install(&f, &relay, &ask, &head).await;
        assert!(matches!(reply, HireReply::Started { .. }), "{reply:?}");
        let calls = relay.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|(method, _)| method.as_str())
                .collect::<Vec<_>>(),
            [
                "catalog.hire_prepare",
                "catalog.hire_prepare",
                "catalog.hire_prepare",
                "agent.create",
                "agent.create"
            ]
        );
        assert_eq!(calls[3].1, calls[4].1);
        assert_eq!(
            calls[3].1["install"]["requested_by"],
            json!({"agent_id":head})
        );
        assert_eq!(
            f.relay.create_calls.lock().unwrap()[calls[3].1["request_key"].as_str().unwrap()],
            1
        );
    }
}
