use super::*;

async fn hire(f: &Fixture, name: &'static str, placement: Value) -> String {
    let reply = hire_cases::capture(
        f,
        &mut Samples::new(),
        name,
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params(name, placement),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(reply["state"], "started", "{reply}");
    reply["agent_id"].as_str().unwrap().into()
}

fn workspace_head() -> Value {
    json!({"role":"workspace_head", "workspace_id":WORKSPACE})
}

#[tokio::test]
async fn reporting_tree_hire_sets_the_supervisor() {
    let f = Fixture::new();
    let parent = hire(&f, "parent", workspace_head()).await;
    let mut placement = workspace_head();
    placement["reports_to"] = json!(parent);
    let operator = hire_cases::route("ck-desktop", true, false);
    let params = hire_cases::params("lost-reply", placement);
    let mut samples = Samples::new();
    let first = hire_cases::capture(
        &f,
        &mut samples,
        "lost-reply",
        &operator,
        params.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(first["state"], "failed", "{first}");
    assert_eq!(first["code"], "supervisor_pending");
    assert_eq!(first["step"], "c");
    let report = first["agent_id"].as_str().unwrap();
    assert!(f.store().runner_head_binding(report).unwrap().is_none());
    assert!(
        !f.store()
            .hire_request("lost-reply")
            .unwrap()
            .unwrap()
            .supervisor_linked
    );
    let start_refusal = hire_cases::capture(
        &f,
        &mut samples,
        "start-refused",
        &operator,
        params.clone(),
        RunnerReply::RefuseStart,
    )
    .await;
    assert_eq!(start_refusal["code"], "start_failed");
    assert!(
        f.store()
            .hire_request("lost-reply")
            .unwrap()
            .unwrap()
            .supervisor_linked
    );
    let complete = hire_cases::capture(
        &f,
        &mut samples,
        "start-resumed",
        &operator,
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(complete, json!({"state":"started","agent_id":report}));
    assert_eq!(f.relay.create_calls.lock().unwrap()["hire:lost-reply"], 1);
    let body = json!({"agent_id":report,"supervisor_agent_id":parent,"request_key":"lost-reply"});
    assert_eq!(
        f.relay.supervisor_calls.lock().unwrap().as_slice(),
        [body.clone(), body]
    );
}

#[tokio::test]
async fn reporting_tree_reads_live_heads_not_hirees() {
    let mut samples = capture_reporting_tree().await;
    let mut result = samples["fleet-reporting-tree"]["reply"]["result"].take();
    result["token"] = json!("opaque-view-token");
    let bytes = format!("{}\n", serde_json::to_string(&result).unwrap());
    let output = std::env::var_os("FLEET_REPORTING_TREE_VECTOR_OUTPUT");
    let file = "response.reporting-tree.json";
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/fleet-status-v1");
    if let Some(output) = output {
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join(file), bytes).unwrap();
    } else {
        use sha2::{Digest, Sha256};
        assert_eq!(std::fs::read_to_string(dir.join(file)).unwrap(), bytes);
        let sha = format!("{:x}  {file}", Sha256::digest(bytes.as_bytes()));
        assert!(std::fs::read_to_string(dir.join("SHA256SUMS"))
            .unwrap()
            .lines()
            .any(|line| line == sha));
    }
}

pub(crate) async fn capture_reporting_tree() -> Value {
    let f = Fixture::new();
    let parent = hire(&f, "parent", workspace_head()).await;
    let zulu = hire(&f, "zulu", workspace_head()).await;
    let alpha = hire(&f, "alpha", workspace_head()).await;
    let project = hire(&f, "project", json!({"project_id":PROJECT})).await;
    let worker = hire(&f, "worker", hire_cases::hiree()).await;
    {
        let mut snapshot = f.relay.identity.lock().unwrap();
        snapshot.generation += 1;
        for id in [&zulu, &alpha, &project] {
            let row = snapshot
                .agents
                .iter_mut()
                .find(|row| row.agent_id == *id)
                .unwrap();
            row.supervisor_agent_id = Some(parent.clone());
            row.agent_generation += 1;
        }
        apply(f.store(), &snapshot);
    }
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "tree"),
            )
            .with_principal(callosum()),
        )
        .await;
    let mut samples = Samples::new();
    let refer = json!({"agent_id":parent,"name":"parent"});
    let details = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "reporting-tree",
        "agent.details",
        json!({"agentId":parent}),
    )
    .await;
    assert!(details["result"].get("reports_to").is_none());
    assert_eq!(
        details["result"]["reports"],
        json!([
            {"agent_id":alpha,"name":"alpha"},
            {"agent_id":project,"name":"project"},
            {"agent_id":zulu,"name":"zulu"}
        ])
    );
    let held = f.relay.store.hold_writer_for_test("reporting_tree_test");
    let started = std::time::Instant::now();
    let warm = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        app_reads::capture(
            &mut module,
            phone,
            &mut Samples::new(),
            "writer-held",
            "agent.details",
            json!({"agentId":parent}),
        ),
    )
    .await;
    let elapsed = started.elapsed();
    drop(held);
    assert_eq!(
        warm.expect("agent.details waited for the writer")["result"]["reports"],
        details["result"]["reports"]
    );
    eprintln!("agent.details reporting tree with the writer held: {elapsed:?}");
    for (name, id) in [
        ("workspace-report", &alpha),
        ("project-report", &project),
        ("hiree", &worker),
    ] {
        let details = app_reads::capture(
            &mut module,
            phone,
            &mut samples,
            name,
            "agent.details",
            json!({"agentId":id}),
        )
        .await;
        if id == &worker {
            assert_eq!(details["result"]["supervisorAgentId"], project);
            assert!(details["result"].get("reports").is_none());
            assert!(details["result"].get("reports_to").is_none());
        } else {
            assert_eq!(details["result"]["reports_to"], refer);
            assert_eq!(details["result"]["reports"], json!([]));
        }
    }
    f.manager().fleet_view().refresh_now().await;
    let fleet = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "fleet-reporting-tree",
        "fleet.status",
        json!({}),
    )
    .await;
    let rows = fleet["result"]["agents"].as_array().unwrap();
    for id in [&alpha, &project, &zulu] {
        let row = rows
            .iter()
            .find(|row| row["agentId"] == id.as_str())
            .unwrap();
        assert_eq!(row["reports_to"], refer);
    }
    let row = rows.iter().find(|row| row["agentId"] == worker).unwrap();
    assert_eq!(row["supervisorAgentId"], project);
    assert!(row.get("reports_to").is_none());
    let before = f.manager().fleet_view().snapshot().version();
    f.relay.terminal(&zulu, false);
    let details = app_reads::capture(
        &mut module,
        phone,
        &mut Samples::new(),
        "retired-report",
        "agent.details",
        json!({"agentId":parent}),
    )
    .await;
    assert_eq!(details["result"]["reports"].as_array().unwrap().len(), 2);
    f.relay.terminal(&parent, false);
    let details = app_reads::capture(
        &mut module,
        phone,
        &mut Samples::new(),
        "retired-supervisor",
        "agent.details",
        json!({"agentId":alpha}),
    )
    .await;
    assert!(details["result"].is_object());
    assert!(details["result"].get("reports_to").is_none());
    f.manager().fleet_view().refresh_now().await;
    let delta = f
        .manager()
        .fleet_view()
        .snapshot()
        .changes_since(before)
        .unwrap();
    assert!(
        delta
            .iter()
            .any(|row| row["agentId"] == alpha && row.get("reports_to") == Some(&Value::Null)),
        "{delta:?}"
    );
    module.shutdown().await;
    let mut value = serde_json::to_value(samples).unwrap();
    normalize(&f, &mut value);
    value
}

async fn capture_unavailable_confirmation(samples: &mut Samples) {
    let f = Fixture::new();
    let parent = hire(&f, "parent", workspace_head()).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "tree",
        ))
        .await;
    // This harness has no daemon confirmation handle. The request must not
    // reach the relay when the computer can't prompt for confirmation.
    let refusal = app_reads::capture(
        &mut module,
        desktop,
        samples,
        "confirmation-unavailable",
        "agent.set_supervisor",
        json!({"agent_id":parent,"supervisor_agent_id":null,"request_key":"clear"}),
    )
    .await;
    assert_eq!(
        refusal["code"], "operator_presence_unavailable",
        "{refusal}"
    );
    assert!(f.relay.supervisor_calls.lock().unwrap().is_empty());
    module.shutdown().await;
}

const PUBLISHED: &str = include_str!("../../../../../../test-vectors/entorhinal-agent-supervisor-v1/agent-supervisor-v1/agent-set-supervisor.json");

struct PublishedRelay(Mutex<Vec<String>>);

#[subc_client_rs::async_trait]
impl IdentityRelay for PublishedRelay {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        let key = body["request_key"].as_str().unwrap();
        self.0.lock().unwrap().push(key.to_owned());
        let (bytes, record) = PUBLISHED
            .lines()
            .filter_map(|line| {
                let record = serde_json::from_str::<Value>(line.trim_end_matches(',')).ok()?;
                (record["op"] == op && record["request"]["request_key"] == key).then(|| {
                    (
                        line.split_once("\"request\":")
                            .unwrap()
                            .1
                            .split_once(",\"principal\":")
                            .unwrap()
                            .0,
                        record,
                    )
                })
            })
            .next()
            .unwrap_or_else(|| panic!("operation is not in the published vector: {op} {body}"));
        assert_eq!(serde_json::to_string(&body).unwrap(), bytes);
        let reply = &record["reply"];
        match reply.get("result") {
            Some(result) => Ok(result.clone()),
            None => Err(RelayFailure::Refused(
                serde_json::from_value(reply.clone()).unwrap(),
            )),
        }
    }
}

#[tokio::test]
async fn reporting_tree_app_relays_published_set_clear_and_retire_requests() {
    use subc_client_rs::test_support::{OperatorAnswer, OperatorRefusal};
    let f = Fixture::new();
    let records: Vec<Value> = serde_json::from_str(PUBLISHED).unwrap();
    for (name, id) in [
        ("parent", "agent_1010101010101010"),
        ("report", "agent_2020202020202020"),
    ] {
        f.relay.create(json!({"agent_id":id,"request_key":name,"role":"workspace_head","workspace_id":WORKSPACE,"name":name,"tag":name})).unwrap();
    }
    f.store()
        .seed_board_boot_agent_for_tests("test-operator", "ses_operator", AgentRole::Head)
        .unwrap();
    let relay = Arc::new(PublishedRelay(Mutex::new(Vec::new())));
    f.manager().set_identity_relay(relay.clone());
    let mut module = ModuleHarness::start(
        |handle| {
            assert!(f.handler.inner.confirm_handle.set(handle).is_ok());
            f.handler.clone()
        },
        [
            OperatorAnswer::Refused {
                refusal: OperatorRefusal::Declined,
                reason: "declined".into(),
            },
            OperatorAnswer::Confirmed,
            OperatorAnswer::Confirmed,
            OperatorAnswer::Confirmed,
            OperatorAnswer::Confirmed,
        ],
    )
    .await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "tree",
        ))
        .await;
    let retire = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            15,
            "ck-desktop",
            "ses_operator",
        ))
        .await;
    let spoof = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(14, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:spoof", "tree"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let mut samples = Samples::new();
    let args = records[0]["request"].clone();
    let op = "agent.set_supervisor";
    let reply = app_reads::capture(
        &mut module,
        spoof,
        &mut samples,
        "spoof-refused",
        op,
        args.clone(),
    )
    .await;
    assert_eq!(reply["code"], "caller_not_admitted", "{reply}");
    let mut omitted = args.clone();
    omitted
        .as_object_mut()
        .unwrap()
        .remove("supervisor_agent_id");
    let reply = app_reads::capture(
        &mut module,
        desktop,
        &mut samples,
        "supervisor-field-required",
        op,
        omitted,
    )
    .await;
    assert_eq!(reply["code"], "invalid_params", "{reply}");
    assert_eq!(module.confirm_requests().count(), 0);
    let reply =
        app_reads::capture(&mut module, desktop, &mut samples, "set-declined", op, args).await;
    assert_eq!(reply["code"], "operator_declined", "{reply}");
    assert!(relay.0.lock().unwrap().is_empty());
    for (label, record) in [
        ("set", &records[0]),
        ("cycle", &records[1]),
        ("invalid-supervisor", &records[2]),
        ("clear", &records[4]),
    ] {
        let reply = app_reads::capture(
            &mut module,
            desktop,
            &mut samples,
            label,
            op,
            record["request"].clone(),
        )
        .await;
        assert_eq!(reply, record["reply"], "{label}");
    }
    let reply = app_reads::capture(
        &mut module,
        retire,
        &mut Samples::new(),
        "retire",
        records[3]["op"].as_str().unwrap(),
        records[3]["request"].clone(),
    )
    .await;
    assert_eq!(reply, records[3]["reply"], "retire");
    assert_eq!(module.confirm_requests().count(), 5);
    assert_eq!(
        *relay.0.lock().unwrap(),
        ["set", "cycle", "invalid", "clear", "retire-owner"]
    );
    module.shutdown().await;

    capture_unavailable_confirmation(&mut samples).await;
    check_supervisor_app_vectors(samples);
}

fn check_supervisor_app_vectors(samples: Samples) {
    use sha2::{Digest, Sha256};

    let bytes = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let checksum = format!("{:x}  samples.json\n", Sha256::digest(bytes.as_bytes()));
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-supervisor-app-v1");
    let update =
        std::env::var_os("UPDATE_AGENT_SUPERVISOR_APP_VECTORS").as_deref() == Some("1".as_ref());
    let directory = if update {
        std::env::var_os("AGENT_SUPERVISOR_APP_VECTORS_OUTPUT_DIR")
            .map(PathBuf::from)
            .unwrap_or(directory)
    } else {
        directory
    };
    if update {
        std::fs::create_dir_all(&directory).unwrap();
    }
    for (name, data) in [("samples.json", bytes), ("SHA256SUMS", checksum)] {
        let path = directory.join(name);
        if update {
            std::fs::write(&path, data).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                data,
                "{name} drifted; regenerate with UPDATE_AGENT_SUPERVISOR_APP_VECTORS=1"
            );
        }
    }
}
