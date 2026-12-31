use super::*;
use base64::Engine as _;
use prefrontal_base::agent_hire::run_approved;
use prefrontal_base::agent_registry_ops::ApprovedHire;
use prefrontal_core_store::local_persona::digest;

mod dependencies;
mod selectors;

const PROMPT: &str = "## Triage\n\nUse the private-marker method.\n";
const SUMMARY: &str = "Triage recurring reports";

#[test]
fn legacy_hire_refusal_wire_omits_additive_fields() {
    let wire = r#"{"state":"refused","code":"proposal_not_open","detail":"This proposal is no longer open."}"#;
    let reply: HireReply = serde_json::from_str(wire).unwrap();
    assert_eq!(serde_json::to_string(&reply).unwrap(), wire);
}

#[tokio::test]
async fn workspace_head_hire_supports_all_available_persona_kinds() {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, default_persona_pin, package_pin,
    };
    let f = Fixture::new();
    let catalog = catalog_fixture(f.manager(), &f.root);
    catalog.publish(3, &[default_persona_pin(&f.root)]).await;
    let operator = hire_cases::route("ck-desktop", true, false);
    let run_hire = |name, persona| {
        let mut input = hire_cases::params(
            name,
            json!({"role":"workspace_head", "workspace_id":WORKSPACE}),
        );
        input["persona"] = persona;
        let fixture = &f;
        let route = &operator;
        async move {
            let reply = hire_cases::capture(
                fixture,
                &mut Samples::new(),
                name,
                route,
                input,
                RunnerReply::AcceptWithCatalogPlan,
            )
            .await;
            assert_eq!(reply["state"], "started", "{name}: {reply}");
            let id = reply["agent_id"].as_str().unwrap().to_owned();
            let agent = fixture.store().get_agent_row(&id).unwrap().unwrap();
            assert_eq!(
                agent.role,
                prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead
            );
            assert_eq!(agent.workspace_id.as_deref(), Some(WORKSPACE));
            assert!(agent.project_id.is_none());
            assert!(fixture.store().runner_head_binding(&id).unwrap().is_some());
            id
        }
    };
    let builtin = run_hire("builtin-head", json!("swe-head")).await;
    assert!(f.store().agent_local_persona(&builtin).unwrap().is_none());
    let composed = run_hire(
        "composed-head",
        json!({"compose":{
             "name":"triage", "title":"Issue Triage", "summary":SUMMARY,
             "extends":"swe-head", "prompt":PROMPT,
        }}),
    )
    .await;
    let pin = f.store().agent_local_persona(&composed).unwrap().unwrap();
    let package = pin.checked_package().unwrap();
    assert_eq!(package.prompt, PROMPT);
    let local = run_hire(
        "local-head",
        json!({"package":package.name,"version":pin.digest}),
    )
    .await;
    assert_eq!(
        f.store()
            .agent_local_persona(&local)
            .unwrap()
            .unwrap()
            .digest,
        pin.digest
    );
    assert_ne!(local, composed);
    assert_eq!(
        f.store()
            .get_agent_row(&local)
            .unwrap()
            .unwrap()
            .persona_ref
            .as_deref(),
        Some(DEFAULT_HEAD_PERSONA)
    );

    let session = f
        .store()
        .runner_head_binding(&builtin)
        .unwrap()
        .unwrap()
        .native_session;
    let route = RouteContext {
        session,
        ..hire_cases::route("opencode2", false, false)
    };
    let state = f.handler.state().unwrap();
    let mut args = hire_cases::params(
        "nested-head",
        // Its own workspace and id are what a proposer leaves out.
        json!({"role":"workspace_head"}),
    );
    args.as_object_mut().unwrap().remove("request_key");
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    let mut other = args.clone();
    other["placement"]["reports_to"] = json!(composed);
    let refusal = crate::runner_head_tool_runtime::hire_tool::execute(&state, &route, &other, AT)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "placement_not_allowed");
    let proposed = crate::runner_head_tool_runtime::hire_tool::execute(&state, &route, &args, AT)
        .await
        .unwrap()
        .structured
        .unwrap();
    assert_eq!(proposed["ok"], true);
    let ask = proposed["requestID"].as_str().unwrap();
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let approval = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    let checks = f.checks("nested-head");
    let result = run_approved(f.store(), f.relay.as_ref(), &checks, &approval, |request| {
        sample_runner::finish(
            f.manager(),
            request,
            &checks,
            Some(&builtin),
            RunnerReply::Accept,
        )
    })
    .await;
    let HireReply::Started { agent_id } = result else {
        panic!("expected a started hire: {result:?}");
    };
    assert_eq!(
        f.store()
            .agent_hire_metadata(&agent_id)
            .unwrap()
            .supervisor_agent_id
            .as_deref(),
        Some(builtin.as_str())
    );
    assert_eq!(
        f.relay.supervisor_calls.lock().unwrap().as_slice(),
        [
            json!({"agent_id":agent_id,"supervisor_agent_id":builtin,"request_key":format!("hire-ask:{ask}")})
        ]
    );
    let rows = f.store().hire_decision_list(&builtin).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["agent_id"], agent_id);
    assert_eq!(rows[0]["supervisor_agent_id"], builtin);

    args["name"] = json!("Another nested head");
    args["tag"] = json!("another-nested-head");
    let proposed = crate::runner_head_tool_runtime::hire_tool::execute(&state, &route, &args, AT)
        .await
        .unwrap()
        .structured
        .unwrap();
    let ask = proposed["requestID"].as_str().unwrap();
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let approval = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    let newer = package_pin(
        &f.root,
        json!({
            "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":"2.0.0", "kind":"persona",
            "summary":"A newer catalog persona fixture.", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[]}
        }),
        None,
        "New test persona.",
        true,
    );
    catalog.publish(4, &[newer]).await;
    let calls = f.relay.create_calls.lock().unwrap().clone();
    let reply = run_approved(f.store(), f.relay.as_ref(), &checks, &approval, |_| async {
        panic!("a different installed version must not reach runner start")
    })
    .await;
    assert!(matches!(reply, HireReply::Refused { code, .. } if code == "hire_persona_changed"));
    assert_eq!(*f.relay.create_calls.lock().unwrap(), calls);
}

#[tokio::test]
async fn hire_persona_samples_match_real_handlers() {
    let f = Fixture::new();
    let _inventory =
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
    let head = head["agent_id"].as_str().unwrap();
    let session = f
        .store()
        .runner_head_binding(head)
        .unwrap()
        .unwrap()
        .native_session;
    let route = RouteContext {
        session: session.clone(),
        classified_project_id: Some(PROJECT.into()),
        route_origin_path: f.root.join("project"),
        provisional: false,
        ..hire_cases::route("opencode2", false, false)
    };
    let state = f.handler.state().unwrap();
    let mut args = hire_cases::params("persona-hire", hire_cases::hiree());
    args.as_object_mut().unwrap().remove("request_key");
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    args["configuration"] = json!([{"kind":"capability","id":"code.read/v1","checked":false}]);
    args["persona"] = json!({"compose":{
        "name":"triage", "title":"Issue Triage", "summary":SUMMARY,
        "extends":DEFAULT_HEAD_PERSONA, "prompt":PROMPT,
        "capabilities":[{"capability":"code.read/v1","need":"recommended","delivery":"direct"}]
    }});
    let mut samples = Samples::new();
    let mut invalid = args.clone();
    invalid["persona"]["compose"]["capabilities"][0]["need"] = json!("unsupported");
    let refusal = crate::runner_head_tool_runtime::hire_tool::execute(&state, &route, &invalid, AT)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "hire_compose_refused");
    record(
        &mut samples,
        "refused-compose",
        request("hire", invalid),
        json!({"error":refusal}),
    );

    assert!(f.store().hire_decision_list(head).unwrap().is_empty());

    let proposal = crate::runner_head_tool_runtime::hire_tool::execute(&state, &route, &args, AT)
        .await
        .unwrap()
        .structured
        .unwrap();
    record(
        &mut samples,
        "compose-proposal",
        request("hire", args.clone()),
        json!({"result":proposal}),
    );
    let ask = proposal["requestID"].as_str().unwrap();
    let pointers = f.store().ask_artifact_pointers(ask).unwrap();
    assert_eq!(pointers.len(), 1);
    let artifact = &pointers[0].artifact_id;
    assert!(f.store().private_personas().unwrap().is_empty());

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "persona-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:sample", "persona-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    for (name, app) in [
        ("desktop-pending-compose", desktop),
        ("phone-pending-compose", phone),
    ] {
        let pending = app_reads::capture(
            &mut module,
            app,
            &mut samples,
            name,
            "ask.list_pending_for_user",
            json!({}),
        )
        .await;
        let rows = pending["result"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "a refused compose must not file an ask");
        let card = &rows[0];
        assert_eq!(card["hireDecision"]["configuration"], args["configuration"]);
        assert_eq!(card["hireDecision"]["persona"], args["persona"]);
        assert!(card.to_string().contains(artifact));
    }
    let attachment = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "read-persona-markdown",
        "ask.attachment_content",
        json!({"requestID":ask,"artifactID":artifact}),
    )
    .await;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(
            attachment["result"]["contentB64"]
                .as_str()
                .unwrap_or_else(|| panic!("expected attachment bytes: {attachment}")),
        )
        .unwrap();
    assert_eq!(bytes, PROMPT.as_bytes());
    let attachment_sha256 = f
        .store()
        .artifact_blob_sha256(attachment["result"]["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(attachment_sha256, digest(&bytes));
    module.shutdown().await;

    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let approval = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    let checks = f.checks("compose-approved");
    let reply = run_approved(f.store(), f.relay.as_ref(), &checks, &approval, |request| {
        sample_runner::finish(
            f.manager(),
            request,
            &checks,
            Some(head),
            RunnerReply::Accept,
        )
    })
    .await;
    let HireReply::Started { agent_id } = reply else {
        panic!("expected a started hire: {reply:?}");
    };
    let saved = f.store().agent_local_persona(&agent_id).unwrap().unwrap();
    let package = saved.checked_package().unwrap();
    assert_eq!(digest(package.prompt.as_bytes()), attachment_sha256);
    let configuration = f.store().agent_configuration(&agent_id).unwrap().unwrap();
    assert_eq!(configuration.persona_id, "local:persona-triage");
    assert_eq!(configuration.persona_incarnation, None);
    assert!(configuration
        .items
        .iter()
        .any(|item| item.item_id == "code.read/v1" && !item.checked));
    assert!(f
        .store()
        .active_persona_revision(&format!("agent:{agent_id}"))
        .unwrap()
        .is_some());
    let query = |query| {
        crate::knowhow_search_runtime::local_persona::search(
            f.store(),
            Some(head),
            &json!({"query":query}),
        )
        .unwrap()
    };
    assert!(query("triage").contains(SUMMARY));
    assert!(!query("triage").contains("private-marker"));
    assert!(query("private-marker").is_empty());

    super::title_cards::collect_samples(&f, head, &mut samples).await;
    let mut sample_json = serde_json::to_value(samples).unwrap();
    super::normalize_sample_folders(
        &mut sample_json,
        &f.root,
        "/work/hire-persona",
        &["project"],
    );
    normalize(
        &mut sample_json,
        &[
            (ask, "ask-persona-sample"),
            (artifact, "art_0000000000000101"),
            (&session, "ses_persona_sample"),
        ],
    );
    sample_json
        .as_object_mut()
        .unwrap()
        .extend(super::catalog::collect_vectors().await);
    sample_json.as_object_mut().unwrap().extend(
        selectors::collect_vectors()
            .await
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value)),
    );
    save_vectors(sample_json);
}

pub(super) fn normalize_catalog_sample(value: &mut Value, ask: &str, session: &str, root: &Path) {
    super::normalize_sample_folders(value, root, "/work/hire-persona", &["project"]);
    normalize(
        value,
        &[
            (ask, "ask-catalog-hire-sample"),
            (session, "ses_catalog_hire_sample"),
        ],
    );
}

fn normalize(value: &mut Value, replacements: &[(&str, &str)]) {
    match value {
        Value::String(value) => {
            for (from, to) in replacements {
                *value = value.replace(*from, to);
            }
        }
        Value::Array(values) => values.iter_mut().for_each(|v| normalize(v, replacements)),
        Value::Object(fields) => {
            // Each scratch store opens its change feed under a fresh incarnation.
            if let Some(incarnation) = fields
                .get_mut("asOf")
                .and_then(|as_of| as_of.get_mut("incarnation"))
            {
                *incarnation = json!("00000000000000000000000000000001");
            }
            fields.values_mut().for_each(|v| normalize(v, replacements));
        }
        _ => (),
    }
}

fn vector_directory() -> (PathBuf, bool) {
    let update = std::env::var_os("UPDATE_HIRE_PERSONA_VECTORS").as_deref() == Some("1".as_ref());
    let output = update
        .then(|| std::env::var_os("HIRE_PERSONA_VECTORS_OUTPUT_DIR"))
        .flatten();
    let directory = output.map(PathBuf::from).unwrap_or_else(|| {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/hire-persona-v1")
    });
    if update {
        std::fs::create_dir_all(&directory).unwrap();
    }
    (directory, update)
}

fn save_vectors(value: Value) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
    let checksum = format!("{}  samples.json\n", digest(bytes.as_bytes()));
    let (directory, update) = vector_directory();
    for (name, data) in [("samples.json", bytes), ("SHA256SUMS", checksum)] {
        let path = directory.join(name);
        if update {
            std::fs::write(&path, data).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                data,
                "{name} drift"
            );
        }
    }
}
