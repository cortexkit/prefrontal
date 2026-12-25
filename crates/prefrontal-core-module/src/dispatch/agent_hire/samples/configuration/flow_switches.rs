use super::*;
use cortexkit_store_types::StorageBackend;
use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};
use prefrontal_core_store::agent_registry::{
    AgentResidence, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::catalog_flow::{Answer, FlowSelection, State};
use prefrontal_core_store::catalog_reconcile::Selections;
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

pub(super) async fn capture(
    fixture: &Fixture,
    module: &mut ModuleHarness,
    route: RouteHandle,
    samples: &mut Samples,
    name: &'static str,
    params: Value,
) -> Value {
    let reply = app_reads::capture(module, route, samples, name, READ, params.clone()).await;
    assert_flow_switches(fixture, samples, name, &params, &reply["result"]).await;
    reply
}

async fn assert_flow_switches(
    fixture: &Fixture,
    samples: &mut Samples,
    name: &str,
    params: &Value,
    result: &Value,
) {
    let rows = |group: &Value| group.as_array().cloned().unwrap_or_default();
    let listed = rows(&result["flows"]);
    let other = rows(&result["other"]["flows"]);
    if listed.is_empty() && other.is_empty() {
        return;
    }

    // Probe a copy so toggles cannot change the saved state or revisions of later samples.
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_store(
        |descriptor| {
            if params.get("agentId").is_none() {
                return prefrontal_core_store::open_migrated_for_tests(descriptor);
            }
            let StorageBackend::Sqlite { path, .. } = &descriptor.backend else {
                panic!("expected a SQLite fixture");
            };
            let conn = rusqlite::Connection::open_with_flags(
                fixture.root.join("store.sqlite"),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            conn.execute("VACUUM INTO ?1", [path]).unwrap();
            prefrontal_core_store::open_cut_migrated_for_tests(descriptor)
        },
        |manager| manager.persona = fixture.manager.persona.clone(),
    );
    let store = handler.state().unwrap().store.clone();
    let persona = result["persona"]["id"].as_str().unwrap();
    let agent = params["agentId"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| preview_agent(&store, persona));
    let mut revision = store
        .agent_configuration(&agent)
        .unwrap()
        .map_or(0, |row| row.revision);
    if let Some(recorded_revision) = result["revision"].as_i64() {
        assert_eq!(revision, recorded_revision, "{name}");
    }
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "config-toggle-probe",
        ))
        .await;

    for (extra, row) in listed
        .iter()
        .map(|row| (false, row))
        .chain(other.iter().map(|row| (true, row)))
    {
        let package = row["package"].as_str().unwrap();
        let checked = row["checked"].as_bool().unwrap();
        let change = json!([{"kind":"flow", "id":package, "checked":!checked}]);
        let key = format!("probe-toggle-{package}");
        let mut unrecorded = Samples::new();
        // The one refused turn-on is kept as the recorded `flow_unavailable` example.
        let unavailable = name == "catalog_persona_checked_served" && package == "board-tidy";
        let (recorder, sample) = if unavailable {
            (&mut *samples, "flow_unavailable")
        } else {
            (&mut unrecorded, "probe")
        };
        let call = app_reads::capture(
            &mut module,
            route,
            recorder,
            sample,
            CONFIGURE,
            patch(&agent, revision, &key, change),
        );
        let reply = if extra && !checked && row.get("template_id").is_some() {
            settle_catalog_toggle(call, &store, &agent, package, persona).await
        } else {
            call.await
        };
        let applied = reply.get("result").is_some();
        assert_eq!(
            row["can_turn_on"],
            !checked && applied,
            "{name}/{package}: {reply}"
        );
        assert_eq!(
            row["can_turn_off"],
            checked && applied,
            "{name}/{package}: {reply}"
        );
        if unavailable {
            assert_eq!(reply["code"], "flow_unavailable", "{reply}");
            // The preview agent's id is random; record the set's synthetic id so
            // the sample bytes stay stable between runs.
            let recorded = samples.get_mut("flow_unavailable").unwrap();
            let text = recorded.to_string().replace(&agent, "agent_00000002");
            *recorded = serde_json::from_str(&text).unwrap();
        }
        if applied {
            revision = reply["result"]["revision"].as_i64().unwrap();
        }
    }

    module.shutdown().await;
    drop(store);
    drop(handler);
    std::fs::remove_dir_all(root).unwrap();
}

fn preview_agent(store: &AlfonsoCoreStore, persona: &str) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Configuration preview".into(),
            tag: "configuration-preview".into(),
            role: AgentRole::Head,
            project_id: Some("project-configuration-preview".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json:
                    json!({"server":"preview-server", "session":"ses_preview", "version":1})
                        .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: AT,
        })
        .unwrap()
        .agent_id;
    if persona.starts_with('@') {
        store
            .apply_agent_configuration(ApplyAgentConfiguration {
                agent_id: &agent,
                persona_id: persona,
                persona_incarnation: Some("fixture-incarnation"),
                expected_revision: 0,
                updated_at_ms: AT,
                updated_by: ConfigurationActor::Person,
                request_key: "preview-persona",
                changes: &[],
            })
            .unwrap();
    } else {
        assert_eq!(persona, "swe-head");
    }
    agent
}

async fn settle_catalog_toggle(
    call: impl std::future::Future<Output = Value>,
    store: &AlfonsoCoreStore,
    agent: &str,
    package: &str,
    persona: &str,
) -> Value {
    tokio::pin!(call);
    loop {
        tokio::select! {
            reply = &mut call => return reply,
            () = tokio::time::sleep(std::time::Duration::from_millis(1)) => {},
        }
        if store.catalog_flow_change_pending(agent, package).unwrap() {
            break;
        }
    }
    database_reports_catalog_ready(store, agent, persona);
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    let send = store
        .claim_catalog_flow(
            &FlowSelection {
                agent,
                inputs: &inputs,
                projection: store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: persona,
            },
            &BTreeMap::new(),
        )
        .unwrap()
        .expect("pending flow must be claimable");
    assert_eq!(send.package, package);
    assert!(send.ensure);
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::Ensured, None, None), AT)
        .unwrap());
    call.await
}

fn database_reports_catalog_ready(store: &AlfonsoCoreStore, agent: &str, persona: &str) {
    store
        .record_entorhinal_residence_with_move_state(
            &EntorhinalResidence {
                agent_id: agent.into(),
                status: "held_here".into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: AT,
            },
            Some(false),
        )
        .unwrap();
    store
        .reconcile_catalog_selections(
            Selections {
                locked: [(persona.to_owned(), "fixture-incarnation".to_owned())].into(),
                ..Default::default()
            },
            AT,
        )
        .unwrap();
}
