use super::*;
use subc_protocol::scope::{ParentState, ScopeAttributes, ScopeKind, ScopeParent, ScopeStamp};
use subc_protocol::Principal;

struct Reader(ScopeStamp);

#[async_trait]
impl prefrontal_core_module::ask_head::AskHeadScopeReader for Reader {
    async fn parent(&self, _: &ScopeParent) -> Result<ScopeStamp, String> {
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn ask_head_agent_phone_vector_pins_verified_worker_and_head_without_residence() {
    const HEAD_AGENT: &str = "agent_head_vector";
    const WORKER_ASK: &str = "ask_head_agent_worker_v1";
    const HEAD_ASK: &str = "ask_head_agent_head_v1";
    let (state, sqlite_path) = state_with_running_broca_task_with_database();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let db = rusqlite::Connection::open(&sqlite_path).unwrap();
    db.execute(
        "INSERT INTO agent(agent_id,name,tag,role,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES (?1,'ALF','alf','assistant',?2,'opencode','{\"server\":\"srv\",\"session\":\"ses_parent\",\"version\":1}',0,'live',1,1)",
        rusqlite::params![HEAD_AGENT, machine.machine_id],
    )
    .unwrap();
    state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
    let head = state
        .store
        .session_scope_for_agent(HEAD_AGENT)
        .unwrap()
        .unwrap();
    assert_eq!(
        state
            .store
            .get_agent_row(HEAD_AGENT)
            .unwrap()
            .map(|row| row.name),
        Some("ALF".into())
    );
    let worker = state
        .store
        .session_scope_for_task(TASK_ID)
        .unwrap()
        .unwrap();
    let owner = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let head_stamp = ScopeStamp::new(
        owner.clone(),
        head.scope_ref.clone(),
        head.scope_epoch,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(Some(HEAD_AGENT.into()))
            .with_delegates(true),
    )
    .with_owner_authorized(true);
    state
        .manager
        .set_ask_head_scope_reader(Arc::new(Reader(head_stamp)));

    let mut worker_route = route(SESSION);
    worker_route.scope = Some(
        ScopeStamp::new(
            owner.clone(),
            worker.scope_ref,
            worker.scope_epoch,
            ScopeKind::Worker,
        )
        .with_parent(Some(ScopeParent::new(
            owner,
            head.scope_ref,
            head.scope_epoch,
        )))
        .with_parent_state(Some(ParentState::Linked))
        .with_owner_authorized(true),
    );
    let worker_stamp = worker_route.scope.as_ref().unwrap();
    let worker_scope_row = state
        .store
        .session_scope_for_ref(&worker_stamp.scope_ref)
        .unwrap()
        .unwrap();
    assert_eq!(worker_scope_row.bound_session.as_deref(), Some(SESSION));
    assert_eq!(
        state
            .manager
            .plain_ask_head_agent(worker_stamp)
            .await
            .as_deref(),
        Some(HEAD_AGENT)
    );
    let mut worker_params = json!({
        "requestID": WORKER_ASK,
        "recipientKind": "user",
        "askerSessionID": SESSION,
        "question": "Which route should the worker take?",
        "urgency": "normal",
        "blocking": false,
        "askedAt": 1_000,
        "__ask_head_agent_id": "forged-agent"
    });
    stamp_plain_ask_head(&mut worker_params, Some(&worker_route), &state).await;
    dispatch::dispatch("ask.record", worker_params, &state.store, None).unwrap();

    let worker_get = dispatch::dispatch(
        "ask.get",
        json!({"requestID": WORKER_ASK}),
        &state.store,
        None,
    )
    .unwrap();
    assert_eq!(worker_get["headAgentId"], HEAD_AGENT);
    assert_eq!(worker_get["askerAgentID"], HEAD_AGENT);
    assert_eq!(worker_get["askerSessionID"], SESSION);

    state
        .store
        .record_entorhinal_head_registration(
            &prefrontal_core_store::entorhinal_head_registration::HeadRegistration {
                agent_id: HEAD_AGENT.into(),
                harness: "opencode".into(),
                native_session: "ses_parent".into(),
                project_root: "/project".into(),
                runner: None,
                residence_epoch: 0,
                attempts: 0,
            },
            1000,
            None,
        )
        .unwrap();
    // The registration retains the exact agent binding after its residence ends.
    // A head's own ask has asker attribution, not worker-placement metadata.
    db.execute(
        "UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1",
        [HEAD_AGENT],
    )
    .unwrap();
    let head_route = RouteContext {
        harness: "opencode".into(),
        ..route("ses_parent")
    };
    let mut head_params = json!({
        "requestID": HEAD_ASK,
        "recipientKind": "user",
        "askerSessionID": "ses_parent",
        "question": "Should I proceed?",
        "urgency": "normal",
        "blocking": false,
        "askedAt": 1_001,
        "__ask_head_agent_id": "forged-agent"
    });
    stamp_plain_ask_head(&mut head_params, Some(&head_route), &state).await;
    dispatch::dispatch("ask.record", head_params, &state.store, None).unwrap();
    let head_get = dispatch::dispatch(
        "ask.get",
        json!({"requestID": HEAD_ASK}),
        &state.store,
        None,
    )
    .unwrap();
    assert!(head_get.get("headAgentId").is_none());
    assert_eq!(head_get["askerAgentID"], HEAD_AGENT);
    let pending_list =
        dispatch::dispatch("ask.list_pending_for_user", json!({}), &state.store, None).unwrap();
    let pending_records = pending_list.as_array().unwrap();
    assert_eq!(pending_records.len(), 2);
    assert!(pending_records.contains(&worker_get));
    assert!(pending_records.contains(&head_get));

    let actual = json!({
        "get": {
            "head_without_residence": head_get,
            "worker": worker_get
        },
        "list_pending_for_user": pending_list,
        "tag": "ask-head-agent-v1"
    });
    let bytes = format!("{}\n", serde_json::to_string_pretty(&actual).unwrap());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/ask-head-agent-v1/records.json");
    if std::env::var_os("UPDATE_ASK_HEAD_AGENT_VECTOR").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &bytes).unwrap();
    }
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes.as_bytes(),
        "served ask projections differ from the pinned vector"
    );
}

#[tokio::test]
async fn ask_autonomy_uses_verified_filing_head_without_borrowing_worker_placement() {
    const HEAD_AGENT: &str = "agent_autonomy_head";
    let (state, sqlite_path) = state_with_running_broca_task_with_database();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    let db = rusqlite::Connection::open(&sqlite_path).unwrap();
    db.execute(
        r#"INSERT INTO agent(agent_id,name,tag,role,workspace_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
           VALUES (?1,'Head','head','workspace_head','ws-autonomy',?2,'opencode','{"server":"srv","session":"ses_parent","version":1}',1,'live',1,1)"#,
        rusqlite::params![HEAD_AGENT, machine.machine_id],
    )
    .unwrap();
    assert!(state.store.get_agent_row(HEAD_AGENT).unwrap().is_some());
    state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
    let head = state
        .store
        .session_scope_for_agent(HEAD_AGENT)
        .unwrap()
        .unwrap();
    assert_eq!(head.native_session(), Some("ses_parent"));
    let owner = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let head_stamp = ScopeStamp::new(
        owner.clone(),
        head.scope_ref,
        head.scope_epoch,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_agent_id(Some(HEAD_AGENT.into()))
            .with_delegates(true),
    )
    .with_owner_authorized(true);
    let worker = state
        .store
        .session_scope_for_task(TASK_ID)
        .unwrap()
        .unwrap();
    let mut worker_route = route(SESSION);
    worker_route.scope = Some(
        ScopeStamp::new(
            owner.clone(),
            worker.scope_ref,
            worker.scope_epoch,
            ScopeKind::Worker,
        )
        .with_parent(Some(ScopeParent::new(
            owner,
            head_stamp.scope_ref.clone(),
            head_stamp.scope_epoch,
        )))
        .with_parent_state(Some(ParentState::Linked))
        .with_owner_authorized(true),
    );
    state
        .manager
        .set_ask_head_scope_reader(Arc::new(Reader(head_stamp.clone())));
    assert_eq!(
        state
            .manager
            .plain_ask_head_agent(worker_route.scope.as_ref().unwrap())
            .await
            .as_deref(),
        Some(HEAD_AGENT)
    );
    let attested = RouteContext {
        harness: "opencode".into(),
        scope: Some(head_stamp),
        ..route("ses_parent")
    };
    assert_filing_autonomy(&state, &sqlite_path, &attested, &worker_route, HEAD_AGENT).await;
}

/// Every head core creates on Model Runner has a session named
/// `alfonso:head:<agent>`. An imported head keeps its old name, which the runner
/// echoes with `alfonso:` in front.
#[tokio::test]
async fn a_head_on_model_runner_is_recognised_under_its_own_session_name() {
    use crate::ask_route_identity::{
        ask_owner_on_route, stamp_plain_ask_head, stamp_supervisor_ask_actor,
    };
    use prefrontal_core_store::FilingHead;
    for (agent, own, echoed) in [
        (
            "agent_created",
            "alfonso:head:agent_created",
            "alfonso:head:agent_created",
        ),
        ("agent_imported", "ses_imported", "alfonso:ses_imported"),
    ] {
        let (state, sqlite_path) = state_with_running_broca_task_with_database();
        let machine = state.store.ensure_local_machine_binding().unwrap();
        rusqlite::Connection::open(&sqlite_path)
            .unwrap()
            .execute(
                r#"INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                   VALUES (?1,'Head','head','head','project-head',?2,'broca',?3,1,'live',1,1)"#,
                rusqlite::params![
                    agent,
                    machine.machine_id,
                    json!({"project_root": "/project", "session": own}).to_string()
                ],
            )
            .unwrap();
        state.store.reconcile_session_scopes(1_000, 60_000).unwrap();
        let row = state.store.session_scope_for_agent(agent).unwrap().unwrap();
        assert_eq!(row.native_session(), Some(own));
        let scope = ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            row.scope_ref,
            row.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(ScopeAttributes::new().with_agent_id(Some(agent.into())))
        .with_owner_authorized(true);
        let head = RouteContext {
            scope: Some(scope),
            ..route(echoed)
        };

        let mut params = json!({"askerSessionID": own});
        assert_eq!(
            stamp_plain_ask_head(&mut params, Some(&head), &state).await,
            FilingHead::Trusted(agent.into()),
            "{own}"
        );
        assert_eq!(params["__ask_routing_head_id"], agent, "{own}");
        let mut params = json!({});
        stamp_supervisor_ask_actor(&mut params, Some(&head), &state).await;
        assert_eq!(params["__ask_supervisor_actor"], agent, "{own}");
        assert_eq!(
            ask_owner_on_route("ask.get", Some(&head), &state)
                .await
                .as_deref(),
            Some(agent),
            "{own}"
        );
    }
}

async fn assert_filing_autonomy(
    state: &Arc<CoreState>,
    sqlite_path: &std::path::Path,
    head: &RouteContext,
    worker: &RouteContext,
    agent: &str,
) {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::SilencePolicyMode;
    use prefrontal_core_store::{
        agent_configuration::{ApplyAgentConfiguration, ConfigurationActor},
        FilingHead,
    };

    let root = sqlite_path.parent().unwrap();
    use prefrontal_base::core_config::applied::{
        fixtures::{publish_project, view},
        install_process_settings, SettingsRefusal,
    };
    let config = state.manager.core_config_files();
    install_process_settings(Arc::clone(config));
    config.publish(view(Some(json!({"autonomy":{"level":1.0}})), None));
    config.bind_project(root, &root.to_string_lossy());
    config.note_project_unavailable(
        &root.to_string_lossy(),
        Some(SettingsRefusal {
            code: "invalid_config".into(),
            reason: "refused project settings".into(),
            at_ms: 1,
        }),
    );
    record_policy_ask(
        state,
        worker,
        root,
        decision("autonomy-project-unread", &worker.session, false),
    )
    .await;
    let waiting = state
        .store
        .get("autonomy-project-unread")
        .unwrap()
        .unwrap()
        .silence_policy
        .unwrap();
    assert_eq!(waiting.mode, SilencePolicyMode::Block);
    assert!(waiting.wait_until.is_none());

    publish_project(config, root, json!({"autonomy":{"level":0.9}}));
    let db = rusqlite::Connection::open(sqlite_path).unwrap();
    let machine = state.store.ensure_local_machine_binding().unwrap();
    db.execute(
        r#"INSERT INTO agent(agent_id,name,tag,role,workspace_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
           VALUES ('other-autonomy','Other','other','workspace_head','ws-other-autonomy',?1,'opencode','{"server":"srv","session":"ses_other_autonomy","version":1}',1,'live',1,1)"#,
        [&machine.machine_id],
    ).unwrap();
    let other = RouteContext {
        harness: "opencode".into(),
        ..route("ses_other_autonomy")
    };
    let save = |level, expected_revision, request_key| {
        state
            .store
            .apply_agent_autonomy(
                ApplyAgentConfiguration {
                    agent_id: agent,
                    persona_id: "swe-head",
                    persona_incarnation: None,
                    expected_revision,
                    updated_at_ms: 2_000,
                    updated_by: ConfigurationActor::Person,
                    request_key,
                    changes: &[],
                },
                level,
                &|| Ok(()),
            )
            .unwrap();
    };
    save(Some(0.0), 0, "zero-autonomy");
    let policy = |id| {
        state
            .store
            .get(id)
            .unwrap()
            .unwrap()
            .silence_policy
            .unwrap()
            .mode
    };
    for (id, route, damage, expected, creator) in [
        (
            "autonomy-head",
            head,
            false,
            SilencePolicyMode::Block,
            FilingHead::Trusted(agent.into()),
        ),
        (
            "autonomy-other-head",
            &other,
            false,
            SilencePolicyMode::Fyi,
            FilingHead::Trusted("other-autonomy".into()),
        ),
        (
            "autonomy-worker",
            worker,
            false,
            SilencePolicyMode::Fyi,
            FilingHead::Inherited,
        ),
        (
            "autonomy-damage",
            worker,
            true,
            SilencePolicyMode::Block,
            FilingHead::Inherited,
        ),
    ] {
        let mut params = decision(id, &route.session, damage);
        params["__ask_filing_head"] = json!(agent);
        record_policy_ask(state, route, root, params).await;
        assert_eq!(state.store.ask_filing_head(id).unwrap(), creator);
        assert_eq!(policy(id), expected, "{id}");
    }
    let mismatched = "autonomy-legacy-mismatched-session";
    let params = decision(mismatched, "ses_not_the_route_session", false);
    record_policy_ask(state, &other, root, params).await;
    assert_eq!(
        state.store.ask_filing_head(mismatched).unwrap(),
        FilingHead::Unavailable
    );
    assert_eq!(policy(mismatched), SilencePolicyMode::Block);

    let mut unverifiable = head.clone();
    unverifiable.scope.as_mut().unwrap().scope_epoch += 1;
    let params = decision("autonomy-unavailable", &head.session, false);
    record_policy_ask(state, &unverifiable, root, params).await;
    assert_eq!(
        state.store.ask_filing_head("autonomy-unavailable").unwrap(),
        FilingHead::Unavailable
    );
    for id in ["autonomy-head", "autonomy-unavailable"] {
        let edited = dispatch::dispatch("ask.update_user_ask", json!({
            "requestID":id, "askerSessionID":head.session,"question":"Should we pick the other reversible route?","at":3_000,
            "__ask_filing_head":"forged"
        }), &state.store, Some(root)).unwrap();
        assert_eq!(edited["status"], "updated", "{edited}");
        assert_eq!(policy(id), SilencePolicyMode::Block);
    }
    let form = "autonomy-unavailable-form";
    let params = json!({
        "requestID":form,"askerSessionID":head.session,"recipientKind":"user",
        "title":"Choose a route","reversibility":1.0,"askedAt":2_500,
        "questions":[{"id":"first","kind":"text","title":"Where?","recommended":"North"}]
    });
    record_policy_ask(state, &unverifiable, root, params).await;
    let answered = dispatch::dispatch("ask.persist_answer", json!({
        "requestID":form,"callerOperatorAuthenticated":true,"expectedRevision":1,"answers":{},"answeredAt":5_000
    }), &state.store, Some(root)).unwrap();
    assert_eq!(answered["ok"], true, "{answered}");
    let follow_up = dispatch::dispatch(
        "ask.update_user_ask",
        json!({
            "requestID":form,"askerSessionID":head.session,"followUp":true,"at":6_000,
            "questions":[{"id":"second","kind":"text","title":"When?","recommended":"Monday"}]
        }),
        &state.store,
        Some(root),
    )
    .unwrap();
    assert_eq!(follow_up["followUp"], true, "{follow_up}");
    assert_eq!(policy(form), SilencePolicyMode::Block);

    save(None, 1, "clear-autonomy");
    assert_eq!(policy("autonomy-head"), SilencePolicyMode::Block);
    let params = decision("autonomy-cleared", &head.session, false);
    record_policy_ask(state, head, root, params).await;
    assert_eq!(policy("autonomy-cleared"), SilencePolicyMode::Fyi);

    save(Some(0.372), 2, "custom-autonomy");
    let params = decision("autonomy-custom", &head.session, false);
    record_policy_ask(state, head, root, params).await;
    let custom = state
        .store
        .get("autonomy-custom")
        .unwrap()
        .unwrap()
        .silence_policy
        .unwrap();
    assert_eq!(custom.mode, SilencePolicyMode::VetoWindow);
    assert_eq!(custom.effective_autonomy, 0.372);

    save(Some(1.0), 3, "maximum-autonomy");
    let params = decision("autonomy-material-damage", &head.session, true);
    record_policy_ask(state, head, root, params).await;
    assert_eq!(policy("autonomy-material-damage"), SilencePolicyMode::Block);

    db.execute_batch("PRAGMA ignore_check_constraints=ON")
        .unwrap();
    db.execute(
        "UPDATE agent_configuration SET autonomy_level=2.0 WHERE agent_id=?1",
        [agent],
    )
    .unwrap();
    let params = decision("autonomy-corrupt", &head.session, false);
    record_policy_ask(state, head, root, params).await;
    assert_eq!(policy("autonomy-corrupt"), SilencePolicyMode::Block);
}

async fn record_policy_ask(
    state: &CoreState,
    route: &RouteContext,
    root: &std::path::Path,
    mut params: Value,
) {
    let filing = stamp_plain_ask_head(&mut params, Some(route), state).await;
    let settings =
        crate::managed_settings::ask_settings(state, "ask.record", &params, Some(root)).await;
    crate::management_request::store::call(
        crate::operations::Op::AskRecord,
        params,
        &state.store,
        crate::management_request::store::StoreContext {
            route_project_root: Some(root),
            ask: Some(dispatch::ask::AskDispatchContext {
                filing_head: Some(&filing),
                settings: settings.as_ref(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .unwrap();
}

fn decision(id: &str, session: &str, damage: bool) -> Value {
    json!({
        "requestID":id, "askerSessionID":session, "recipientKind":"user",
        "question":"Which route should we take?", "whyItMatters":"Both routes must be reviewed.",
        "scope":"The test fixture", "reversibility":1.0, "materialDamage":damage,
        "options":[{"label":"First"},{"label":"Second"}], "defaultDecision":"First", "askedAt":2_500
    })
}
