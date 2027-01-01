use super::*;
use prefrontal_base::persona::{
    catalog::loader::DEFAULT_HEAD_PERSONA, revision::PreparedSourceRevision,
};
use prefrontal_core_module::persona_selection_test_support::{
    activate_revision, catalog_fixture, package_pin,
};
use prefrontal_core_module::runner_head_refresh::{RefreshAction, RefreshOutcome};
use prefrontal_core_store::catalog_plan::{Guard, Signature};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::{
    Acknowledgement, Baseline, JournalEntry, Outcome, Policy, PreparedPlan, RefreshRequest,
};

const AGENT: &str = "agent_cccccccc";
const OTHER: &str = "@example/persona-notes";
const BASE: &str = "@cortexkit/persona-base";
const LOCAL: &str = "local:persona-local-notes";
const NOW: i64 = 1_700_000_100_000;

fn accepted_plan(
    store: &AlfonsoCoreStore,
    revision: &PreparedSourceRevision,
    selected: &str,
    requested_at_ms: i64,
) -> i64 {
    let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
    let state = store.typed_runner_head_for(&binding).unwrap().unwrap();
    let plan = PreparedPlan::new(
        &format!("plan-{requested_at_ms}"),
        &json!({"model":{"provider":"example","model":"small"},"items":[],"fixture":requested_at_ms}),
    )
    .unwrap();
    let guard = Guard {
        inputs: store.catalog_plan_inputs(AGENT).unwrap(),
        projection: Some(store.catalog_projection_version()),
        persona: Some(prefrontal_core_store::PersonaRevisionWrite {
            role: revision.payload.role.clone(),
            source_revision_hash: revision.source_revision_hash.clone(),
            payload_json: revision.payload.canonical_json(),
            template_bundle_json: revision.template_bundle_json(),
            created_at: requested_at_ms,
        }),
        signature: Signature {
            persona: selected.into(),
            ..Signature::default()
        },
    };
    let generation = store
        .reserve_rechecked_runner_head_refresh(
            &binding,
            &state,
            &state.state,
            &plan,
            JournalEntry {
                policy: Some(Policy::OnPrefixRebuild),
                request: Some(RefreshRequest::default()),
                requested_at_ms: Some(requested_at_ms),
                ..JournalEntry::default()
            },
            None,
            requested_at_ms,
            Some(&guard),
        )
        .unwrap()
        .unwrap();
    assert!(store
        .acknowledge_typed_runner_head_refresh(
            &binding,
            generation,
            Acknowledgement {
                outcome: Outcome::Accepted,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: Some(&plan),
                head_change: None,
            },
            requested_at_ms + 1,
        )
        .unwrap());
    generation
}

async fn expect_now_refresh(manager: &ManagerRuntime, pending: bool) {
    let reply = manager
        .agent_set_persona_using(
            json!({"agent_id":AGENT,"persona":OTHER,"apply":"now"}),
            Some("operator:test"),
            |id, policy| async move {
                assert!(
                    pending,
                    "an already applied persona should not cause a refresh"
                );
                assert_eq!(id, AGENT);
                assert_eq!(policy, Some(Policy::Immediately));
                Ok(RefreshOutcome {
                    status: Value::Null,
                    owner_notice: None,
                    action: RefreshAction::Sent,
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(reply["plan_sent"], pending);
}

fn observe_application(store: &AlfonsoCoreStore, generation: i64, accepted: i64) {
    let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
    let state = store
        .typed_runner_head_for(&binding)
        .unwrap()
        .unwrap()
        .state;
    let mut next = state.clone();
    next.details.baseline = Some(Baseline {
        applied_generation: generation,
        accepted_generation: Some(accepted),
        pending: None,
        pending_failure: None,
        extensions: Default::default(),
    });
    assert!(store
        .record_typed_runner_head_state(&binding, &state, &next, None, NOW + 80)
        .unwrap());
}

async fn choose(module: &mut ModuleHarness, desktop: RouteHandle, persona: Value) {
    let reply = request_op(
        module,
        desktop,
        "agent.set_persona",
        json!({"agent_id":AGENT,"persona":persona}),
    )
    .await;
    assert!(reply["result"].is_object(), "{reply}");
}

fn assert_personas(reply: &Value, current: &str, waiting: Option<(&str, Option<i64>)>) {
    let result = &reply["result"];
    assert_eq!(result["persona"]["id"], current, "{reply}");
    if let Some((id, since)) = waiting {
        assert_eq!(result["persona_pending"]["id"], id, "{reply}");
        assert_eq!(
            result["persona_pending"].get("since_ms"),
            since.map(|value| json!(value)).as_ref(),
            "{reply}"
        );
    } else {
        assert!(result.get("persona_pending").is_none(), "{reply}");
    }
}

fn generations(store: &AlfonsoCoreStore) -> Vec<i64> {
    store.with_board_write_for_test(|c| {
        c.prepare("SELECT generation FROM runner_head_plan_persona WHERE agent_id=?1 ORDER BY generation")?
            .query_map([AGENT], |r| r.get(0))?
            .collect()
    }).unwrap()
}

pub(super) async fn record(vectors: &mut BTreeMap<String, Value>) {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_manager(|manager| {
        manager.set_work_view_clock_for_tests(NOW);
    });
    let state = handler.state().unwrap();
    let store = &state.store;
    let catalog = catalog_fixture(&state.manager, &root);
    let pin = |name, title, version| {
        package_pin(
            &root,
            json!({
                "schema":"ck-package/v1", "name":name, "version":version, "kind":"persona",
                "title":title, "summary":"Persona fixture.", "license":"MIT",
                "source":"https://example.test/personas", "requires":{"capabilities":[],"packages":{}},
                "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
            }),
            None,
            "Persona fixture.\n",
            true,
        )
    };
    let default = pin(DEFAULT_HEAD_PERSONA, "SWE head", "1.0.0");
    catalog
        .publish(1, &[default.clone(), pin(OTHER, "Notes", "1.0.0")])
        .await;
    let installed = catalog.consumer.installed_packages();
    let initial = installed.persona(DEFAULT_HEAD_PERSONA).unwrap().revision();
    let catalog_v1 = installed.persona(OTHER).unwrap().revision();

    store
        .seed_board_boot_agent_for_tests(
            AGENT,
            "notes-session",
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    activate_revision(store, AGENT, initial);
    store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: AGENT.into(),
                runner_module: "runner".into(),
                harness: "opencode".into(),
                native_session: "notes-session".into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({"provider":"example","model":"small"}),
                plan: json!({"items":[]}),
                plan_identity: "initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    let mut module = ModuleHarness::start(|_| handler, []).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            926,
            "alfonso-desktop",
            "persona-pending-details",
        ))
        .await;
    let agent = json!({"agentId":AGENT});

    assert!(generations(store).is_empty());
    assert_personas(
        &request(&mut module, desktop, agent.clone()).await,
        DEFAULT_HEAD_PERSONA,
        None,
    );

    choose(&mut module, desktop, json!(OTHER)).await;
    assert_personas(
        &request(&mut module, desktop, agent.clone()).await,
        DEFAULT_HEAD_PERSONA,
        Some((OTHER, None)),
    );
    let first = accepted_plan(store, catalog_v1, OTHER, NOW + 10);
    let pending = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "details-pending-catalog.json",
        "agent.details",
        agent.clone(),
    )
    .await;
    assert_personas(
        &pending,
        DEFAULT_HEAD_PERSONA,
        Some((OTHER, Some(NOW + 10))),
    );
    let configuration = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "configuration-persona-in-effect.json",
        "agent.configuration",
        agent.clone(),
    )
    .await;
    assert_eq!(
        configuration["result"]["persona"],
        json!({"id":OTHER,"version":"1.0.0"})
    );
    assert_eq!(
        configuration["result"]["persona_in_effect"],
        json!({"id":DEFAULT_HEAD_PERSONA,"title":"SWE head","version":"1.0.0"})
    );
    let binding = store.runner_head_binding(AGENT).unwrap().unwrap();
    assert!(store
        .mark_runner_head_adopted(AGENT, &binding.plan_identity, NOW + 12)
        .unwrap());
    assert!(!store.catalog_plan_is_pending(AGENT).unwrap());
    expect_now_refresh(&state.manager, true).await;

    choose(&mut module, desktop, Value::Null).await;
    assert_personas(
        &request(&mut module, desktop, agent.clone()).await,
        DEFAULT_HEAD_PERSONA,
        None,
    );

    let local = request_op(&mut module, desktop, "persona.save", json!({
        "request_key":"local-notes-create", "slug":"local-notes", "title":"Local Notes",
        "summary":"Keep notes.", "prompt":"Write short notes.", "capabilities":[], "skills":[], "flows":[], "options":[]
    })).await;
    let digest = local["result"]["digest"]
        .as_str()
        .unwrap_or_else(|| panic!("{local}"));
    choose(
        &mut module,
        desktop,
        json!({"package":LOCAL,"version":digest}),
    )
    .await;
    let local_package = store
        .agent_local_persona(AGENT)
        .unwrap()
        .unwrap()
        .checked_package()
        .unwrap();
    let local_revision = prefrontal_base::persona::private::revision(&local_package).unwrap();
    let second = accepted_plan(store, &local_revision, LOCAL, NOW + 20);
    let pending = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "details-pending-private.json",
        "agent.details",
        agent.clone(),
    )
    .await;
    assert_personas(
        &pending,
        DEFAULT_HEAD_PERSONA,
        Some((LOCAL, Some(NOW + 20))),
    );
    assert_eq!(
        pending["result"]["persona_pending"]["source"]["digest"],
        digest
    );
    assert_eq!(generations(store), [0, first, second]);
    observe_application(store, first, second);
    assert_personas(
        &request(&mut module, desktop, agent.clone()).await,
        OTHER,
        Some((LOCAL, Some(NOW + 20))),
    );

    // The configuration watch and agent details change when the runner reports
    // apply, even though the saved revision and skill pins haven't changed.
    let watch = module
        .send_request(
            desktop,
            json!({"method":"agent.configuration_watch","params":agent})
                .to_string()
                .into_bytes(),
        )
        .await;
    let revision = store.agent_configuration(AGENT).unwrap().unwrap().revision;
    assert_watch(&mut module, watch, "resync", revision).await;
    observe_application(store, second, second);
    assert_watch(&mut module, watch, "changed", revision).await;
    module.cancel_request(desktop, watch).await;
    let applied = request(&mut module, desktop, agent.clone()).await;
    assert_personas(&applied, LOCAL, None);
    assert_eq!(applied["result"]["persona"]["source"]["digest"], digest);

    let unchanged = accepted_plan(store, &local_revision, LOCAL, NOW + 30);
    assert_eq!(generations(store), [0, first, second]);
    assert_personas(
        &request(&mut module, desktop, agent.clone()).await,
        LOCAL,
        None,
    );
    observe_application(store, unchanged, unchanged);
    let draft = request_op(
        &mut module,
        desktop,
        "persona.read",
        json!({"digest":digest}),
    )
    .await;
    let new_local = request_op(&mut module, desktop, "persona.save", json!({
        "request_key":"local-notes-update", "digest":digest, "title":"Local Notes", "summary":"Keep notes.",
        "prompt":"Write longer notes.", "body":draft["result"]["body"], "requires":draft["result"]["requires"],
    })).await;
    let new_digest = new_local["result"]["digest"]
        .as_str()
        .unwrap_or_else(|| panic!("{new_local}"));
    choose(
        &mut module,
        desktop,
        json!({"package":LOCAL,"version":new_digest}),
    )
    .await;
    let pending = request(&mut module, desktop, agent.clone()).await;
    assert_personas(&pending, LOCAL, Some((LOCAL, None)));
    assert_eq!(pending["result"]["persona"]["source"]["digest"], digest);
    assert_eq!(
        pending["result"]["persona_pending"]["source"]["digest"],
        new_digest
    );

    choose(&mut module, desktop, json!(OTHER)).await;
    let returned = accepted_plan(store, catalog_v1, OTHER, NOW + 40);
    assert_eq!(
        generations(store),
        [second, returned],
        "keep only the newest applied row and the waiting changes"
    );
    observe_application(store, returned, returned);
    let applied = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "details-persona-applied.json",
        "agent.details",
        agent.clone(),
    )
    .await;
    assert_personas(&applied, OTHER, None);
    assert!(!store.catalog_plan_is_pending(AGENT).unwrap());
    expect_now_refresh(&state.manager, false).await;

    catalog
        .publish(2, &[default, pin(OTHER, "Notes", "2.0.0")])
        .await;
    let upgraded = catalog.consumer.installed_packages();
    let catalog_v2 = upgraded.persona(OTHER).unwrap().revision();
    let upgrade = accepted_plan(store, catalog_v2, OTHER, NOW + 50);
    let pending = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "details-pending-version.json",
        "agent.details",
        agent.clone(),
    )
    .await;
    assert_personas(&pending, OTHER, Some((OTHER, Some(NOW + 50))));
    assert_eq!(pending["result"]["persona"]["source"]["version"], "1.0.0");
    assert_eq!(
        pending["result"]["persona_pending"]["source"]["version"],
        "2.0.0"
    );

    // A new version of the instructions that the persona builds on. The persona stays the same.
    observe_application(store, upgrade, upgrade);
    let based = |base_version: &str| {
        let persona = |name: &str, title: &str, version: &str, packages: Value| {
            json!({
                "schema":"ck-package/v1", "name":name, "version":version, "kind":"persona",
                "title":title, "summary":"Persona fixture.", "license":"MIT",
                "source":"https://example.test/personas",
                "requires":{"capabilities":[],"packages":packages},
                "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],"skills":[]},
            })
        };
        let head = persona(OTHER, "Notes", "3.0.0", json!({BASE: "^1.0.0"}));
        let base = persona(BASE, "Fonso base", base_version, json!({}));
        let prompt = format!("Shared instructions {base_version}.\n");
        [
            pin(DEFAULT_HEAD_PERSONA, "SWE head", "1.0.0"),
            package_pin(&root, head, Some(BASE), "Persona fixture.\n", true),
            package_pin(&root, base, None, &prompt, false),
        ]
    };
    catalog.publish(3, &based("1.0.0")).await;
    let installed = catalog.consumer.installed_packages();
    let used = installed.persona(OTHER).unwrap().revision();
    let used = accepted_plan(store, used, OTHER, NOW + 60);
    observe_application(store, used, used);
    catalog.publish(4, &based("1.1.0")).await;
    let installed = catalog.consumer.installed_packages();
    let newer = installed.persona(OTHER).unwrap().revision();
    accepted_plan(store, newer, OTHER, NOW + 70);
    let pending = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "details-pending-base.json",
        "agent.details",
        agent,
    )
    .await;
    assert_personas(&pending, OTHER, None);
    let base = &pending["result"]["persona_base_pending"];
    assert_eq!(base["id"], BASE, "{pending}");
    assert_eq!(base["title"], "Fonso base");
    assert_eq!(base["source"]["version"], "1.1.0");
    assert_eq!(base["since_ms"], NOW + 70);
    expect_now_refresh(&state.manager, true).await;

    // The persona is stored before prefrontal checks whether a runner hosts the
    // head. Failing that read gives a refusal that reports the stored persona.
    const STORED_AGENT: &str = "agent_dddddddd";
    store
        .seed_board_boot_agent_for_tests(
            STORED_AGENT,
            "stored-refusal-session",
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    activate_revision(store, STORED_AGENT, initial);
    store
        .record_typed_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: STORED_AGENT.into(),
                runner_module: "runner".into(),
                harness: "opencode".into(),
                native_session: "stored-refusal-session".into(),
                project_root: root.to_string_lossy().into_owned(),
                model: json!({"provider":"example","model":"small"}),
                plan: json!({"items":[]}),
                plan_identity: "stored-initial".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            false,
            NOW,
        )
        .unwrap();
    assert!(store
        .mark_runner_head_adopted(STORED_AGENT, "stored-initial", NOW)
        .unwrap());
    static DENIED_BINDING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    store.deny_sql_table_read("runner_head_binding", &DENIED_BINDING);
    let stored_refusal = capture_persona_op(
        &mut module,
        desktop,
        vectors,
        "refused-stored.json",
        "agent.set_persona",
        json!({"agent_id": STORED_AGENT, "persona": OTHER, "apply": "now"}),
    )
    .await;
    store.clear_sql_fault();
    assert!(DENIED_BINDING.load(std::sync::atomic::Ordering::SeqCst) > 0);
    assert_eq!(stored_refusal["code"], "store_error", "{stored_refusal}");
    assert_eq!(
        stored_refusal["detail"],
        json!({"stored": true}),
        "{stored_refusal}"
    );
    assert_eq!(
        stored_refusal["message"],
        "The persona is saved, but the chat couldn't be checked, so it didn't get the new persona yet. Choose the persona again to retry."
    );
    assert_eq!(
        store
            .agent_configuration(STORED_AGENT)
            .unwrap()
            .unwrap()
            .persona_id,
        OTHER
    );

    module.shutdown().await;
    for name in [
        "details-pending-base.json",
        "details-pending-catalog.json",
        "details-pending-private.json",
        "details-pending-version.json",
        "details-persona-applied.json",
    ] {
        let folder =
            &mut vectors.get_mut(name).unwrap()["reply"]["result"]["project"]["working_root"];
        assert_eq!(folder.as_str(), Some(root.to_string_lossy().as_ref()));
        *folder = json!("/example/project");
    }
    // The inventory revision includes the scratch folder, even with no skill rows.
    let revision = &mut vectors
        .get_mut("configuration-persona-in-effect.json")
        .unwrap()["reply"]["result"]["skillInventory"]["revision"];
    assert!(revision.is_string());
    *revision = json!(format!("{:064x}", 0xa000));
}

async fn assert_watch(module: &mut ModuleHarness, id: u64, kind: &str, revision: i64) {
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), module.next_frame())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.header.corr, id);
    assert_eq!(frame.header.ty, subc_protocol::FrameType::StreamData);
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(
        body,
        json!({"kind":kind,"agentId":AGENT,"revision":revision})
    );
}
