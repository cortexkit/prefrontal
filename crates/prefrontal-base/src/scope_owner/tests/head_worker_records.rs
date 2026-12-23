use super::*;

#[tokio::test]
async fn pi_and_opencode_heads_publish_only_a_bound_runner_as_a_bare_carrier() {
    const RUNNER: &str = "thalamus-harness";
    for harness in ["pi", "opencode"] {
        let fixture = Fixture::new(harness);
        fixture.add_head("agent_head", harness, "ses_head");
        let project_root = fixture.scratch.path().to_string_lossy();
        if harness == "pi" {
            let address = json!({
                "v": 1,
                "route": "runner",
                "session": "ses_head",
                "registration_id": format!("runner:{RUNNER}:ses_head"),
                "project_root": project_root,
                "connection_epoch": 1,
                "generation": 1,
            });
            fixture.sql(
                "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
                &[&address.to_string()],
            );
        }
        let port = Arc::new(FakePort::default());
        let mut owner = fixture.owner(&port);
        owner.scope_workdir_supported = true;
        for bound in [false, true] {
            if bound {
                fixture
                    .store()
                    .record_runner_head_plan(
                        &prefrontal_core_store::runner_head::RunnerHeadBinding {
                            agent_id: "agent_head".into(),
                            runner_module: RUNNER.into(),
                            harness: harness.into(),
                            native_session: "ses_head".into(),
                            project_root: project_root.to_string(),
                            model: json!({"provider": "anthropic", "model": "claude"}),
                            plan: json!({"identity": "plan-a"}),
                            plan_identity: "plan-a".into(),
                            host_started_at_ms: None,
                            adopted_at_ms: None,
                        },
                        1_001,
                    )
                    .unwrap();
            }
            let outcome = owner.sync_once(if bound { 1_002 } else { 1_000 }).await;
            assert!(
                matches!(outcome, SyncOutcome::Sent { scopes: 1, .. }),
                "{harness} head with runner binding {bound}: {outcome:?}"
            );
            let (_, records) = port.calls().pop().unwrap();
            let [head] = records.as_slice() else {
                panic!("expected one published head");
            };
            assert_eq!(head.kind, ScopeKind::Head);
            assert!(
                !head
                    .carriers
                    .iter()
                    .any(|c| c.principal == Principal::Direct),
                "{harness} head with runner binding {bound} listed Direct"
            );
            let bare_carriers: Vec<_> = head
                .carriers
                .iter()
                .filter(|c| c.targets.is_none())
                .collect();
            let runner = bare(reserved(RUNNER));
            let expected: &[_] = if bound { &[&runner] } else { &[] };
            assert_eq!(
                bare_carriers, expected,
                "{harness} head with runner binding {bound}"
            );
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_head_and_its_worker_sync_with_the_right_parent_and_carriers() {
    let fixture = Fixture::new("records");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_broca_worker", "ses_head", Some("broca"));
    fixture.launch("bg_pi_worker", "ses_head", Some("pi"));
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_on_behalf_of_agent_supported(true);
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    let (_, records) = port.calls().pop().unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let head_record = serde_json::to_value(&records[0]).unwrap();
    assert_eq!(
        head_record,
        json!({
            "ref": head.scope_ref,
            "scope_epoch": 1,
            "kind": "head",
            "child_owners": [{"kind": "reserved", "module_id": "magic-context"}],
            "carriers": [
                {"principal": {"kind": "reserved", "module_id": "aft"},
                 "targets": ["plexus", prefrontal_core::MODULE_ID, "cingulate", "claustrum"]},
                {"principal": {"kind": "reserved", "module_id": "plexus"},
                 "targets": [prefrontal_core::MODULE_ID, "cingulate", "striatum"]},
                {"principal": {"kind": "reserved", "module_id": "cerebellum"},
                   "targets": ["cingulate"]},
                {"principal": {"kind": "reserved", "module_id": "colliculus"},
                   "targets": ["striatum", prefrontal_core::MODULE_ID, "cingulate"]},
                {"principal": {"kind": "reserved", "module_id": "entorhinal"},
                  "targets": ["cingulate"]},
                 {"principal": {"kind": "reserved", "module_id": "thalamus-harness"},
                  "targets": ["magic-context"]},
                 {"principal": {"kind": "reserved", "module_id": "basal"},
                  "targets": ["aft"]}
            ],
            "attributes": {"agent_id": "agent_head", "delegates": true}
        })
    );
    let broca_ref = fixture.task_ref("bg_broca_worker");
    let broca = records
        .iter()
        .find(|record| record.scope_ref == broca_ref)
        .unwrap();
    assert_eq!(
        serde_json::to_value(broca).unwrap(),
        json!({
            "ref": broca_ref,
            "scope_epoch": 1,
            "kind": "worker",
            "parent": {
                "owner": {"kind": "reserved", "module_id": prefrontal_core::MODULE_ID},
                "ref": head.scope_ref,
                "scope_epoch": 1
            },
            "carriers": [
                {"principal": {"kind": "reserved", "module_id": "broca"}},
                {"principal": {"kind": "reserved", "module_id": "aft"},
                 "targets": ["plexus", prefrontal_core::MODULE_ID, "cingulate", "claustrum", "broca"]},
                {"principal": {"kind": "reserved", "module_id": "plexus"},
                 "targets": [prefrontal_core::MODULE_ID, "cingulate", "striatum"]},
                 {"principal": {"kind": "reserved", "module_id": "cerebellum"},
                  "targets": ["cingulate"]},
                 {"principal": {"kind": "reserved", "module_id": "colliculus"},
                  "targets": ["striatum", prefrontal_core::MODULE_ID, "cingulate"]}
            ],
            "attributes": {"on_behalf_of_agent": "agent_head"}
        }),
        "a worker has its head as parent, descriptive attribution only, and no live agent id"
    );
    let pi_ref = fixture.task_ref("bg_pi_worker");
    let pi = records
        .iter()
        .find(|record| record.scope_ref == pi_ref)
        .unwrap();
    assert!(
        pi.carriers.iter().all(|carrier| carrier.targets.is_some()),
        "an unbound Pi worker has no bare carrier"
    );
    // Cerebellum appears exactly once on every head and worker record and
    // may reach Cingulate alone: it files consent cards there and nothing
    // else is opened under a session scope on its behalf.
    for record in &records {
        let cerebellum: Vec<_> = record
            .carriers
            .iter()
            .filter(|carrier| carrier.principal == reserved("cerebellum"))
            .collect();
        assert_eq!(
            cerebellum,
            vec![&targeted("cerebellum", &["cingulate"])],
            "scope {}",
            record.scope_ref
        );
    }
    // These are independent wire pins, not expectations computed by the
    // carrier builder. Binding never widens the worker branch.
    for harness in [
        ScopeHarness::OpenCode,
        ScopeHarness::Pi,
        ScopeHarness::Broca,
    ] {
        let first = if harness == ScopeHarness::Broca {
            r#"{"principal":{"kind":"reserved","module_id":"broca"}},"#
        } else {
            ""
        };
        let aft = match harness {
            ScopeHarness::Broca => {
                r#"["plexus","prefrontal-core","cingulate","claustrum","broca"]"#
            }
            ScopeHarness::Pi => {
                r#"["plexus","prefrontal-core","cingulate","claustrum","thalamus-harness"]"#
            }
            _ => r#"["plexus","prefrontal-core","cingulate","claustrum"]"#,
        };
        let colliculus = r#"{"principal":{"kind":"reserved","module_id":"colliculus"},"targets":["striatum","prefrontal","cingulate"]}"#;
        let legacy = format!(
            r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{colliculus}]"#
        );
        let head_unbound = format!(
            r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{colliculus},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":["cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"thalamus-harness"}},"targets":["magic-context"]}},{{"principal":{{"kind":"reserved","module_id":"basal"}},"targets":["aft"]}}]"#
        );
        let bound = format!(
            r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum","scratch-consent"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate","scratch-consent"]}},{colliculus},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":["cingulate","scratch-consent"]}},{{"principal":{{"kind":"reserved","module_id":"thalamus-harness"}},"targets":["magic-context"]}},{{"principal":{{"kind":"reserved","module_id":"basal"}},"targets":["aft"]}}]"#
        );
        for kind in [SessionScopeKind::Head, SessionScopeKind::Worker] {
            for provider in [None, Some("scratch-consent")] {
                assert_eq!(
                    serde_json::to_string(&consent_scope_carriers(kind, harness, CORE, provider))
                        .unwrap(),
                    match (kind, provider) {
                        (SessionScopeKind::Head, Some(_)) => bound.as_str(),
                        (SessionScopeKind::Head, None) => head_unbound.as_str(),
                        (SessionScopeKind::Worker, _) => legacy.as_str(),
                    }
                    .replace(
                        prefrontal_core::LEGACY_MODULE_ID,
                        prefrontal_core::MODULE_ID
                    )
                );
            }
        }
    }
}
