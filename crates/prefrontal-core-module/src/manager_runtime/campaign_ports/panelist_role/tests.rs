use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prefrontal_base::bus::entorhinal_changes::Refresh;
use prefrontal_core::consult::types::{ConsultPhase, ConsultSnapshot, PanelRoundInput};
use prefrontal_test_support::ScratchDir;

use super::*;
use crate::catalog_consumer::CatalogConsumer;
use crate::catalog_generation::CatalogPin;
use crate::fetch_plan::{plan::ComposedTool, preflight::Manifest};
use crate::manager_runtime::tests::runtime;
use crate::routing_cooldown::PanelMember;
use crate::runtime_tests::consult_worktree::consult::create_runtime_consult;
use crate::worker_role_acceptance::catalog::Wire;

mod acceptance;
pub(super) mod recovery;

impl Wire {
    fn role(&mut self, name: &str, text: &str) -> CatalogPin {
        self.package(
            name,
            "role",
            text,
            json!({
                "prompt":"prompt.jinja", "implements":CONTRACT,
                "capabilities":["code.read/v1", EXTRA],
            }),
            json!({}),
        )
    }
}

fn attach(rt: &ManagerRuntime, root: &ScratchDir, wire: Arc<Wire>) -> Arc<CatalogConsumer> {
    wire.attach(rt, root)
}

fn consult_snapshot(rt: &ManagerRuntime, id: &str, member: &PanelMember) -> ConsultSnapshot {
    let consult = create_runtime_consult(rt, id, &[]);
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!([member]).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "panelist-fixture".into(),
                shortfall_json: None,
                selection_meta_json: None,
            },
            super::super::now_ms(),
        )
        .unwrap();
    let mut snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    snapshot.plan_view = prefrontal_core::consult::ConsultPlanView::from_standalone_sources(
        snapshot.consult.role,
        None,
        Some(prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON),
        false,
    )
    .unwrap();
    snapshot
}

fn member() -> PanelMember {
    serde_json::from_value(json!({"routeKey":"mock/member","promptParams":{}})).unwrap()
}

fn pin(rt: &ManagerRuntime, consult: &ConsultRecord) -> CampaignRolePinRecord {
    rt.store
        .get_campaign_role_pin(&consult.consult_id, PANELIST)
        .unwrap()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn panelist_gate_refuses_before_creating_an_attempt_or_pin() {
    let rt = runtime();
    let member = member();
    let snapshot = consult_snapshot(&rt, "ct_panelist_wait", &member);
    let _drive = rt
        .campaign
        .consult
        .claim_drive(&snapshot.consult.consult_id)
        .unwrap();
    let root = ScratchDir::new("panelist-wait");
    let consumer = attach(&rt, &root, Arc::new(Wire::default()));
    let began = tokio::time::Instant::now();
    let refused = rt
        .campaign
        .prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            0,
            &member,
            None,
            1,
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "catalog_roles_unavailable");
    assert_eq!(began.elapsed(), Duration::from_secs(10));
    assert!(rt
        .store
        .get_campaign_role_pin(&snapshot.consult.consult_id, PANELIST)
        .unwrap()
        .is_none());
    assert!(rt
        .store
        .get_consult_snapshot(&snapshot.consult.consult_id)
        .unwrap()
        .unwrap()
        .attempts
        .is_empty());

    let follower =
        tokio::spawn(async move { consumer.follow_install_roles(&Refresh::default()).await });
    rt.campaign
        .prepare_member_attempt(
            rt.owned_campaign_ports(),
            &snapshot,
            0,
            &member,
            None,
            1,
            true,
        )
        .await
        .unwrap();
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
    assert_eq!(
        read_capture(Some(&pin(&rt, &snapshot.consult)))
            .unwrap()
            .unwrap()
            .worker_role,
        Some(builtin_choice())
    );
}

const EXTRA: &str = "plugin:test.panel/v1";
const TEMPLATE: &str = "Panel marker {% if tools.panel_probe %}with probe {% endif %}{% if contract.submit_tool %}structured{% else %}text{% endif %}";

fn provider(schema: Value) -> ProviderCatalog {
    let tools = [
        ("panel_read", "code.read/v1", json!({"type":"object"})),
        ("panel_probe", EXTRA, schema),
        ("panel_other", EXTRA, json!({"type":"object"})),
        ("submit_result", EXTRA, json!({"type":"object"})),
        ("unlisted", "web.search/v1", json!({"type":"object"})),
    ];
    ProviderCatalog {
        module: "fixture-provider".into(),
        preset: None,
        manifest: Manifest {
            tools: tools
                .iter()
                .map(|(name, cap, _)| ComposedTool {
                    name: (*name).into(),
                    capabilities: vec![(*cap).into()],
                })
                .collect(),
            catalog_tools: tools
                .into_iter()
                .map(|(name, cap, schema)| {
                    json!({
                        "name": name, "description": format!("Fixture {name}"),
                        "capabilities": [cap], "input_schema": schema,
                    })
                })
                .collect(),
            catalog_digest: None,
            generation: None,
            presets: Vec::new(),
            system_text: None,
            notice_templates: Vec::new(),
            capability_guides: BTreeMap::new(),
            omitted: Vec::new(),
        },
    }
}

async fn resolve(
    rt: &ManagerRuntime,
    consult: &ConsultRecord,
    submit: bool,
    provider: &ProviderCatalog,
) -> PanelistMaterial {
    rt.resolve_panelist_with(consult, "mock", "member", None, submit, "broca", |_| {
        std::future::ready(Ok((vec![provider.clone()], Vec::new())))
    })
    .await
    .unwrap()
}

async fn publish(
    consumer: &CatalogConsumer,
    wire: &Wire,
    wake: &Refresh,
    id: &str,
    pins: &[CatalogPin],
) {
    wire.set_install(id, pins);
    wake.changed().notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if consumer.installed_roles().generation_id() == Some(id) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("installation generation {id} was not published"));
}

fn select_catalog_persona(rt: &ManagerRuntime, agent: &str, persona: &CatalogPin) {
    use prefrontal_core_store::agent_configuration::{ApplyAgentConfiguration, ConfigurationActor};

    rt.store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: agent,
            persona_id: &persona.name,
            persona_incarnation: persona.incarnation.as_deref(),
            expected_revision: 0,
            updated_at_ms: crate::clock::now_ms(),
            updated_by: ConfigurationActor::Person,
            request_key: "fixture-select-panelist-persona",
            changes: &[],
        })
        .unwrap();
}

#[tokio::test]
async fn panelist_reads_configured_persona_from_install_target_without_follower() {
    let rt = runtime();
    let consult = create_runtime_consult(&rt, "ct_panelist_install_read", &[]);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let agent = crate::entorhinal_sessions::initiating_agent(&rt.store, "parent").unwrap();
    let mut wire = Wire::default();
    let role = wire.role("@cortexkit/role-panel-delegate", "Delegate marker");
    let persona = wire.package(
        "@cortexkit/persona-panel",
        "persona",
        "Head persona",
        json!({
            "prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],
            "delegates_to":{(CONTRACT):role.name},
        }),
        json!({(role.name.clone()):"^1"}),
    );
    select_catalog_persona(&rt, &agent, &persona);
    wire.set_install("install-panelist-persona", &[persona, role]);
    let root = ScratchDir::new("panelist-install-read");
    let consumer = attach(&rt, &root, Arc::new(wire));
    assert!(consumer.persona_effective_role_delegates(&agent).is_none());

    let material = resolve(&rt, &consult, true, &provider(json!({"type":"object"}))).await;
    assert!(material.role.fixed_prefix().starts_with("Delegate marker"));
    let choice = read_capture(Some(&pin(&rt, &consult)))
        .unwrap()
        .unwrap()
        .worker_role
        .unwrap();
    assert_eq!(choice.source, WorkerRoleSource::Persona);
    assert_eq!(choice.agent_id.as_deref(), Some(agent.as_str()));
}

#[tokio::test]
async fn panelist_pin_keeps_eligible_source_across_delegate_changes() {
    let rt = runtime();
    let mut wire = Wire::default();
    let mut a = wire.role("@cortexkit/role-panel-a", TEMPLATE);
    a.root = true;
    let b = wire.role("@cortexkit/role-panel-b", "Delegate marker");
    let head = wire.package(
        "@cortexkit/persona-panel",
        "persona",
        "Head persona",
        json!({
            "prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],
            "delegates_to":{(CONTRACT):b.name},
        }),
        json!({(b.name.clone()):"^1"}),
    );
    let root = ScratchDir::new("panelist-freeze");
    let wire = Arc::new(wire);
    let consumer = attach(&rt, &root, wire.clone());
    let wake = Arc::new(Refresh::default());
    let follower = tokio::spawn({
        let consumer = consumer.clone();
        let wake = wake.clone();
        async move { consumer.follow_install_roles(&wake).await }
    });
    let legacy = create_runtime_consult(&rt, "ct_panelist_old_builtin", &[]);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let agent = crate::entorhinal_sessions::initiating_agent(&rt.store, "parent").unwrap();
    let provider = provider(json!({"type":"object"}));

    let builtin = resolve(&rt, &legacy, true, &provider).await;
    let mut old = pin(&rt, &legacy);
    let original = old.clone();
    let mut source: Value =
        serde_json::from_str(old.source_capture_json.as_ref().unwrap()).unwrap();
    source.as_object_mut().unwrap().remove("worker_role");
    old.source_capture_json = Some(source.to_string());
    assert!(rt.store.replace_campaign_role_pin(&original, &old).unwrap());

    let disk = create_runtime_consult(&rt, "ct_panelist_old_disk", &[]);
    let mut disk_layer = source["layers"][0].clone();
    disk_layer["tier"] = json!("project");
    disk_layer["root_type"] = json!("filesystem");
    disk_layer["root_path"] = json!("old/roles/athena.panel_member");
    source["layers"].as_array_mut().unwrap().push(disk_layer);
    rt.store
        .persist_campaign_role_pin(&CampaignRolePinRecord {
            campaign_id: disk.consult_id.clone(),
            top_tier: "project".into(),
            source_capture_json: Some(source.to_string()),
            ..old.clone()
        })
        .unwrap();

    publish(
        &consumer,
        &wire,
        &wake,
        "install-a",
        std::slice::from_ref(&a),
    )
    .await;
    let running = create_runtime_consult(&rt, "ct_panelist_running", &[]);
    let first = resolve(&rt, &running, true, &provider).await;
    let first_pin = pin(&rt, &running);
    let first_choice = read_capture(Some(&first_pin))
        .unwrap()
        .unwrap()
        .worker_role
        .unwrap();
    assert_eq!(first_choice.source, WorkerRoleSource::Computer);
    assert_eq!(
        first_choice.digest.as_deref(),
        Some(a.manifest_sha256.as_str())
    );
    assert!(first
        .role
        .fixed_prefix()
        .starts_with("Panel marker with probe structured"));

    publish(
        &consumer,
        &wire,
        &wake,
        "install-a-and-persona-b",
        &[a, head.clone(), b.clone()],
    )
    .await;
    select_catalog_persona(&rt, &agent, &head);
    let still_a = resolve(&rt, &running, false, &provider).await;
    assert!(still_a
        .role
        .fixed_prefix()
        .starts_with("Panel marker with probe text"));
    assert_eq!(pin(&rt, &running), first_pin);
    assert_eq!(
        resolve(&rt, &legacy, true, &provider)
            .await
            .role
            .fixed_prefix(),
        builtin.role.fixed_prefix()
    );
    assert_eq!(
        read_capture(Some(&pin(&rt, &legacy)))
            .unwrap()
            .unwrap()
            .frozen_choice(),
        Some(builtin_choice())
    );

    for consult in [
        &disk,
        &create_runtime_consult(&rt, "ct_panelist_started_by_head", &[]),
    ] {
        assert!(resolve(&rt, consult, true, &provider)
            .await
            .role
            .fixed_prefix()
            .starts_with("Delegate marker"));
        let choice = read_capture(Some(&pin(&rt, consult)))
            .unwrap()
            .unwrap()
            .worker_role
            .unwrap();
        assert_eq!(choice.source, WorkerRoleSource::Persona);
        assert_eq!(choice.agent_id.as_deref(), Some(agent.as_str()));
    }

    publish(
        &consumer,
        &wire,
        &wake,
        "install-a-removed",
        &[head, b.clone()],
    )
    .await;
    assert!(resolve(&rt, &running, true, &provider)
        .await
        .role
        .fixed_prefix()
        .starts_with("Delegate marker"));
    let capture = read_capture(Some(&pin(&rt, &running))).unwrap().unwrap();
    assert_eq!(capture.worker_role.unwrap().digest, Some(b.manifest_sha256));
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn panelist_catalog_declarations_decide_session_reuse_and_result_channel() {
    use prefrontal_base::structured_output::SEND_FIELD;
    use prefrontal_campaign::consult::seat_prompt::{
        seat_surface, PreviousSeatSession, SeatPrompt,
    };

    let rt = runtime();
    let member = member();
    let snapshot = consult_snapshot(&rt, "ct_panelist_tools", &member);
    let _drive = rt
        .campaign
        .consult
        .claim_drive(&snapshot.consult.consult_id)
        .unwrap();
    let mut wire = Wire::default();
    let a = wire.role("@cortexkit/role-panel-a", TEMPLATE);
    let b = wire.role("@cortexkit/role-panel-b", TEMPLATE);
    let root = ScratchDir::new("panelist-tools");
    let wire = Arc::new(wire);
    let consumer = attach(&rt, &root, wire.clone());
    let wake = Arc::new(Refresh::default());
    let follower = tokio::spawn({
        let consumer = consumer.clone();
        let wake = wake.clone();
        async move { consumer.follow_install_roles(&wake).await }
    });
    let first_provider = provider(json!({"type":"object"}));
    publish(&consumer, &wire, &wake, "install-a", &[a]).await;
    let first = resolve(&rt, &snapshot.consult, true, &first_provider).await;
    assert!(first
        .role
        .fixed_prefix()
        .starts_with("Panel marker with probe structured"));
    let prepare = |material: PanelistMaterial, slot: usize, text, layout, previous, submit| {
        rt.campaign
            .prepare_panel_seat_attempt(
                rt.owned_campaign_ports(),
                &snapshot,
                &format!("slot{slot}:mock/member"),
                1,
                &member,
                SeatPrompt { text, layout },
                material,
                100_000,
                previous,
                |layout| Some(json!({"prompt_layout":layout}).to_string()),
                Some(submit),
            )
            .unwrap()
    };
    let initial = prepare(
        first,
        0,
        "First round".into(),
        json!({}),
        Err("first_round"),
        true,
    );
    let payload: Value = serde_json::from_str(&initial.send_payload_json).unwrap();
    let names = |payload: &Value| {
        payload["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&payload),
        [
            "ask",
            "knowhow",
            "notify",
            "panel_other",
            "panel_probe",
            "panel_read",
            "record_claim"
        ]
    );
    assert_eq!(payload[SEND_FIELD]["mode"], "submit_tool");
    assert_eq!(payload["tools"][4]["module"], "fixture-provider");
    let previous = PreviousSeatSession {
        attempt_id: initial.attempt_id,
        session_id: initial.session_id.clone(),
        send_id: initial.send_id,
        model: payload["model"].clone(),
        conversation_key: payload["conversation_key"].as_str().unwrap().into(),
        surface: seat_surface(&payload).unwrap(),
        reply_tokens: Some(0),
    };

    publish(&consumer, &wire, &wake, "install-b", &[b]).await;
    let new_provider = provider(json!({"type":"object","properties":{"query":{"type":"string"}}}));
    let next = resolve(&rt, &snapshot.consult, true, &new_provider).await;
    assert_eq!(
        next.role.fixed_prefix(),
        payload["system"].as_str().unwrap()
    );
    let changed = prepare(
        next,
        1,
        "First round\n\nSecond round".into(),
        json!({"mode":"append_only"}),
        Ok(&previous),
        true,
    );
    let context: Value =
        serde_json::from_str(changed.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["prompt_layout"]["session"]["rule"],
        "tool_set_changed"
    );
    assert_ne!(changed.session_id, initial.session_id);
    let changed_payload: Value = serde_json::from_str(&changed.send_payload_json).unwrap();
    assert_eq!(
        changed_payload["tools"][4]["input_schema"]["properties"]["query"]["type"],
        "string"
    );

    let text = resolve(&rt, &snapshot.consult, false, &new_provider).await;
    assert!(text
        .role
        .fixed_prefix()
        .starts_with("Panel marker with probe text"));
    let text = prepare(text, 2, "Third round".into(), json!({}), Err("none"), false);
    let text_payload: Value = serde_json::from_str(&text.send_payload_json).unwrap();
    assert!(text_payload.get(SEND_FIELD).is_none());
    assert_eq!(
        names(&text_payload),
        [
            "ask",
            "knowhow",
            "notify",
            "panel_other",
            "panel_probe",
            "panel_read"
        ]
    );
    follower.abort();
    assert!(follower.await.unwrap_err().is_cancelled());
}
