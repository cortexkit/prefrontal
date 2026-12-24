use super::{
    bind_identity_tests, desktop_operator_vectors, json, operator_app_authority, Path, PathBuf,
    RouteBindRequest, RouteHandle, RouteTarget, Value,
};
use prefrontal_base::clock::now_ms;
use prefrontal_base::persona::revision::SourceRevisionPayload;
use prefrontal_base::persona_flows_ops::{OP_LIST, OP_OVERRIDE};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::flow_instance::{
    instance_flow_id, InstanceOp, InstanceOverride, InstanceReply,
};
use prefrontal_core_store::flow_package::PackageApprovalState;
use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;
use prefrontal_core_store::{
    AlfonsoCoreStore, PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_client_rs::test_support::ModuleHarness;

const AGENT: &str = "agent_sample_sage";
const CATALOG_AGENT: &str = "agent_sample_catalog";
const PRIVATE_AGENT: &str = "agent_sample_private";
const ACTIVE: &str = "sample-calendar";
const OFF: &str = "sample-cleanup";
const MANDATORY_ON: &str = "sample-mandatory";
const OPTIONAL_OFF: &str = "sample-optional-off";
const BOUND: &str = "sample-proposals";
const BOUND_ID: &str = "sample-proposals-copy";
const PENDING: &str = "sample-reminder";
const TEMPLATE: &str = "sample-watch";
const CATALOG_SHORT: &str = "@a/b";
const CATALOG_HASHED: &str = "@cortexkit/a-very-long-package-name-that-needs-hashing";
const HARNESS: &str = "ck-desktop";
const SESSION: &str = "sample-desktop-install";

fn settle(store: &AlfonsoCoreStore, package: &str, operation: InstanceOp) {
    let id = instance_flow_id(package, AGENT);
    let marker = store
        .commit_flow_instance_marker(&id, operation, now_ms())
        .unwrap();
    store
        .record_flow_instance_reply(&id, marker.generation, InstanceReply::Applied, now_ms())
        .unwrap();
}

fn seed(store: &AlfonsoCoreStore) {
    store
        .seed_board_boot_agent_for_tests(AGENT, "sample-sage-session", AgentRole::Head)
        .unwrap();
    store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES ('sample-project','sample-workspace','[]')", []
    )).unwrap();
    let target = format!("agent:{AGENT}");
    let role = store.persona_target(&target).unwrap().unwrap().role;
    let payload = SourceRevisionPayload {
        schema: "persona-source-revision/v1".into(),
        role: role.clone(),
        layers: Vec::new(),
        manifest: json!({"id":"sample-sage", "flows":[
            {"package":PENDING,"version":1,"winning_tier":"project","need":"recommended"},
            {"package":ACTIVE,"version":1,"winning_tier":"project","need":"optional"},
            {"package":OFF,"version":1,"winning_tier":"project","need":"mandatory"},
            {"package":MANDATORY_ON,"version":1,"winning_tier":"project","need":"mandatory"},
            {"package":OPTIONAL_OFF,"version":1,"winning_tier":"project","need":"optional"},
            {"package":BOUND,"version":1,"winning_tier":"project","need":"optional",
             "instance":{"params":{"project_id":"$project_id"}}},
            {"package":TEMPLATE,"version":1,"winning_tier":"project","need":"optional"},
            {"package":CATALOG_SHORT,"version":1,"winning_tier":"project","need":"optional"},
            {"package":CATALOG_HASHED,"version":1,"winning_tier":"project","need":"optional"}
        ]}),
        extends: Vec::new(),
        skills: Vec::new(),
        catalog_pin: None,
    };
    let templates = json!({
        "entry":"_local_prompt", "sources":{"_local_prompt":"Sample"},
        "allowed_includes":[], "allowed_extends":[],
    });
    let local = prefrontal_core_store::local_persona::LocalPersonaBytes::from_package(
        &prefrontal_core_store::local_persona::LocalPersona {
            name: "local:persona-sample-sage".into(),
            title: "Sample".into(),
            summary: "Sample".into(),
            prompt: "Sample".into(),
            body: json!({"extends":"swe-head", "prompt":"prompt.md"}),
            closure: json!({"requires":{},"source":&payload,"templates":&templates}),
        },
    )
    .unwrap();
    store
        .import_local_persona_pin_for_test(AGENT, &local)
        .unwrap();
    let hash = payload.source_revision_hash();
    store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: "operator".into(),
            actor_id: "sample-operator".into(),
            selector: target.clone(),
            reason: "activate sample flow references".into(),
            created_at: 1,
            changes: vec![PersonaPointerWrite {
                target,
                role: role.clone(),
                source_revision_hash: hash.clone(),
            }],
            expected_active: None,
            revisions: vec![PersonaRevisionWrite {
                source_revision_hash: hash,
                role,
                payload_json: payload.canonical_json(),
                template_bundle_json: templates.to_string(),
                created_at: 1,
            }],
            renders: Vec::new(),
            fail_after_pointer_writes: None,
        })
        .unwrap();

    for package in [ACTIVE, OFF, PENDING, MANDATORY_ON, OPTIONAL_OFF] {
        let manifest = json!({"format":1,"id":package,"version":1});
        store
            .register_flow_package(package, 1, &"a".repeat(64), &manifest.to_string(), 1)
            .unwrap();
        store
            .upsert_flow_instance(package, AGENT, Some(1), None, 1)
            .unwrap();
    }
    for package in [ACTIVE, MANDATORY_ON] {
        store
            .set_flow_package_approval(package, 1, PackageApprovalState::Approved, 1)
            .unwrap();
        settle(store, package, InstanceOp::Ensure { version: 1 });
    }
    for package in [OFF, OPTIONAL_OFF] {
        store
            .set_flow_instance_override(
                &instance_flow_id(package, AGENT),
                InstanceOverride::Disabled,
                1,
            )
            .unwrap();
    }
    for package in [BOUND, TEMPLATE] {
        let manifest = json!({"format":1,"id":package,"version":1,
            "params":{"project_id":{"type":"string"}}});
        store
            .register_flow_package(package, 1, &"a".repeat(64), &manifest.to_string(), 1)
            .unwrap();
        store
            .set_flow_package_approval(package, 1, PackageApprovalState::Approved, 1)
            .unwrap();
    }
    store
        .settle_persona_flow_binding(
            AGENT,
            &PersonaFlowBinding {
                package: BOUND.into(),
                version: 1,
                project_id: AGENT.into(),
                params: [("project_id".into(), json!(AGENT))].into(),
                flow_id: BOUND_ID.into(),
                expires_at_ms: i64::MAX,
                owned: true,
            },
            1,
        )
        .unwrap();
}

fn assert_states(sample: &Value, active_state: &str) {
    assert_eq!(sample["frame"], "response", "{sample}");
    let result = &sample["reply"]["result"];
    assert_eq!(result["agent_id"], AGENT, "{sample}");
    assert_eq!(result["persona"]["id"], "sample-sage");
    let flows = result["flows"].as_array().unwrap();
    let active_ids = if active_state == "pending" {
        json!([])
    } else {
        json!([instance_flow_id(ACTIVE, AGENT)])
    };
    let expected = [
        (CATALOG_SHORT, "pending", false, Some(json!([]))),
        (CATALOG_HASHED, "pending", false, Some(json!([]))),
        (
            ACTIVE,
            active_state,
            active_state != "off",
            Some(active_ids),
        ),
        (OFF, "off", false, Some(json!([]))),
        (
            MANDATORY_ON,
            "on",
            false,
            Some(json!([instance_flow_id(MANDATORY_ON, AGENT)])),
        ),
        (OPTIONAL_OFF, "off", false, Some(json!([]))),
        (BOUND, "on", false, Some(json!([BOUND_ID]))),
        (PENDING, "pending", true, Some(json!([]))),
        (TEMPLATE, "on", false, None),
    ];
    assert_eq!(flows.len(), expected.len());
    for (row, (package, status, can_turn_off, ids)) in flows.iter().zip(expected) {
        assert_eq!(row["package"], package, "{sample}");
        assert_eq!(row["state"], status, "{sample}");
        assert_eq!(row["off"], status == "off", "{sample}");
        assert_eq!(
            row["need"],
            if package == OFF || package == MANDATORY_ON {
                "mandatory"
            } else {
                "optional"
            },
            "{sample}"
        );
        assert_eq!(row["can_turn_on"], status == "off", "{sample}");
        assert_eq!(row["can_turn_off"], can_turn_off, "{sample}");
        assert_eq!(row.get("flow_ids"), ids.as_ref(), "{package}");
    }
    assert_eq!(flows[7]["reason"], "pending");
    let names: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/ck-catalog-v1/names.json"
    ))
    .unwrap();
    for row in flows {
        let package = row["package"].as_str().unwrap();
        if package.starts_with('@') {
            let vector = names["valid"]
                .as_array()
                .unwrap()
                .iter()
                .find(|vector| vector["canonical"] == package)
                .unwrap();
            assert_eq!(row["template_id"], vector["basal_id"], "{package}");
        } else {
            assert!(row.get("template_id").is_none(), "{package}");
        }
    }
}

/// A Fonso with a Catalog persona and one with a private persona built on it.
/// Automations answered for each of their flows the same way.
async fn seed_catalog_agents(state: &crate::CoreState, root: &Path) {
    use prefrontal_core_module::persona_selection_test_support::{
        automations_persona_pins, catalog_fixture, give_automations_persona, seed_flow_answers,
        uninstall_missing_flow,
    };

    let pins = automations_persona_pins(root);
    let catalog = catalog_fixture(&state.manager, root);
    catalog.publish(3, &pins).await;
    for (agent, session, private) in [
        (CATALOG_AGENT, "sample-catalog-session", false),
        (PRIVATE_AGENT, "sample-private-session", true),
    ] {
        state
            .store
            .seed_board_boot_agent_for_tests(agent, session, AgentRole::Head)
            .unwrap();
        give_automations_persona(&state.store, &catalog.consumer, agent, private);
        seed_flow_answers(&state.store, agent);
    }
    uninstall_missing_flow(&catalog, &pins).await;
}

async fn catalog_samples(
    module: &mut ModuleHarness,
    desktop: RouteHandle,
    label: &Value,
    samples: &mut BTreeMap<&'static str, Value>,
) {
    use desktop_operator_vectors::exchange;
    use prefrontal_core_module::persona_selection_test_support::{
        ENSURED_FLOW, MANDATORY_FLOW, PRIVATE_FLOW,
    };

    let state_of = |sample: &Value, package: &str| {
        let flows = sample["reply"]["result"]["flows"].as_array().unwrap();
        let row = flows.iter().find(|row| row["package"] == package).unwrap();
        row["state"].as_str().unwrap().to_owned()
    };
    for (file, agent) in [
        ("list-catalog.json", CATALOG_AGENT),
        ("list-private.json", PRIVATE_AGENT),
    ] {
        let list = exchange(module, desktop, label, OP_LIST, json!({"agent":agent})).await;
        assert_eq!(list["frame"], "response", "{list}");
        assert_eq!(state_of(&list, ENSURED_FLOW), "on", "{list}");
        if agent == PRIVATE_AGENT {
            assert_eq!(state_of(&list, PRIVATE_FLOW), "pending", "{list}");
        }
        samples.insert(file, list);
    }
    for (file, after, change, state) in [
        (
            "override-catalog-disable.json",
            "list-catalog-after-disable.json",
            "disabled",
            "off",
        ),
        (
            "override-catalog-clear.json",
            "list-catalog-after-clear.json",
            "clear",
            "on",
        ),
    ] {
        let params = json!({"agent":CATALOG_AGENT,"package":ENSURED_FLOW,change:true});
        let sample = exchange(module, desktop, label, OP_OVERRIDE, params).await;
        assert_eq!(sample["frame"], "response", "{sample}");
        samples.insert(file, sample);
        let params = json!({"agent":CATALOG_AGENT});
        let list = exchange(module, desktop, label, OP_LIST, params).await;
        assert_eq!(state_of(&list, ENSURED_FLOW), state, "{list}");
        samples.insert(after, list);
    }
    for (file, package, change, code) in [
        (
            "refused-catalog-mandatory-flow.json",
            MANDATORY_FLOW,
            ("disabled", json!(true)),
            "flow_mandatory",
        ),
        (
            "refused-catalog-pin.json",
            ENSURED_FLOW,
            ("pin_version", json!(1)),
            "pin_not_supported",
        ),
    ] {
        let params = json!({"agent":CATALOG_AGENT,"package":package,change.0:change.1});
        let sample = exchange(module, desktop, label, OP_OVERRIDE, params).await;
        assert_eq!(sample["frame"], "error", "{sample}");
        assert_eq!(sample["reply"]["code"], code, "{sample}");
        samples.insert(file, sample);
    }
}

#[tokio::test]
async fn persona_flows_vectors_match_real_serving_handler() {
    use desktop_operator_vectors::exchange;

    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state.store);
    seed_catalog_agents(&state, &root).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            1110, HARNESS, SESSION,
        ))
        .await;
    let desktop_label =
        json!({"principal":"direct","surface":"management","operator_app":"alfonso-desktop"});
    let target = json!({"agent":AGENT});
    let mut samples = BTreeMap::new();
    let list = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_LIST,
        target.clone(),
    )
    .await;
    assert_states(&list, "on");
    samples.insert("list.json", list);

    let disable = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_OVERRIDE,
        json!({"agent":AGENT,"package":ACTIVE,"disabled":true}),
    )
    .await;
    assert_eq!(disable["frame"], "response", "{disable}");
    samples.insert("override-disable.json", disable);
    let list = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_LIST,
        target.clone(),
    )
    .await;
    assert_states(&list, "off");
    samples.insert("list-after-disable.json", list);

    // The test handler has no Basal connection. Record its removal receipt
    // before clearing the override, so the read can show a fresh ensure pending.
    settle(&state.store, ACTIVE, InstanceOp::Remove);
    let clear = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_OVERRIDE,
        json!({"agent":AGENT,"package":ACTIVE,"clear":true}),
    )
    .await;
    assert_eq!(clear["frame"], "response", "{clear}");
    samples.insert("override-clear.json", clear);
    let list = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_LIST,
        target.clone(),
    )
    .await;
    assert_states(&list, "pending");
    samples.insert("list-after-clear.json", list);

    let mandatory = exchange(
        &mut module,
        desktop,
        &desktop_label,
        OP_OVERRIDE,
        json!({"agent":AGENT,"package":OFF,"disabled":true}),
    )
    .await;
    assert_eq!(mandatory["frame"], "error", "{mandatory}");
    assert_eq!(mandatory["reply"]["code"], "flow_mandatory", "{mandatory}");
    samples.insert("refused-mandatory-flow.json", mandatory);

    let unstamped = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1111, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(HARNESS, SESSION),
            )
            .with_principal(subc_protocol::Principal::Direct),
        )
        .await;
    let unstamped_label = json!({"principal":"direct","surface":"management"});
    for (file, route, label, method, params, code) in [
        (
            "refused-unknown-agent.json",
            desktop,
            &desktop_label,
            OP_LIST,
            json!({"agent":"agent_sample_missing"}),
            "agent_unknown",
        ),
        (
            "refused-unknown-package.json",
            desktop,
            &desktop_label,
            OP_OVERRIDE,
            json!({"agent":AGENT,"package":"sample-missing","disabled":true}),
            "flow_instance_unknown",
        ),
        (
            "refused-unauthorized.json",
            unstamped,
            &unstamped_label,
            OP_LIST,
            target.clone(),
            "unauthorized",
        ),
        (
            "refused-unauthorized-override.json",
            unstamped,
            &unstamped_label,
            OP_OVERRIDE,
            json!({"agent":AGENT,"package":ACTIVE,"disabled":true}),
            "plain_connection_refused",
        ),
        (
            "refused-invalid-request.json",
            desktop,
            &desktop_label,
            OP_LIST,
            json!({"agent":42}),
            "invalid_request",
        ),
    ] {
        let sample = exchange(&mut module, route, label, method, params).await;
        assert_eq!(sample["frame"], "error", "{sample}");
        assert_eq!(sample["reply"]["code"], code, "{sample}");
        samples.insert(file, sample);
    }

    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1112, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:sample", "sample-phone-install"),
            )
            .with_principal(subc_protocol::Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    let phone_label = json!({"principal":"reserved:callosum","surface":"management"});
    let sample = exchange(&mut module, phone, &phone_label, OP_LIST, target).await;
    assert_states(&sample, "pending");
    let sample = exchange(
        &mut module,
        phone,
        &phone_label,
        OP_OVERRIDE,
        json!({"agent":AGENT,"package":ACTIVE,"disabled":true}),
    )
    .await;
    assert_eq!(sample["frame"], "response", "{sample}");

    catalog_samples(&mut module, desktop, &desktop_label, &mut samples).await;

    module.shutdown().await;
    check_samples(samples);
}

fn check_samples(samples: BTreeMap<&str, Value>) {
    let output = std::env::var_os("PERSONA_FLOWS_VECTOR_OUTPUT").map(PathBuf::from);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/persona-flows-v1");
    let mut sums = String::new();
    let write_or_check = |name, bytes: &[u8]| {
        if let Some(output) = &output {
            std::fs::create_dir_all(output).unwrap();
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), bytes, "{name}");
        }
    };
    for (name, sample) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        write_or_check(name, bytes.as_bytes());
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    write_or_check("SHA256SUMS", sums.as_bytes());
}
