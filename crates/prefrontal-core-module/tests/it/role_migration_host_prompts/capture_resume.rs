use prefrontal_core::campaign::{CampaignStore, RebindCampaignRolePinContractInput};
use prefrontal_core::store::role_good_revision::{RoleGoodRevisionRecord, RoleGoodRevisionStore};
use prefrontal_core_module::campaign::role_pin_map::resume_campaign_pin_with_context;
use prefrontal_core_module::persona::context::{
    v2::{inject_contract, PERSONA_CONTEXT_V2},
    ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1,
};
use prefrontal_core_module::persona::manifest::ToolCatalog;
use prefrontal_core_module::persona::revision::sha256_hex_bytes;
use prefrontal_core_module::persona::role::check::validate_captured_role;
use prefrontal_core_module::persona::role::contract::{
    derive_contract, is_frozen_prose_role, sections::ContractSection,
};
use prefrontal_core_module::persona::role::good::{
    walk_good_history_and_render, ComposedSourceSnapshot, WalkHop, WalkResult,
};
use prefrontal_core_module::persona::role::pin::{
    material::PinnedRoleMaterial, resume::validate_pin_resume,
};
use prefrontal_core_module::persona::role::{
    capture_role_sources, compose_role, inventory, prepare_role_revision, RoleRootInputs,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore};
use serde_json::{json, Value};

const CAMPAIGN: &str = "ct_section_replay";
const OLD_SECTION: &str = "The previous section's instructions.";

fn open_store(dir: &tempfile::TempDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "section-replay",
        dir.path().join("store.db").to_string_lossy().to_string(),
    ))
    .unwrap()
}

fn section_snapshot(inputs: &RoleRootInputs, role: &str) -> ComposedSourceSnapshot {
    ComposedSourceSnapshot::from_capture(&capture_role_sources(inputs, role).unwrap().unwrap())
}

fn role_context(raw: &Value) -> PersonaContext {
    PersonaContext::parse(raw, ContextTargetKind::Role).unwrap()
}

fn prepare_pin(
    inputs: &RoleRootInputs,
    snapshot: &ComposedSourceSnapshot,
    context: &PersonaContext,
) -> (PinnedRoleMaterial, &'static str) {
    let role = snapshot.role.as_str();
    let version = if is_frozen_prose_role(role) {
        PERSONA_CONTEXT_V1
    } else {
        PERSONA_CONTEXT_V2
    };
    let mut loaded = compose_role(snapshot.to_captured_source_set(), None).unwrap();
    validate_captured_role(&mut loaded, version, None).unwrap();
    let derived = derive_contract(role);
    let render_context = inject_contract(context, derived.as_ref().map(|d| d.rendered.as_str()));
    let bytes = loaded.render_material(&render_context).unwrap();
    let prepared = prepare_role_revision(inputs, &loaded).unwrap();
    let mut pin = PinnedRoleMaterial::new(
        role,
        prepared.source_revision_hash,
        "base",
        context.context_hash(),
        derived.map(|d| d.contract_hash).unwrap_or_default(),
        sha256_hex_bytes(bytes.as_bytes()),
        bytes,
        1,
    );
    pin.source_capture_json = Some(snapshot.to_json());
    (pin, version)
}

fn persist_pin(
    store: &AlfonsoCoreStore,
    campaign: &str,
    pin: &PinnedRoleMaterial,
    version: &str,
    context: &PersonaContext,
) {
    let mut record = pin.as_campaign_record(campaign);
    record.context_version = Some(version.into());
    record.context_json = Some(context.canonical_json());
    store.persist_campaign_role_pin(&record).unwrap();
}

fn resume(
    store: &AlfonsoCoreStore,
    campaign: &str,
    role: &str,
    context: &PersonaContext,
) -> PinnedRoleMaterial {
    resume_campaign_pin_with_context(
        store,
        campaign,
        role,
        &ToolCatalog::default(),
        Some(context),
    )
    .unwrap()
    .unwrap()
}

fn last_good(
    store: &AlfonsoCoreStore,
    inputs: &RoleRootInputs,
    pin: &PinnedRoleMaterial,
    context: &PersonaContext,
    version: &str,
) -> WalkResult {
    let scope = inputs.home.to_str().unwrap();
    store
        .persist_role_good_revision(&RoleGoodRevisionRecord {
            role_id: pin.role_id.clone(),
            resolution_scope: scope.into(),
            source_revision_hash: pin.source_revision_hash.clone(),
            tier_hashes: vec![("base".into(), "test-tier-digest".into())],
            contract_hash: pin.contract_hash.clone(),
            rendered_digest: pin.rendered_digest.clone(),
            composed_source_snapshot: pin.source_capture_json.clone().unwrap(),
            served_at: 1,
        })
        .unwrap();
    let result = walk_good_history_and_render(
        Some(store),
        inputs,
        &pin.role_id,
        scope,
        context,
        version,
        None,
    )
    .unwrap();
    assert_eq!(result.served_hop, WalkHop::LastGood);
    result
}

#[test]
fn pre_split_mason_capture_preserves_pin_and_last_good_bytes() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = open_store(&scratch);
    let inputs = RoleRootInputs {
        home: scratch.path().join("home"),
        ..super::role_inputs(None)
    };
    let role = "mason";
    let context = role_context(&super::fixture_context(role));
    let mut legacy = section_snapshot(&inputs, role);
    assert_eq!(legacy.layers.len(), 1);
    legacy.section_source_hash = None;
    // Rejoin the raw template, not the rendered prose, to model an old capture.
    legacy.layers[0].persona_md_bytes.push(b'\n');
    legacy.layers[0]
        .persona_md_bytes
        .extend_from_slice(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-runners/src/persona/role/contract/sections/mason.md"
        )));

    let (pin, version) = prepare_pin(&inputs, &legacy, &context);
    let encoded = pin.source_capture_json.as_deref().unwrap();
    assert!(serde_json::from_str::<Value>(encoded)
        .unwrap()
        .get("section_source_hash")
        .is_none());
    persist_pin(&store, CAMPAIGN, &pin, version, &context);
    let pinned = resume(&store, CAMPAIGN, role, &context);
    let historical = last_good(&store, &inputs, &pin, &context, version);
    assert_eq!(historical.source_capture_json, encoded);
    for bytes in [&pinned.bytes_utf8, &historical.bytes_utf8] {
        assert_eq!(bytes.as_bytes(), super::MASON_RECORDED_PREFIX);
        assert_eq!(bytes.matches("## Final result contract").count(), 1);
    }
    assert!(store
        .list_campaign_role_pin_contract_events(CAMPAIGN, role)
        .unwrap()
        .is_empty());
}

#[test]
fn split_capture_rebinds_section_drift_for_all_six_roles() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = open_store(&scratch);
    let inputs = RoleRootInputs {
        home: scratch.path().join("home"),
        ..super::role_inputs(None)
    };
    for role in [
        "mason",
        "sidekick.explore",
        "sidekick.map",
        "sidekick.reader",
        "sidekick.reviewer",
        "athena.panel_member",
    ] {
        let fixture = inventory::find(role).unwrap().fixture;
        let context = role_context(&serde_json::from_str(fixture.context_json).unwrap());
        let snapshot = section_snapshot(&inputs, role);
        let (current, version) = prepare_pin(&inputs, &snapshot, &context);
        let mut stale = current.clone();
        let mut capture: Value = serde_json::from_str(&snapshot.to_json()).unwrap();
        capture["section_source_hash"] = json!(sha256_hex_bytes(OLD_SECTION.as_bytes()));
        capture["extra_metadata"] = json!({"preserve": true});
        stale.source_capture_json = Some(capture.to_string());
        stale.bytes_utf8 = OLD_SECTION.into();
        stale.rendered_digest = sha256_hex_bytes(OLD_SECTION.as_bytes());
        persist_pin(&store, CAMPAIGN, &stale, version, &context);

        let outcome = validate_pin_resume(&stale).unwrap();
        assert!(outcome.contract_stale && !outcome.resumed, "{role}");
        assert_eq!(
            outcome.pinned_contract_hash, outcome.current_contract_hash,
            "{role}"
        );
        let rebound = resume(&store, CAMPAIGN, role, &context);
        assert_eq!(rebound.bytes_utf8, current.bytes_utf8, "{role}");
        assert_eq!(rebound.rendered_digest, current.rendered_digest, "{role}");
        assert_eq!(
            rebound.source_revision_hash, current.source_revision_hash,
            "{role}"
        );
        assert_eq!(rebound.contract_hash, current.contract_hash, "{role}");
        let rebound_capture: Value =
            serde_json::from_str(rebound.source_capture_json.as_deref().unwrap()).unwrap();
        capture["section_source_hash"] =
            json!(ContractSection::for_role(role).unwrap().source_hash());
        assert_eq!(rebound_capture, capture, "{role}");
        assert!(
            !validate_pin_resume(&rebound).unwrap().contract_stale,
            "{role}"
        );

        if role == "mason" {
            let historical = last_good(&store, &inputs, &stale, &context, version);
            assert_eq!(historical.bytes_utf8, current.bytes_utf8);
            assert_eq!(
                Some(historical.source_capture_json),
                current.source_capture_json
            );

            // A second writer that read the same old section but still sees the
            // same derived hash cannot overwrite the winning render or log an event.
            let loser = RebindCampaignRolePinContractInput {
                campaign_id: CAMPAIGN.into(),
                role_id: role.into(),
                source_revision_hash: stale.source_revision_hash,
                context_hash: stale.context_hash,
                old_contract_hash: stale.contract_hash,
                new_contract_hash: current.contract_hash,
                old_source_capture_json: stale.source_capture_json.unwrap(),
                new_source_capture_json: rebound.source_capture_json.clone().unwrap(),
                bytes_utf8: stale.bytes_utf8,
                rendered_digest: stale.rendered_digest,
                reason: "contract_stale".into(),
                created_at: 1,
            };
            assert!(store.rebind_campaign_role_pin_contract(&loser).is_err());
        }

        assert_eq!(resume(&store, CAMPAIGN, role, &context), rebound);
        let events = store
            .list_campaign_role_pin_contract_events(CAMPAIGN, role)
            .unwrap();
        assert_eq!(events.len(), 1, "{role}");
        assert_eq!(events[0].reason, "contract_stale", "{role}");
    }
}

#[test]
fn panel_capture_tracks_decoder_schema_independently_of_delivery_mode() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = open_store(&scratch);
    let inputs = RoleRootInputs {
        home: scratch.path().join("home"),
        ..super::role_inputs(None)
    };
    let role = "athena.panel_member";
    let mut raw_context: Value =
        serde_json::from_str(inventory::find(role).unwrap().fixture.context_json).unwrap();
    raw_context["harness"]["id"] = json!("broca");
    raw_context["harness"]["capabilities"]["submit_tool"] = json!(false);
    let text_context = role_context(&raw_context);
    raw_context["harness"]["capabilities"]["submit_tool"] = json!(true);
    let structured_context = role_context(&raw_context);
    let snapshot = section_snapshot(&inputs, role);
    let (text, version) = prepare_pin(&inputs, &snapshot, &text_context);
    let (structured, _) = prepare_pin(
        &inputs,
        &section_snapshot(&inputs, role),
        &structured_context,
    );
    assert_ne!(text.bytes_utf8, structured.bytes_utf8);
    assert_eq!(text.contract_hash, structured.contract_hash);
    assert_eq!(text.source_capture_json, structured.source_capture_json);
    assert_eq!(
        snapshot.section_source_hash,
        Some(sha256_hex_bytes(include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../prefrontal-runners/src/persona/role/contract/sections/athena.panel_member.md"
        ))))
    );

    persist_pin(&store, CAMPAIGN, &text, version, &text_context);
    assert!(!validate_pin_resume(&text).unwrap().contract_stale);
    assert!(!validate_pin_resume(&structured).unwrap().contract_stale);
    assert_eq!(resume(&store, CAMPAIGN, role, &structured_context), text);
    assert!(store
        .list_campaign_role_pin_contract_events(CAMPAIGN, role)
        .unwrap()
        .is_empty());

    let mut stale = structured.clone();
    stale.contract_hash = sha256_hex_bytes(b"previous panel verdict schema");
    stale.bytes_utf8 = "previous panel verdict schema".into();
    assert!(validate_pin_resume(&stale).unwrap().contract_stale);
    let stale_campaign = "ct_section_replay_old_schema";
    persist_pin(&store, stale_campaign, &stale, version, &structured_context);
    assert_eq!(
        resume(&store, stale_campaign, role, &structured_context),
        structured
    );
    let events = store
        .list_campaign_role_pin_contract_events(stale_campaign, role)
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].reason, "contract_stale");
}
