use prefrontal_core_store::flow_install::code_hash;
use prefrontal_core_store::flow_instance::{InstanceOp, InstanceOverride, InstanceReply};
use prefrontal_core_store::flow_package::PackageApprovalState;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ExpectedPersonaActive,
    PersonaActivationInput, PersonaPointerWrite, PersonaRevisionWrite, PersonaRollbackInput,
    PersonaRollbackRevision, ScratchDir,
};
use rusqlite::Connection;
use serde_json::json;

const AGENT: &str = "agent_0000000000000101";
const PACKAGE: &str = "dark-wake";

fn setup() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("flow-instance-authority");
    let store = open_migrated_for_tests(&dev_descriptor(
        "flow-instance-authority",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    Connection::open(dir.join("store.db"))
        .unwrap()
        .execute_batch(
            "PRAGMA foreign_keys=ON;
         INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES
         ('agent_0000000000000101','OWNER','owner','assistant',1,1),
         ('agent_other','OTHER','other','assistant',1,1);",
        )
        .unwrap();
    (dir, store)
}

fn register(store: &AlfonsoCoreStore, version: i64) -> String {
    let manifest = json!({
        "id":PACKAGE,"version":version,"ops":[{"module":"broca","op":"read"}],
        "sinks":[{"agent":"$self","digest_max":if version == 1 { "wake" } else { "silent" },"break_through":version == 1}],
        "status":["$self"],"claims":[{"agent":"$self","source_kind":"idleness"}],
        "facts":{"targets":["$self"],"text":version == 1}
    }).to_string();
    let hash = code_hash("// script\n", &manifest);
    store
        .register_flow_package(PACKAGE, version, &hash, &manifest, 10)
        .unwrap();
    hash
}

fn approval(store: &AlfonsoCoreStore, version: i64, state: PackageApprovalState) {
    store
        .set_flow_package_approval(PACKAGE, version, state, 11)
        .unwrap();
}

fn instance(store: &AlfonsoCoreStore, version: i64) -> String {
    store
        .upsert_flow_instance(PACKAGE, AGENT, Some(version), None, 12)
        .unwrap()
        .flow_id
}

fn ensure(store: &AlfonsoCoreStore, id: &str, version: i64, confirm: bool) {
    let marker = store
        .commit_flow_instance_marker(id, InstanceOp::Ensure { version }, 20)
        .unwrap();
    if confirm {
        store
            .record_flow_instance_reply(id, marker.generation, InstanceReply::Applied, 21)
            .unwrap();
    }
}

fn active(store: &AlfonsoCoreStore) -> (String, String) {
    let hash = register(store, 1);
    approval(store, 1, PackageApprovalState::Approved);
    let id = instance(store, 1);
    ensure(store, &id, 1, true);
    (id, hash)
}

fn assert_authority(store: &AlfonsoCoreStore, id: &str, version: i64, hash: Option<&str>) {
    let identity = store
        .approved_instance_identity_for_test(id, version)
        .unwrap();
    assert_eq!(identity, hash.map(|hash| (AGENT.into(), hash.into())));
}

fn persona_activation(agent: &str, version: Option<i64>, at: i64) -> PersonaActivationInput {
    let hash = format!("persona-{agent}-{version:?}-{at}");
    let flows: Vec<_> = version
        .into_iter()
        .map(|v| json!({"package":PACKAGE,"version":v,"winning_tier":"project"}))
        .collect();
    PersonaActivationInput {
        actor_subject: "operator".into(),
        actor_id: "operator".into(),
        selector: format!("agent:{agent}"),
        reason: "activate flow references".into(),
        created_at: at,
        changes: vec![PersonaPointerWrite {
            target: format!("agent:{agent}"),
            role: "swe-head".into(),
            source_revision_hash: hash.clone(),
        }],
        expected_active: None,
        revisions: vec![PersonaRevisionWrite {
            source_revision_hash: hash,
            role: "swe-head".into(),
            payload_json: json!({"manifest":{"flows":flows}}).to_string(),
            template_bundle_json: "{}".into(),
            created_at: at,
        }],
        renders: Vec::new(),
        fail_after_pointer_writes: None,
    }
}

#[test]
fn persona_activation_removal_revokes_admitted_runs_before_reconciliation() {
    let (_dir, store) = setup();
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(1), 10))
        .unwrap();
    let (id, hash1) = active(&store);
    let hash2 = register(&store, 2);
    approval(&store, 2, PackageApprovalState::Approved);
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(2), 22))
        .unwrap();
    ensure(&store, &id, 2, false);
    assert_authority(&store, &id, 1, Some(&hash1));
    assert_authority(&store, &id, 2, Some(&hash2));
    let before = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(before.admitted_versions, vec![1, 2]);
    assert!(store.flow_instance_scope(&id).unwrap().is_some());

    store
        .commit_persona_activation(&persona_activation(AGENT, None, 30))
        .unwrap();
    // Full removal, unlike an upgrade, ends authority for admitted runs too.
    // No reconciler or remote removal has run between commit and these reads.
    for version in [1, 2] {
        assert_authority(&store, &id, version, None);
    }
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    let removed = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(removed.declared_version, None);
    assert!(removed.admitted_versions.is_empty());
    assert_eq!(removed.confirmed_version, before.confirmed_version);
    assert_eq!(removed.marker, before.marker);
    assert_eq!(removed.generation, before.generation);
    assert_eq!(removed.removed_at_ms, before.removed_at_ms);
    // An old resolution snapshot and an old ensure reply cannot restore the
    // declaration or scope that activation withdrew.
    store
        .upsert_flow_instance(PACKAGE, AGENT, Some(2), None, 31)
        .unwrap();
    let marker = before.marker.unwrap();
    store
        .record_flow_instance_reply(&id, marker.generation, InstanceReply::Applied, 32)
        .unwrap();
    assert_authority(&store, &id, 1, None);
    assert_authority(&store, &id, 2, None);
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 2 }, 33)
        .unwrap_err()
        .to_string()
        .contains("flow_instance_target_removed"));
}

#[test]
fn persona_activation_version_move_revokes_only_unadmitted_old_version() {
    let (_dir, store) = setup();
    let hash1 = register(&store, 1);
    let hash2 = register(&store, 2);
    for version in [1, 2] {
        approval(&store, version, PackageApprovalState::Approved);
    }
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(2), 10))
        .unwrap();
    let id = instance(&store, 2);
    ensure(&store, &id, 2, true);
    // v1 becomes effective without ever being sent to Basal. v2 remains an
    // admitted run throughout the persona pin's v2 -> v1 -> v2 round trip.
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(1), 22))
        .unwrap();
    assert_authority(&store, &id, 1, Some(&hash1));
    assert_authority(&store, &id, 2, Some(&hash2));
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().admitted_versions,
        vec![2]
    );
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(2), 23))
        .unwrap();
    assert_authority(&store, &id, 1, None);
    assert_authority(&store, &id, 2, Some(&hash2));
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.declared_version, Some(2));
    assert_eq!(row.admitted_versions, vec![2]);
    assert!(store.flow_instance_scope(&id).unwrap().is_some());
}

#[test]
fn persona_activation_removal_and_scope_withdrawal_roll_back_with_pointer_failure() {
    let (_dir, store) = setup();
    store
        .commit_persona_activation(&persona_activation(AGENT, Some(1), 10))
        .unwrap();
    let (id, hash) = active(&store);
    let target = format!("agent:{AGENT}");
    let old_revision = store.active_persona_revision(&target).unwrap();
    let old_row = store.flow_instance(&id).unwrap();
    let old_scope = store.flow_instance_scope(&id).unwrap();
    let mut input = persona_activation(AGENT, None, 30);
    input.fail_after_pointer_writes = Some(1);
    assert!(store
        .commit_persona_activation(&input)
        .unwrap_err()
        .to_string()
        .contains("injected failure"));
    assert_eq!(
        store.active_persona_revision(&target).unwrap(),
        old_revision
    );
    assert_eq!(store.flow_instance(&id).unwrap(), old_row);
    assert_eq!(store.flow_instance_scope(&id).unwrap(), old_scope);
    assert_authority(&store, &id, 1, Some(&hash));
}

#[test]
fn persona_rollback_to_revision_without_package_revokes_at_commit() {
    let (_dir, store) = setup();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET role='head',project_id='pj-authority' WHERE agent_id=?1",
                [AGENT],
            )
        })
        .unwrap();
    let empty = persona_activation(AGENT, None, 10);
    store.commit_persona_activation(&empty).unwrap();
    let declared = persona_activation(AGENT, Some(1), 11);
    store.commit_persona_activation(&declared).unwrap();
    let (id, _) = active(&store);
    let before = store.board_change_snapshot().unwrap().1[AGENT];
    store
        .rollback_persona_activation(&PersonaRollbackInput {
            actor_subject: "operator".into(),
            actor_id: "operator".into(),
            reason: "restore persona without package".into(),
            created_at: 30,
            targets: vec![format!("agent:{AGENT}")],
            revision: PersonaRollbackRevision::SourceRevisionHash(
                empty.changes[0].source_revision_hash.clone(),
            ),
            expected_active: vec![ExpectedPersonaActive {
                target: format!("agent:{AGENT}"),
                source_revision_hash: Some(declared.changes[0].source_revision_hash.clone()),
            }],
            fail_after_pointer_writes: None,
        })
        .unwrap();
    assert_authority(&store, &id, 1, None);
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    // No board item waits on this flow, so revoking its instance changes no board.
    assert_eq!(store.board_change_snapshot().unwrap().1[AGENT], before);
}

#[test]
fn instance_status_tracks_approval_decline_revocation_and_unknown_versions() {
    let (_dir, store) = setup();
    let hash = register(&store, 1);
    let id = instance(&store, 1);
    assert_authority(&store, &id, 1, None);
    approval(&store, 1, PackageApprovalState::Approved);
    ensure(&store, &id, 1, false);
    assert_authority(&store, &id, 1, Some(&hash));
    assert_authority(&store, &id, 99, None);
    for state in [
        PackageApprovalState::Pending,
        PackageApprovalState::Declined,
        PackageApprovalState::Revoked,
    ] {
        approval(&store, 1, state);
        assert_authority(&store, &id, 1, None);
    }
}

#[test]
fn admitted_versions_stay_active_across_uncertain_upgrade_and_pending_declaration() {
    let (_dir, store) = setup();
    let (id, hash1) = active(&store);
    let hash2 = register(&store, 2);
    approval(&store, 2, PackageApprovalState::Approved);
    let hash3 = register(&store, 3);
    approval(&store, 3, PackageApprovalState::Approved);
    assert_authority(&store, &id, 2, None);
    instance(&store, 2);
    assert_authority(&store, &id, 2, Some(&hash2));
    ensure(&store, &id, 2, false);
    instance(&store, 1);
    assert_authority(&store, &id, 1, Some(&hash1));
    assert_authority(&store, &id, 2, Some(&hash2));
    assert_authority(&store, &id, 3, None);
    let marker = store.flow_instance(&id).unwrap().unwrap().marker.unwrap();
    store
        .record_flow_instance_reply(&id, marker.generation, InstanceReply::Applied, 22)
        .unwrap();
    instance(&store, 3);
    approval(&store, 3, PackageApprovalState::Pending);
    assert_authority(&store, &id, 3, None);
    assert_authority(&store, &id, 1, Some(&hash1));
    assert_authority(&store, &id, 2, Some(&hash2));
    approval(&store, 1, PackageApprovalState::Revoked);
    assert_authority(&store, &id, 1, None);
    assert_authority(&store, &id, 2, Some(&hash2));
    approval(&store, 3, PackageApprovalState::Approved);
    assert_authority(&store, &id, 3, Some(&hash3));
}

#[test]
fn only_approved_pins_replace_the_declared_effective_version() {
    let (_dir, store) = setup();
    let (id, hash1) = active(&store);
    let hash2 = register(&store, 2);
    approval(&store, 2, PackageApprovalState::Approved);
    // Nothing sets a pin any more, but an older store can still hold one.
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE flow_instance SET pin_version=2 WHERE flow_id=?1",
                [&id],
            )
        })
        .unwrap();
    assert_authority(&store, &id, 2, Some(&hash2));
    assert_authority(&store, &id, 1, Some(&hash1));
    approval(&store, 2, PackageApprovalState::Revoked);
    assert_authority(&store, &id, 2, None);
    assert_authority(&store, &id, 1, Some(&hash1));
}

#[test]
fn desired_removal_revokes_before_any_remote_remove_reply() {
    for reason in ["remove", "undeclare", "disabled", "conflict"] {
        let (_dir, store) = setup();
        let (id, _) = active(&store);
        match reason {
            "remove" => {
                store
                    .commit_flow_instance_marker(&id, InstanceOp::Remove, 30)
                    .unwrap();
            }
            "undeclare" => {
                store
                    .upsert_flow_instance(PACKAGE, AGENT, None, None, 30)
                    .unwrap();
            }
            "disabled" => {
                store
                    .set_flow_instance_override(&id, InstanceOverride::Disabled, 30)
                    .unwrap();
            }
            "conflict" => {
                store
                    .upsert_flow_instance(
                        PACKAGE,
                        AGENT,
                        Some(1),
                        Some("package_version_conflict"),
                        30,
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        assert_authority(&store, &id, 1, None);
    }
}

#[test]
fn rejected_confirmed_version_cannot_keep_other_admitted_runs_on_pending_target() {
    let (_dir, store) = setup();
    let (id, _) = active(&store);
    register(&store, 2);
    approval(&store, 2, PackageApprovalState::Approved);
    instance(&store, 2);
    ensure(&store, &id, 2, true);
    register(&store, 3);
    instance(&store, 3);
    approval(&store, 2, PackageApprovalState::Revoked);
    // The old admitted v1 remains approved, but the desired-target decision
    // table removes an instance with a pending target and revoked confirmed v2.
    assert_authority(&store, &id, 1, None);
    assert_authority(&store, &id, 2, None);
    let hash3 = store.flow_package(PACKAGE, 3).unwrap().unwrap().code_hash;
    approval(&store, 3, PackageApprovalState::Approved);
    assert_authority(&store, &id, 3, Some(&hash3));
}

#[test]
fn removal_clears_admitted_authority_and_readdition_reuses_the_instance_id() {
    let (_dir, store) = setup();
    let (id, hash1) = active(&store);
    register(&store, 2);
    approval(&store, 2, PackageApprovalState::Approved);
    instance(&store, 2);
    ensure(&store, &id, 2, false);
    let removal = store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 30)
        .unwrap();
    assert_authority(&store, &id, 1, None);
    assert_authority(&store, &id, 2, None);
    store
        .record_flow_instance_reply(&id, removal.generation, InstanceReply::Applied, 31)
        .unwrap();
    assert_eq!(instance(&store, 1), id);
    ensure(&store, &id, 1, true);
    assert_authority(&store, &id, 1, Some(&hash1));
    assert_authority(&store, &id, 2, None);
}

#[test]
fn identical_instance_upserts_leave_rows_scopes_and_watermark_untouched() {
    let (dir, store) = setup();
    let (id, _) = active(&store);
    let row = store.flow_instance(&id).unwrap().unwrap();
    let watermark = store.flow_recovery_high_water_mark().unwrap();
    let observer = Connection::open(dir.join("store.db")).unwrap();
    let data_version = || {
        observer
            .query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let before = data_version();
    for now in [1000, 2000] {
        assert_eq!(
            store
                .upsert_flow_instance(PACKAGE, AGENT, Some(1), None, now)
                .unwrap(),
            row
        );
        assert_eq!(
            data_version(),
            before,
            "an identical upsert committed a write"
        );
        assert_eq!(store.flow_recovery_high_water_mark().unwrap(), watermark);
    }
    let changed = store
        .upsert_flow_instance(
            PACKAGE,
            AGENT,
            Some(2),
            Some("package_version_conflict:project"),
            3000,
        )
        .unwrap();
    assert_eq!(changed.declared_version, Some(2));
    assert_eq!(
        changed.recorded_conflict.as_deref(),
        Some("package_version_conflict:project")
    );
    assert_eq!(changed.updated_at_ms, 3000);
    assert_ne!(data_version(), before);
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
}
