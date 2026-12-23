use prefrontal_core_store::flow_instance::{
    instance_flow_id, InstanceOp, InstanceOverride, InstanceReply, ReplyDisposition,
};
use prefrontal_core_store::flow_package::PackageApprovalState;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

const AGENT: &str = "agent_0000000000000001";

fn open(dir: &ScratchDir) -> AlfonsoCoreStore {
    open_migrated_for_tests(&dev_descriptor(
        "flow-package-store",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
}

fn setup() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("flow-package-store");
    drop(open(&dir));
    let conn = Connection::open(dir.join("store.db")).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON; INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('agent_0000000000000001','TEST','test','assistant',1,1),('agent_b','OTHER','other','assistant',1,1);").unwrap();
    drop(conn);
    let store = open(&dir);
    (dir, store)
}

fn register(store: &AlfonsoCoreStore, version: i64, modules: &[&str]) {
    let ops: Vec<Value> = modules
        .iter()
        .map(|module| json!({"module":module,"op":"read"}))
        .collect();
    let manifest = json!({"id":"dark-wake","version":version,"ops":ops,"sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"],"claims":[{"agent":"$self","source_kind":"idleness"}],"facts":{"targets":["$self"],"text":false}}).to_string();
    let hash = prefrontal_core_store::flow_install::code_hash("// script\n", &manifest);
    store
        .register_flow_package("dark-wake", version, &hash, &manifest, 10)
        .unwrap();
    store
        .set_flow_package_approval("dark-wake", version, PackageApprovalState::Approved, 11)
        .unwrap();
}

fn instance(store: &AlfonsoCoreStore) -> String {
    store
        .upsert_flow_instance("dark-wake", AGENT, Some(1), None, 12)
        .unwrap()
        .flow_id
}

fn ensure(store: &AlfonsoCoreStore, id: &str, version: i64) -> i64 {
    store
        .commit_flow_instance_marker(id, InstanceOp::Ensure { version }, 20)
        .unwrap()
        .generation
}

#[test]
fn instance_ids_match_vendored_basal_contract() {
    // Fixed outputs from test-vectors/flow-packages-v1/packages.md, not computed
    // by a second copy of the implementation under test.
    for (package, agent, expected) in [
        (
            "dark-wake",
            "agent_0000000000000001",
            "dark-wake_9ef41ff879fde4f7",
        ),
        (
            "dark-wake",
            "agent_0000000000000002",
            "dark-wake_a3ccf82ad9ad0246",
        ),
        (
            "ci-watch",
            "agent_0000000000000001",
            "ci-watch_8fd38f275635d0fb",
        ),
    ] {
        assert_eq!(instance_flow_id(package, agent), expected);
    }
}

#[test]
fn package_registration_keeps_self_and_immutable_approval_on_hash_conflict() {
    let (_dir, store) = setup();
    register(&store, 1, &["broca"]);
    let original = store.flow_package("dark-wake", 1).unwrap().unwrap();
    let grants = store.flow_package_grants("dark-wake", 1).unwrap();
    assert_eq!(grants.len(), 4);
    assert!(grants.iter().all(|g| g.agent_id == "$self"));
    let same = store
        .register_flow_package(
            "dark-wake",
            1,
            &original.code_hash,
            &original.manifest_json,
            99,
        )
        .unwrap();
    assert_eq!(same, original);
    let err = store
        .register_flow_package("dark-wake", 1, &"f".repeat(64), &original.manifest_json, 99)
        .unwrap_err();
    assert!(err.to_string().contains("package_version_conflict"));
    assert_eq!(
        store.flow_package("dark-wake", 1).unwrap().unwrap(),
        original
    );
    store
        .set_flow_package_registration_needed("dark-wake", 1, true)
        .unwrap();
    assert!(
        store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    store
        .register_flow_package(
            "dark-wake",
            1,
            &original.code_hash,
            &original.manifest_json,
            100,
        )
        .unwrap();
    assert!(
        store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    store
        .set_flow_package_registration_needed("dark-wake", 1, false)
        .unwrap();
    assert!(
        !store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    let bad = json!({"id":"bad","version":1,"status":[AGENT]}).to_string();
    assert!(store
        .register_flow_package("bad", 1, &"a".repeat(64), &bad, 1)
        .unwrap_err()
        .to_string()
        .contains("package_names_agent"));
    assert!(store.flow_package("bad", 1).unwrap().is_none());
}

#[test]
fn self_audience_package_grants_match_plain_self_grants() {
    let (_dir, store) = setup();
    let mut plain = json!({
        "id": "own-board",
        "version": 1,
        "sinks": [{"agent": "$self", "digest_max": "wake"}],
        "board_read": ["$self"],
        "facts": {"targets": ["$self"]},
    });
    let mut aliased = plain.clone();
    aliased["audience"] = json!({"kind": "agent", "id": "$self"});
    aliased["sinks"][0]["agent"] = json!("$audience");
    aliased["board_read"][0] = json!("$audience");
    plain["id"] = json!("plain-self");
    let register = |manifest: Value| {
        let package = manifest["id"].as_str().unwrap();
        let bytes = serde_json::to_string_pretty(&manifest).unwrap();
        let hash = prefrontal_core_store::flow_install::code_hash("// script\n", &bytes);
        let row = store
            .register_flow_package(package, 1, &hash, &bytes, 1)
            .unwrap();
        assert_eq!(row.manifest_json, bytes);
        assert_eq!(row.code_hash, hash);
        store
            .flow_package_grants(package, 1)
            .unwrap()
            .into_iter()
            .map(|grant| (grant.grant_kind, grant.agent_id, grant.digest_max))
            .collect::<Vec<_>>()
    };
    let expected: Vec<(String, String, Option<String>)> = vec![
        ("board_read".into(), "$self".into(), None),
        ("digest".into(), "$self".into(), Some("wake".into())),
        ("facts".into(), "$self".into(), None),
    ];
    assert_eq!(register(aliased), expected);
    assert_eq!(register(plain), expected);
}

#[test]
fn package_digest_and_board_read_refuse_an_audience_other_than_self() {
    let (_dir, store) = setup();
    for audience in [
        json!({"kind": "global"}),
        json!({"kind": "workspace", "id": "ws-a"}),
        json!({"kind": "agent", "id": AGENT}),
    ] {
        for (kind, grants) in [
            (
                "sinks",
                json!([{"agent": "$audience", "digest_max": "wake"}]),
            ),
            ("board_read", json!(["$audience"])),
        ] {
            let mut manifest = json!({"id": "own-board", "version": 1, "audience": audience});
            manifest[kind] = grants;
            let err = store
                .register_flow_package("own-board", 1, &"a".repeat(64), &manifest.to_string(), 1)
                .unwrap_err();
            assert!(
                err.to_string().contains("package_names_agent"),
                "{manifest}: {err}"
            );
            assert!(store.flow_package("own-board", 1).unwrap().is_none());
        }
    }
}

#[test]
fn self_audience_does_not_alias_other_package_grants() {
    let (_dir, store) = setup();
    let manifest = json!({
        "id": "own-board",
        "version": 1,
        "audience": {"kind": "agent", "id": "$self"},
        "status": ["$audience"],
    });
    let err = store
        .register_flow_package("own-board", 1, &"a".repeat(64), &manifest.to_string(), 1)
        .unwrap_err();
    assert!(err.to_string().contains("package_names_agent"));
    assert!(store.flow_package("own-board", 1).unwrap().is_none());
}

#[test]
fn pending_package_error_compares_identity_and_never_changes_settled_versions() {
    let (_dir, store) = setup();
    register(&store, 1, &[]);
    register(&store, 2, &[]);
    store
        .set_flow_package_approval("dark-wake", 1, PackageApprovalState::Pending, 20)
        .unwrap();
    let original = store.flow_package("dark-wake", 1).unwrap().unwrap();
    for (package, version, hash) in [
        ("other", 1, original.code_hash.as_str()),
        ("dark-wake", 3, original.code_hash.as_str()),
        ("dark-wake", 2, original.code_hash.as_str()),
        ("dark-wake", 1, "wrong-hash"),
    ] {
        assert!(!store
            .set_pending_flow_package_error(package, version, hash, Some("package_get_mismatch"))
            .unwrap());
        assert_eq!(
            store.flow_package("dark-wake", 1).unwrap().unwrap(),
            original
        );
    }
    assert!(store
        .set_pending_flow_package_error(
            "dark-wake",
            1,
            &original.code_hash,
            Some("package_get_mismatch")
        )
        .unwrap());
    let mut expected = original.clone();
    expected.last_error = Some("package_get_mismatch".into());
    assert_eq!(
        store.flow_package("dark-wake", 1).unwrap().unwrap(),
        expected
    );
    assert!(store
        .set_pending_flow_package_error("dark-wake", 1, &original.code_hash, None)
        .unwrap());
    assert_eq!(
        store.flow_package("dark-wake", 1).unwrap().unwrap(),
        original
    );
    for state in [
        PackageApprovalState::Approved,
        PackageApprovalState::Declined,
        PackageApprovalState::Revoked,
    ] {
        store
            .set_flow_package_approval("dark-wake", 1, state, 21)
            .unwrap();
        let settled = store.flow_package("dark-wake", 1).unwrap().unwrap();
        assert!(!store
            .set_pending_flow_package_error(
                "dark-wake",
                1,
                &original.code_hash,
                Some("package_get_mismatch")
            )
            .unwrap());
        assert_eq!(
            store.flow_package("dark-wake", 1).unwrap().unwrap(),
            settled
        );
    }
}

#[test]
fn generations_survive_reopen_removal_and_readdition_without_reuse() {
    let (dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    assert_eq!(g, 1);
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap()[0].generation,
        1
    );
    drop(store);
    let store = open(&dir);
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap()[0].generation,
        1
    );
    store
        .record_flow_instance_reply(&id, g, InstanceReply::Applied, 21)
        .unwrap();
    let removed = store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 22)
        .unwrap();
    assert_eq!(removed.generation, 2);
    drop(store);
    let store = open(&dir);
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap(),
        vec![removed.clone()]
    );
    store
        .record_flow_instance_reply(&id, 2, InstanceReply::Applied, 23)
        .unwrap();
    assert!(store
        .flow_instance(&id)
        .unwrap()
        .unwrap()
        .confirmed_version
        .is_none());
    store
        .upsert_flow_instance("dark-wake", AGENT, Some(1), None, 24)
        .unwrap();
    assert_eq!(ensure(&store, &id, 1), 3);
    assert_eq!(store.flow_instances(None).unwrap().len(), 1);
    assert!(store
        .flow_instance(&id)
        .unwrap()
        .unwrap()
        .removed_at_ms
        .is_none());
}

#[test]
fn remove_supersedes_ensure_and_late_replies_cannot_restore_authority() {
    let (_dir, store) = setup();
    register(&store, 1, &["broca"]);
    register(&store, 2, &["cerebellum"]);
    let id = instance(&store);
    let g1 = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(&id, g1, InstanceReply::Applied, 21)
        .unwrap();
    let g2 = ensure(&store, &id, 2);
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 21)
        .unwrap_err()
        .to_string()
        .contains("flow_instance_marker_outstanding"));
    let remove = store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 22)
        .unwrap();
    assert_eq!(remove.generation, g2 + 1);
    let before = store.flow_instance(&id).unwrap().unwrap();
    assert!(before.removed_at_ms.is_some());
    assert!(before.admitted_versions.is_empty());
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    for reply in [
        InstanceReply::Applied,
        InstanceReply::DefinitiveRefusal {
            reason: "package_unknown".into(),
        },
        InstanceReply::GenerationStale {
            current: remove.generation,
        },
        InstanceReply::GenerationConflict,
    ] {
        assert_eq!(
            store
                .record_flow_instance_reply(&id, g2, reply, 25)
                .unwrap(),
            ReplyDisposition::Discarded
        );
        assert_eq!(store.flow_instance(&id).unwrap().unwrap(), before);
    }
    assert!(
        !store
            .flow_package("dark-wake", 2)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    store
        .record_flow_instance_reply(&id, remove.generation, InstanceReply::Applied, 26)
        .unwrap();
    assert!(store
        .flow_instance(&id)
        .unwrap()
        .unwrap()
        .confirmed_version
        .is_none());
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
}

#[test]
fn scopes_isolate_admitted_versions_narrow_on_revocation_and_withdraw_on_remove() {
    let (_dir, store) = setup();
    register(&store, 1, &["broca"]);
    register(&store, 2, &["cerebellum"]);
    let id = instance(&store);
    let g1 = ensure(&store, &id, 1);
    let scope1 = store.flow_instance_scope(&id).unwrap().unwrap();
    assert_eq!(scope1.targets, vec!["broca", prefrontal_core::MODULE_ID]);
    store
        .record_flow_instance_reply(&id, g1, InstanceReply::Applied, 21)
        .unwrap();
    // Publish the desired upgrade before ensuring it, so revoking v1 leaves
    // an approved desired target rather than withdrawing the whole instance.
    store
        .upsert_flow_instance("dark-wake", AGENT, Some(2), None, 22)
        .unwrap();
    let g2 = store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 2 }, 22)
        .unwrap()
        .generation;
    let scope2 = store.flow_instance_scope(&id).unwrap().unwrap();
    assert_eq!(
        scope2.targets,
        vec!["cerebellum", prefrontal_core::MODULE_ID]
    );
    assert_ne!(scope1.scope_ref, scope2.scope_ref);
    let versions = store.flow_instance_scopes_for_test(&id).unwrap();
    assert_eq!(versions.len(), 2);
    assert!(versions.contains(&scope1));
    assert!(versions.contains(&scope2));
    assert_eq!(scope1.scope_epoch, scope2.scope_epoch);
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().admitted_versions,
        vec![1, 2]
    );
    assert_eq!(store.flow_instance_scope(&id).unwrap().unwrap(), scope2);
    store
        .set_flow_package_approval("dark-wake", 1, PackageApprovalState::Revoked, 23)
        .unwrap();
    assert_eq!(
        store.flow_instance_scope(&id).unwrap().unwrap().targets,
        vec!["cerebellum", prefrontal_core::MODULE_ID]
    );
    store
        .record_flow_instance_reply(&id, g2, InstanceReply::Applied, 24)
        .unwrap();
    store
        .set_flow_package_approval("dark-wake", 2, PackageApprovalState::Declined, 25)
        .unwrap();
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    store
        .set_flow_package_approval("dark-wake", 2, PackageApprovalState::Approved, 26)
        .unwrap();
    assert_eq!(
        store.flow_instance_scope(&id).unwrap().unwrap().scope_epoch,
        scope2.scope_epoch + 1
    );
    let remove = store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 27)
        .unwrap();
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    assert!(store
        .flow_instance(&id)
        .unwrap()
        .unwrap()
        .admitted_versions
        .is_empty());
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap(),
        vec![remove]
    );
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
}

#[test]
fn target_limits_apply_per_version_not_to_the_union_of_admitted_versions() {
    let (_dir, store) = setup();
    register(&store, 1, &["a", "b", "c", "d", "e", "f", "g", "h"]);
    register(&store, 2, &["i", "j", "k", "l", "m", "n", "o", "p"]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(&id, g, InstanceReply::Applied, 21)
        .unwrap();
    let first = store.flow_instance_scope(&id).unwrap().unwrap();
    let next = store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 2 }, 22)
        .unwrap();
    assert_eq!(next.generation, g + 1);
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.admitted_versions, vec![1, 2]);
    assert!(row.marker.is_some());
    let scopes = store.flow_instance_scopes_for_test(&id).unwrap();
    assert_eq!(scopes.len(), 2);
    assert!(scopes.contains(&first));
    assert!(scopes.iter().all(|s| s.targets.len() == 9));
    assert_ne!(scopes[0].scope_ref, scopes[1].scope_ref);
}

#[test]
fn replies_converge_at_marker_generation_and_refusals_preserve_uncertain_authority() {
    let (_dir, store) = setup();
    register(&store, 1, &["broca"]);
    register(&store, 2, &["cerebellum"]);
    let id = instance(&store);
    let g1 = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(&id, g1, InstanceReply::Applied, 21)
        .unwrap();
    let g2 = ensure(&store, &id, 2);
    assert_eq!(
        store
            .record_flow_instance_reply(
                &id,
                g2,
                InstanceReply::TransportError {
                    reason: "lost_route".into()
                },
                22
            )
            .unwrap(),
        ReplyDisposition::Outstanding
    );
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap()[0].generation,
        g2
    );
    // Desired state moving back to v1 must not rewrite what basal confirmed.
    store
        .upsert_flow_instance("dark-wake", AGENT, Some(1), None, 23)
        .unwrap();
    store
        .record_flow_instance_reply(&id, g2, InstanceReply::Applied, 24)
        .unwrap();
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().confirmed_version,
        Some(2)
    );
    let g3 = ensure(&store, &id, 1);
    assert_eq!(
        store
            .record_flow_instance_reply(
                &id,
                g3,
                InstanceReply::DefinitiveRefusal {
                    reason: "agent_unknown".into()
                },
                25
            )
            .unwrap(),
        ReplyDisposition::Refused
    );
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.confirmed_version, Some(2));
    assert_eq!(row.generation, g3);
    assert_eq!(row.admitted_versions, vec![1, 2]);
    assert!(row.marker.is_none());
    assert_eq!(row.last_error.as_deref(), Some("agent_unknown"));
    let g4 = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(
            &id,
            g4,
            InstanceReply::DefinitiveRefusal {
                reason: "package_unknown".into(),
            },
            26,
        )
        .unwrap();
    assert!(
        store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .needs_registration
    );
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 27)
        .is_err());
    store
        .set_flow_package_registration_needed("dark-wake", 1, false)
        .unwrap();
    assert_eq!(ensure(&store, &id, 1), g4 + 1);
}

#[test]
fn agent_away_reply_keeps_the_marker_and_records_no_error() {
    let (_dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    let lost = InstanceReply::TransportError {
        reason: "lost_route".into(),
    };
    store.record_flow_instance_reply(&id, g, lost, 21).unwrap();
    assert_eq!(
        store
            .record_flow_instance_reply(&id, g, InstanceReply::AgentAway, 22)
            .unwrap(),
        ReplyDisposition::Outstanding
    );
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.marker.map(|m| m.generation), Some(g));
    assert_eq!(row.generation, g);
    assert_eq!(row.last_error, None);
    assert_eq!(row.confirmed_version, None);
    // The kept marker converges at the same generation once Basal applies it.
    assert_eq!(
        store
            .record_flow_instance_reply(&id, g, InstanceReply::Applied, 23)
            .unwrap(),
        ReplyDisposition::Converged
    );
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().confirmed_version,
        Some(1)
    );
}

#[test]
fn generation_stale_converges_or_supersedes_and_a_repeated_conflict_parks() {
    let (_dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    assert!(store
        .record_flow_instance_reply(&id, g, InstanceReply::GenerationStale { current: 0 }, 21)
        .is_err());
    assert!(store.flow_instance(&id).unwrap().unwrap().marker.is_some());
    assert_eq!(
        store
            .record_flow_instance_reply(&id, g, InstanceReply::GenerationStale { current: g }, 22)
            .unwrap(),
        ReplyDisposition::Converged
    );
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().confirmed_version,
        Some(1)
    );
    let g = ensure(&store, &id, 1);
    assert_eq!(
        store
            .record_flow_instance_reply(&id, g, InstanceReply::GenerationStale { current: 10 }, 23)
            .unwrap(),
        ReplyDisposition::Superseded
    );
    assert!(store
        .outstanding_flow_instance_markers()
        .unwrap()
        .is_empty());
    let next = ensure(&store, &id, 1);
    assert_eq!(next, 11);
    // The first conflict resends the same ensure one generation higher.
    assert_eq!(
        store
            .record_flow_instance_reply(&id, next, InstanceReply::GenerationConflict, 24)
            .unwrap(),
        ReplyDisposition::Resend { generation: 12 }
    );
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap()[0].operation,
        InstanceOp::Ensure { version: 1 }
    );
    // A conflict on that resend parks the row instead of resending again.
    let next = 12;
    assert_eq!(
        store
            .record_flow_instance_reply(&id, next, InstanceReply::GenerationConflict, 24)
            .unwrap(),
        ReplyDisposition::Parked
    );
    let parked = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(parked.last_error.as_deref(), Some("generation_conflict"));
    assert_eq!(parked.marker.as_ref().map(|m| m.generation), Some(next));
    assert_eq!(
        store.resend_parked_flow_instance_conflict(&id, 24).unwrap(),
        None
    );
    assert!(store
        .outstanding_flow_instance_markers()
        .unwrap()
        .is_empty());
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 25)
        .unwrap_err()
        .to_string()
        .contains("generation_conflict"));
    assert_eq!(
        store
            .record_flow_instance_reply(&id, next, InstanceReply::Applied, 26)
            .unwrap(),
        ReplyDisposition::Parked
    );
    assert_eq!(store.flow_instance(&id).unwrap().unwrap(), parked);
}

#[test]
fn a_conflicted_remove_resends_once_past_basal_and_success_clears_the_error() {
    let (_dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(&id, g, InstanceReply::Applied, 21)
        .unwrap();
    let remove = store
        .commit_flow_instance_marker(&id, InstanceOp::Remove, 22)
        .unwrap();
    store
        .record_flow_instance_reply(
            &id,
            remove.generation,
            InstanceReply::TransportError {
                reason: "lost_route".into(),
            },
            23,
        )
        .unwrap();
    let resent = remove.generation + 1;
    assert_eq!(
        store
            .record_flow_instance_reply(
                &id,
                remove.generation,
                InstanceReply::GenerationConflict,
                24
            )
            .unwrap(),
        ReplyDisposition::Resend { generation: resent }
    );
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.generation, resent);
    assert_eq!(row.last_error, None);
    assert_eq!(
        row.marker.map(|m| (m.generation, m.operation)),
        Some((resent, InstanceOp::Remove))
    );
    // A late reply for the conflicted generation no longer moves the row.
    assert_eq!(
        store
            .record_flow_instance_reply(&id, remove.generation, InstanceReply::Applied, 25)
            .unwrap(),
        ReplyDisposition::Discarded
    );
    assert_eq!(
        store
            .record_flow_instance_reply(&id, resent, InstanceReply::Applied, 26)
            .unwrap(),
        ReplyDisposition::Converged
    );
    let row = store.flow_instance(&id).unwrap().unwrap();
    assert_eq!(row.last_error, None);
    assert!(row.marker.is_none());
    assert_eq!(row.confirmed_version, None);
    assert!(store
        .outstanding_flow_instance_markers()
        .unwrap()
        .is_empty());
}

#[test]
fn a_conflict_parked_by_an_older_build_gets_one_resend() {
    let (dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let g = ensure(&store, &id, 1);
    // Older builds parked on the first conflict and never resent.
    Connection::open(dir.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE flow_instance SET last_error='generation_conflict' WHERE flow_id=?1",
            [&id],
        )
        .unwrap();
    assert!(store
        .outstanding_flow_instance_markers()
        .unwrap()
        .is_empty());
    let marker = store
        .resend_parked_flow_instance_conflict(&id, 30)
        .unwrap()
        .expect("a row parked without a resend gets one");
    assert_eq!(marker.generation, g + 1);
    assert_eq!(marker.operation, InstanceOp::Ensure { version: 1 });
    assert_eq!(
        store.outstanding_flow_instance_markers().unwrap(),
        vec![marker.clone()]
    );
    assert_eq!(store.flow_instance(&id).unwrap().unwrap().last_error, None);
    // That resend is the one: a conflict on it parks for good.
    assert_eq!(
        store
            .record_flow_instance_reply(
                &id,
                marker.generation,
                InstanceReply::GenerationConflict,
                31
            )
            .unwrap(),
        ReplyDisposition::Parked
    );
    assert_eq!(
        store.resend_parked_flow_instance_conflict(&id, 32).unwrap(),
        None
    );
    assert_eq!(
        store.flow_instance(&id).unwrap().unwrap().generation,
        marker.generation
    );
}

#[test]
fn overrides_and_conflicts_cannot_ensure_or_keep_scope_authority() {
    let (_dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    assert!(store
        .set_flow_instance_override(&id, InstanceOverride::PinVersion(9), 20)
        .unwrap_err()
        .to_string()
        .contains("pin_version_not_approved"));
    store
        .set_flow_instance_override(&id, InstanceOverride::PinVersion(1), 20)
        .unwrap();
    let g = ensure(&store, &id, 1);
    store
        .record_flow_instance_reply(&id, g, InstanceReply::Applied, 21)
        .unwrap();
    store
        .set_flow_instance_override(&id, InstanceOverride::Disabled, 22)
        .unwrap();
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 23)
        .is_err());
    store
        .set_flow_instance_override(&id, InstanceOverride::Clear, 24)
        .unwrap();
    assert!(store.flow_instance_scope(&id).unwrap().is_some());
    store
        .upsert_flow_instance(
            "dark-wake",
            AGENT,
            Some(1),
            Some("package_version_conflict"),
            25,
        )
        .unwrap();
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
    assert!(store
        .commit_flow_instance_marker(&id, InstanceOp::Ensure { version: 1 }, 26)
        .is_err());
    assert!(store.flow_instance_scope(&id).unwrap().is_none());
}

fn insert_scope(c: &Connection, id: &str, agent: Option<&str>) -> rusqlite::Result<usize> {
    let versioned: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('flow_scope') WHERE name='version')",
        [],
        |r| r.get(0),
    )?;
    if !versioned {
        return c.execute("INSERT INTO flow_scope(flow_id,scope_ref,scope_epoch,agent_id,targets_json) VALUES(?1,lower(hex(randomblob(16))),1,?2,'[]')",params![id,agent]);
    }
    let (version,hash,install_id) = c.query_row("SELECT p.version,p.code_hash,p.install_id FROM flow_package p JOIN flow_instance i ON i.package=p.package WHERE i.flow_id=?1 LIMIT 1",[id],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()?.unwrap_or((1,"0".repeat(64),"unknown".into()));
    c.execute("INSERT INTO flow_scope(flow_id,version,code_hash,install_id,scope_ref,scope_epoch,agent_id,targets_json) VALUES(?1,?2,?3,?4,lower(hex(randomblob(16))),1,?5,'[]')",params![id,version,hash,install_id,agent])
}

#[test]
fn package_scope_triggers_validate_insert_update_and_liveness() {
    let (dir, store) = setup();
    register(&store, 1, &[]);
    let id = instance(&store);
    let c = Connection::open(dir.join("store.db")).unwrap();
    assert!(insert_scope(&c, &id, Some("agent_b")).is_err());
    assert!(insert_scope(&c, "unknown", Some(AGENT)).is_err());
    c.execute(
        "UPDATE flow_instance SET removed_at_ms=NULL WHERE flow_id=?1",
        [&id],
    )
    .unwrap();
    assert!(insert_scope(&c, &id, Some("agent_b")).is_err());
    insert_scope(&c, &id, Some(AGENT)).unwrap();
    assert!(c
        .execute(
            "UPDATE flow_scope SET agent_id='agent_b' WHERE flow_id=?1",
            [&id]
        )
        .is_err());
    c.execute(
        "UPDATE flow_scope SET agent_id=?2 WHERE flow_id=?1",
        params![id, AGENT],
    )
    .unwrap();
    c.execute(
        "UPDATE flow_instance SET removed_at_ms=30 WHERE flow_id=?1",
        [&id],
    )
    .unwrap();
    assert!(c
        .execute(
            "UPDATE flow_scope SET agent_id=?2 WHERE flow_id=?1",
            params![id, AGENT]
        )
        .is_err());
    assert!(c
        .execute("DELETE FROM flow_instance WHERE flow_id=?1", [&id])
        .unwrap_err()
        .to_string()
        .contains("flow_instance_tombstone_required"));
}
