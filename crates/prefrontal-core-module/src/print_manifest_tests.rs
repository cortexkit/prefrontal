use super::*;

#[test]
fn provenance_reports_protocol_version_and_clean_build_revision() {
    let provenance = subc_protocol::manifest::build_provenance_from_source(
        BuildGitShaSource::Git {
            revision: "0123456789abcdef0123456789abcdef01234567",
            tree_state: GitTreeState::Clean,
        },
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        provenance.wire_crate_version.as_deref(),
        Some(subc_protocol::SUBC_PROTOCOL_CRATE_VERSION)
    );
    assert_eq!(
        provenance.build_git_sha.as_deref(),
        Some("0123456789abcdef0123456789abcdef01234567")
    );

    let dirty = subc_protocol::manifest::build_provenance_from_source(
        BuildGitShaSource::Git {
            revision: "0123456789abcdef0123456789abcdef01234567",
            tree_state: GitTreeState::Dirty,
        },
        None,
        None,
    )
    .unwrap();
    assert_eq!(dirty.build_git_sha, None);
    assert_eq!(
        dirty.build_git_sha_absence_reason,
        Some(subc_protocol::manifest::BuildGitShaAbsenceReason::DeclinedDirty)
    );
}

#[test]
fn print_manifest_carries_the_whole_manifest_and_the_operation_kinds() {
    let printed: Value =
        serde_json::from_str(&printed_manifest_json("print-manifest-test").unwrap()).unwrap();
    let object = printed.as_object().expect("printed manifest is an object");
    assert_eq!(
        object.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["manifest", "operation_kinds"]
    );

    // The whole manifest HELLO declares, not a projection of it.
    let printed_manifest = &printed["manifest"];
    assert_eq!(
        printed_manifest,
        &serde_json::to_value(manifest(
            "print-manifest-test",
            &ProjectsRegistryConfig::from_startup_env(Path::new(""))
        ))
        .unwrap()
    );
    assert_eq!(printed_manifest["module_id"], "print-manifest-test");
    assert_eq!(printed_manifest["display_name"], "Agent Coordination");
    assert_eq!(
        printed_manifest["provenance"]["wire_crate_version"],
        subc_protocol::SUBC_PROTOCOL_CRATE_VERSION
    );
    assert!(printed_manifest["provenance"].is_object());
    // Development builds omit Git facts; deployment supplies an explicit revision
    // and tracked-file dirty flag to the build script.
    if env!("PREFRONTAL_BUILD_GIT_SHA") == "unknown" {
        assert!(printed_manifest["provenance"]["build_git_sha"].is_null());
        assert_eq!(
            printed_manifest["provenance"]["build_git_sha_absence_reason"],
            "never_derived"
        );
    } else if env!("PREFRONTAL_BUILD_GIT_DIRTY") == "true" {
        assert!(printed_manifest["provenance"]["build_git_sha"].is_null());
        assert_eq!(
            printed_manifest["provenance"]["build_git_sha_absence_reason"],
            "declined_dirty"
        );
    } else {
        assert_eq!(
            printed_manifest["provenance"]["build_git_sha"],
            env!("PREFRONTAL_BUILD_GIT_SHA")
        );
    }
    assert_eq!(
        printed_manifest["provenance"]["build_lock_digest"]
            .as_str()
            .map(str::len),
        Some(64)
    );
    let requires = printed_manifest["capabilities"]["requires"]
        .as_array()
        .expect("capability requirements printed");
    assert!(
        requires
            .iter()
            .any(|need| need["capability"]
                == crate::manifest_capabilities::PROJECT_IDENTITY_CAPABILITY),
        "{requires:?}"
    );
    assert!(printed_manifest["bindings"]["storage"].is_object());
    let provides = printed_manifest["provides"]
        .as_array()
        .expect("provider roles printed");
    assert_eq!(provides.len(), 4, "manager, tools, catalog, agent data");
    assert!(
        printed_manifest
            .to_string()
            .contains("\"sub_supervises\":true"),
        "tool-provider role printed: {printed_manifest}"
    );

    // The op-kinds list the generator reads: every served operation,
    // sorted, with the streaming handlers marked.
    let kinds = printed["operation_kinds"].as_array().unwrap();
    assert_eq!(kinds.len(), served_operations().len());
    let names = kinds
        .iter()
        .map(|kind| kind["name"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);
    assert!(kinds
        .iter()
        .any(|kind| kind["name"] == "rooms.watch_for_user" && kind["kind"] == "stream"));
}

#[test]
fn manifest_pins_registry_operation_kinds() {
    use std::collections::BTreeSet;

    let rows: Vec<_> = served_operations()
        .into_iter()
        .filter(|op| agent_registry_ops::handles(&op.name))
        .collect();
    assert_eq!(rows.len(), 16);
    let queries = rows
        .iter()
        .filter(|op| op.kind == ManagementOperationKind::Query)
        .map(|op| op.name.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        queries,
        BTreeSet::from([
            "agent.avatar_read",
            "agent.github_identity",
            "agent.list",
            "agent.peer_roster",
            "agent.resolve",
            "agent.resolve_name",
        ])
    );
    assert_eq!(
        rows.iter()
            .filter(|op| op.kind == ManagementOperationKind::Mutate)
            .count(),
        10
    );
    assert!(rows
        .iter()
        .any(|op| op.name == "agent.import" && op.kind == ManagementOperationKind::Mutate));
}

#[test]
fn manifest_pins_persona_and_policy_operation_kinds() {
    use persona::wire::{
        OP_ACTIVE_REVISION, OP_CHECK, OP_FLUSH, OP_MATERIAL, OP_RENDER, OP_ROLLBACK,
    };
    use prefrontal_base::policy_ops::{OP_LIST, OP_RESOLVE, OP_SET};
    use ManagementOperationKind::{Mutate, Query};

    let printed: Value =
        serde_json::from_str(&printed_manifest_json(DEFAULT_MODULE_ID).unwrap()).unwrap();
    let provides = printed["manifest"]["provides"].as_array().unwrap();
    let tools = provides
        .iter()
        .find(|role| role["role"] == "tool_provider")
        .unwrap()["tools"]
        .as_array()
        .unwrap();
    let served = served_operations();
    for (name, kind) in [
        (OP_RENDER, Query),
        (OP_CHECK, Query),
        (OP_ACTIVE_REVISION, Query),
        (OP_FLUSH, Mutate),
        (OP_ROLLBACK, Mutate),
        (OP_RESOLVE, Query),
        (OP_LIST, Query),
        (OP_SET, Mutate),
    ] {
        let rows: Vec<_> = served.iter().filter(|op| op.name == name).collect();
        assert_eq!(rows.len(), 1, "{name}");
        assert_eq!(rows[0].kind, kind, "{name}");
        assert!(!tools.iter().any(|tool| tool["name"] == name), "{name}");
    }
    assert!(!served
        .iter()
        .any(|op| matches!(op.name.as_str(), OP_MATERIAL | "policy.revision_bump")));
}
