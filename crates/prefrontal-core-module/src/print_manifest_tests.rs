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
        .any(|kind| kind["name"] == "session.subscribe" && kind["kind"] == "stream"));
}

#[tokio::test]
async fn retired_persona_ops_are_absent_from_manifest_handles_and_dispatch() {
    let advertised = served_operations();
    let kinds = crate::printed_manifest::printed_operation_kinds();
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let manager = &state.manager;
    for method in [
        "persona.seat_invite",
        "persona.seat_dismiss",
        "persona.reference_get",
        "session.room_seat",
    ] {
        assert!(advertised.iter().all(|op| op.name != method), "{method}");
        assert!(kinds.iter().all(|op| op.name != method), "{method}");
        assert!(!ManagerRuntime::handles(method), "{method}");
        assert_eq!(
            manager
                .dispatch(method, serde_json::json!({}))
                .await
                .unwrap_err()
                .code,
            "unknown_method",
            "{method}"
        );
    }
}

#[tokio::test]
async fn retired_agent_assertion_public_key_is_unknown_on_a_bound_route() {
    use subc_client_rs::test_support::{FrameType, ModuleHarness};

    let method = "agent.assertion_public_key";
    assert!(served_operations().iter().all(|op| op.name != method));
    assert!(crate::printed_manifest::printed_operation_kinds()
        .iter()
        .all(|op| op.name != method));
    let (handler, _) = bind_identity_tests::initialized_handler_at();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            949,
            "runner",
            "retired-assertion",
        ))
        .await;
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Error);
    let error: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error["code"], "unknown_method", "{error}");
    module.shutdown().await;
}
