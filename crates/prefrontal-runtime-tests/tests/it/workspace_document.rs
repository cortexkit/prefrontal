#[path = "../../../prefrontal-core-module/tests/support/workspace_document_fixture.rs"]
mod fixture;

use fixture::{Fixture, DOCUMENT};
use prefrontal_core_module::{
    persona::workspace_prompt::{
        install_enumeration, workspace_prompt_path, WorkspacePromptRefusal,
    },
    projects_consumer::{DisabledProjectsConsumer, SharedProjectsConsumer},
    workspace_document::{self, OP},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subc_protocol::Principal;

#[tokio::test]
async fn all_states_preserve_core_document_and_read_current_file() {
    let fixture = Fixture::new();
    let projects =
        SharedProjectsConsumer::new(Arc::new(fixture::Authority(fixture.enumeration.clone())));
    let served = workspace_document::read(&projects, json!({"workspace_id":"ws_served"}))
        .await
        .unwrap();
    assert_eq!(
        served,
        json!({
            "state":"served", "workspace_id":"ws_served", "root":fixture.root("served"),
            "digest":format!("{:x}", Sha256::digest(DOCUMENT.as_bytes())),
            "audience":["athena", "head", "mason", "oneshot", "sidekick", "spec"],
            "body":"# Shared guidance\n\nKeep the workspace rules.",
        })
    );
    for state in ["no_root", "no_file", "refused"] {
        let reply =
            workspace_document::read(&projects, json!({"workspace_id":format!("ws_{state}")}))
                .await
                .unwrap();
        let expected = match state {
            "no_root" => json!({"state":state,"workspace_id":"ws_no_root"}),
            "no_file" => {
                json!({"state":state,"workspace_id":"ws_no_file","root":fixture.root(state)})
            }
            _ => {
                json!({"state":state,"workspace_id":"ws_refused","root":fixture.root(state),"code":"workspace_prompt_missing_front_matter","message":WorkspacePromptRefusal::MissingFrontMatter.message()})
            }
        };
        assert_eq!(reply, expected);
    }
    let path = workspace_prompt_path(&fixture.root("served"));
    std::fs::write(&path, "---\naudience: [head]\n---\nChanged guidance.\n").unwrap();
    let changed = workspace_document::read(&projects, json!({"workspace_id":"ws_served"}))
        .await
        .unwrap();
    assert_eq!(changed["body"], "Changed guidance.");
    assert_ne!(changed["digest"], served["digest"]);
    std::fs::write(&path, "refused now").unwrap();
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"ws_served"}))
            .await
            .unwrap()["state"],
        "refused"
    );
    std::fs::remove_file(path).unwrap();
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"ws_served"}))
            .await
            .unwrap()["state"],
        "no_file"
    );
    assert!(prefrontal_core_module::manager_runtime::ManagerRuntime::handles(OP));
}

#[tokio::test]
async fn rejects_invalid_params_and_unknown_workspace() {
    let fixture = Fixture::new();
    let projects =
        SharedProjectsConsumer::new(Arc::new(fixture::Authority(fixture.enumeration.clone())));
    for params in [
        json!(null),
        json!([]),
        json!({}),
        json!({"workspace_id":null}),
        json!({"workspace_id":3}),
        json!({"workspace_id":" \n\t"}),
        json!({"workspace_id":"ws_served","root":"/spoof"}),
    ] {
        assert_eq!(
            workspace_document::read(&projects, params.clone())
                .await
                .unwrap_err()
                .code,
            "invalid_params",
            "{params}"
        );
    }
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"missing"}))
            .await
            .unwrap_err()
            .code,
        "unknown_workspace"
    );
}

#[tokio::test]
async fn failed_enumeration_retains_known_roots_but_never_claims_an_unknown_workspace() {
    let fixture = Fixture::new();
    install_enumeration(&fixture.enumeration);
    let projects = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"ws_served"}))
            .await
            .unwrap()["state"],
        "served"
    );
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"missing"}))
            .await
            .unwrap_err()
            .code,
        "workspace_index_unavailable"
    );
}

#[tokio::test]
async fn cold_unavailable_enumeration_is_retryable_not_unknown() {
    let projects = SharedProjectsConsumer::new(Arc::new(DisabledProjectsConsumer));
    assert_eq!(
        workspace_document::read(&projects, json!({"workspace_id":"missing"}))
            .await
            .unwrap_err()
            .code,
        "workspace_index_unavailable"
    );
}

#[test]
fn admits_only_magic_context_management_and_local_operator() {
    let magic = Principal::Reserved {
        module_id: "magic-context".into(),
    };
    assert!(workspace_document::authorize(Some(&magic), true, false).is_ok());
    assert!(workspace_document::authorize(Some(&Principal::Direct), true, true).is_ok());
    for principal in [
        None,
        Some(Principal::Direct),
        Some(Principal::Unverified),
        Some(Principal::Reserved {
            module_id: "other".into(),
        }),
        Some(Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        }),
        Some(Principal::Reserved {
            module_id: "callosum".into(),
        }),
    ] {
        assert_eq!(
            workspace_document::authorize(principal.as_ref(), true, false)
                .unwrap_err()
                .code,
            "unauthorized_caller",
            "{principal:?}"
        );
    }
    assert_eq!(
        workspace_document::authorize(Some(&magic), false, false)
            .unwrap_err()
            .code,
        "unauthorized_caller"
    );
}
