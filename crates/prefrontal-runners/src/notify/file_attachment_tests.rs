use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};

use super::*;

pub const HEAD_REF: &str = "0123456789abcdef0123456789abcdef";

pub fn fixture() -> (
    prefrontal_core_store::ScratchDir,
    AlfonsoCoreStore,
    ScopeStamp,
) {
    let scratch = prefrontal_core_store::ScratchDir::new("notify-file-attachments");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "notify-file-attachments",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Attachment head".into(),
            tag: "head".into(),
            role: AgentRole::Head,
            project_id: Some("notice-project".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::Pi,
                address_json: json!({"v":1,"route":"pi_plugin","session":"head-session",
                    "registration_id":"notice-registration","connection_epoch":1,"generation":0,
                    "project_root":scratch.path(),"project_id":"notice-project"})
                .to_string(),
                epoch: 1,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    rusqlite::Connection::open(scratch.join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
             VALUES (?2,'head',1,'pi',?1,'pi:head-session',0,0)",
            [&agent.agent_id, HEAD_REF],
        )
        .unwrap();
    let scope = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":HEAD_REF,"scope_epoch":1,"kind":"head","owner_authorized":true,
        "attributes":{"agent_id":agent.agent_id}
    }))
    .unwrap();
    (scratch, store, scope)
}

pub fn request(attachments: Value) -> Value {
    json!({"action":"send","severity":"info","title":"Census document",
        "key":"census","attachments":attachments})
}

#[test]
fn notice_missing_path_refuses_without_storing_a_notice() {
    let (scratch, store, scope) = fixture();
    let good = scratch.join("exists.md");
    std::fs::write(&good, b"exists").unwrap();
    let error = call(
        &store,
        Some(&scope),
        &request(json!([good, {"path":scratch.join("missing.md"),"title":"Missing"}])),
        || 100,
    )
    .unwrap_err();
    assert_eq!(error.code, "notice.attachment_unreadable");
    assert!(error.message.contains("Nothing was sent or changed"));
    assert!(store
        .list_user_notices_for_sender("agent", scope.attributes.agent_id.as_deref().unwrap(), 100)
        .unwrap()
        .is_empty());
    assert!(store
        .list_artifacts_for_agent(scope.attributes.agent_id.as_deref().unwrap(), None)
        .unwrap()
        .is_empty());
}

#[test]
fn notice_oversized_path_refuses_and_keeps_previous_notice() {
    let (scratch, store, scope) = fixture();
    let first = call(&store, Some(&scope), &request(json!([])), || 100).unwrap();
    let before = store
        .get_user_notice(first["id"].as_i64().unwrap())
        .unwrap()
        .unwrap();
    store
        .save_module_config("artifacts", &json!({"max_bytes":4}).to_string(), 100)
        .unwrap();
    let path = scratch.join("large.md");
    std::fs::write(&path, b"12345").unwrap();
    let error = call(&store, Some(&scope), &request(json!([path])), || 101).unwrap_err();
    assert_eq!(error.code, "notice.attachment_too_large");
    assert!(error.message.contains("artifacts.max_mb"));
    assert_eq!(store.get_user_notice(before.id).unwrap().unwrap(), before);
}

#[test]
fn notice_relative_path_without_project_refuses_instead_of_using_cwd() {
    let (_scratch, store, mut scope) = fixture();
    let mut row = store
        .session_scope_for_ref(&scope.scope_ref)
        .unwrap()
        .unwrap();
    // The scope is bound to a different session from the head agent's live
    // session, so its project directory cannot be used. Do not fall back to cwd.
    row.bound_session = Some("pi:other-session".into());
    rusqlite::Connection::open(_scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE session_scope SET bound_session=?1 WHERE scope_ref=?2",
            [row.bound_session.as_deref().unwrap(), &scope.scope_ref],
        )
        .unwrap();
    scope.attributes.agent_id = row.agent_id;
    let error = call(
        &store,
        Some(&scope),
        &request(json!(["Cargo.toml"])),
        || 100,
    )
    .unwrap_err();
    assert_eq!(error.code, "notice.attachment_project_required");
}

#[test]
fn notice_client_replay_does_not_reopen_a_deleted_attachment() {
    let (scratch, store, scope) = fixture();
    let path = scratch.join("replay.md");
    std::fs::write(&path, b"copy once").unwrap();
    let mut args = request(json!([path]));
    args["clientId"] = json!("file-send");
    let first = call(&store, Some(&scope), &args, || 100).unwrap();
    std::fs::remove_file(path).unwrap();
    let replay = call(&store, Some(&scope), &args, || {
        panic!("replay must not charge")
    })
    .unwrap();
    assert_eq!(first, replay);
    assert_eq!(
        store
            .list_artifacts_for_agent(scope.attributes.agent_id.as_deref().unwrap(), None)
            .unwrap()
            .len(),
        1
    );
}
