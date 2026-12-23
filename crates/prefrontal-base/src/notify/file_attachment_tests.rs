use base64::Engine;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};

use super::*;
use crate::artifacts_v2::{self, ArtifactCaller};

fn fixture() -> (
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
            [&agent.agent_id, super::tests::HEAD_REF],
        )
        .unwrap();
    let scope = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":super::tests::HEAD_REF,"scope_epoch":1,"kind":"head","owner_authorized":true,
        "attributes":{"agent_id":agent.agent_id}
    }))
    .unwrap();
    (scratch, store, scope)
}

fn request(attachments: Value) -> Value {
    json!({"action":"send","severity":"info","title":"Census document",
        "key":"census","attachments":attachments})
}

fn stored(store: &AlfonsoCoreStore, id: i64) -> Value {
    serde_json::from_str(
        store
            .get_user_notice(id)
            .unwrap()
            .unwrap()
            .attachments
            .as_deref()
            .unwrap(),
    )
    .unwrap()
}

fn caller(scope: &ScopeStamp) -> ArtifactCaller {
    ArtifactCaller {
        agent_id: scope.attributes.agent_id.clone().unwrap(),
        project_id: Some("notice-project".into()),
    }
}

#[test]
fn notice_path_is_copied_into_readable_artifact_and_inventory_on_send_and_update() {
    let (scratch, store, scope) = fixture();
    let path = scratch.join("census.md");
    let snapshots = [b"first census\n".as_slice(), b"updated census\n".as_slice()];
    let mut notice_id = None;
    let mut artifact_ids = Vec::new();
    for (index, bytes) in snapshots.into_iter().enumerate() {
        std::fs::write(&path, bytes).unwrap();
        // Exercise both absolute and project-relative paths on the same keyed notice.
        let selector = if index == 0 {
            path.to_string_lossy().into_owned()
        } else {
            "census.md".into()
        };
        let reply = call(
            &store,
            Some(&scope),
            &request(json!([{"path":selector,"title":"Census","mime":"text/markdown"}])),
            || 100 + index as i64,
        )
        .unwrap();
        let id = reply["id"].as_i64().unwrap();
        assert_eq!(
            reply["outcome"],
            if index == 0 { "created" } else { "updated" }
        );
        assert_eq!(*notice_id.get_or_insert(id), id);
        let attachments = stored(&store, id);
        let artifact_id = attachments[0]["artifact_id"]
            .as_str()
            .expect("notice must store an artifact id, not a path");
        assert!(prefrontal_core_store::valid_artifact_id(artifact_id));
        assert_eq!(
            attachments,
            json!([{"artifact_id":artifact_id,"title":"Census"}])
        );
        std::fs::remove_file(&path).unwrap();
        let list = crate::notice_app::call(&store, "notice.list", &json!({}), 102).unwrap();
        assert_eq!(list["notices"][0]["attachments"], attachments);
        let read = artifacts_v2::dispatch(
            artifacts_v2::OP_READ,
            json!({"artifact_id":artifact_id,"offset":0}),
            &store,
            &caller(&scope),
        )
        .unwrap();
        assert_eq!(read["sealed"], true);
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(read["content_b64"].as_str().unwrap())
                .unwrap(),
            bytes
        );
        artifact_ids.push(artifact_id.to_owned());
    }
    let inventory = crate::content_lists::dispatch(
        crate::content_lists::OP_ARTIFACT_LIST,
        json!({"agentId":scope.attributes.agent_id}),
        &store,
        true,
    )
    .unwrap();
    assert_eq!(inventory["items"].as_array().unwrap().len(), 2);
    for artifact_id in artifact_ids {
        let record = inventory["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|record| record["artifact_id"] == artifact_id)
            .unwrap();
        assert_eq!(
            record["owner_agent_id"],
            scope.attributes.agent_id.as_deref().unwrap()
        );
        assert_eq!(record["project_id"], "notice-project");
        assert_eq!(
            record["sourcePath"],
            std::fs::canonicalize(scratch.path())
                .unwrap()
                .join("census.md")
                .to_string_lossy()
                .as_ref()
        );
    }
}

#[test]
fn notice_path_without_a_mime_is_stored_with_the_type_its_extension_names() {
    // Agents attach screenshots and pages by path alone; the apps open an
    // attachment by its stored type, so it must not fall back to octet-stream.
    let (scratch, store, scope) = fixture();
    for (name, bytes) in [
        ("shot.webp", b"RIFF\0\0\0\0WEBPVP8 ".as_slice()),
        ("page.html", b"<p>hi</p>"),
    ] {
        std::fs::write(scratch.join(name), bytes).unwrap();
    }
    let reply = call(
        &store,
        Some(&scope),
        &request(json!(["shot.webp", {"path":"page.html"}])),
        || 100,
    )
    .unwrap();
    let attachments = stored(&store, reply["id"].as_i64().unwrap());
    let inventory = crate::content_lists::dispatch(
        crate::content_lists::OP_ARTIFACT_LIST,
        json!({"agentId":scope.attributes.agent_id}),
        &store,
        true,
    )
    .unwrap();
    let mime = |index: usize| {
        let id = attachments[index]["artifact_id"].as_str().unwrap();
        inventory["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|record| record["artifact_id"] == id)
            .unwrap()["mime"]
            .clone()
    };
    assert_eq!(mime(0), "image/webp");
    assert_eq!(mime(1), "text/html");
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
fn notice_urls_and_artifact_ids_pass_unchanged() {
    let (_scratch, store, scope) = fixture();
    let attachments = json!(["https://example.com/census", "art_0123456789abcdef",
        {"url":"https://example.com/report","title":"Report","mime":"text/html"},
        {"artifact_id":"art_fedcba9876543210"}]);
    let reply = call(&store, Some(&scope), &request(attachments.clone()), || 100).unwrap();
    assert_eq!(stored(&store, reply["id"].as_i64().unwrap()), attachments);
    let list = crate::notice_app::call(&store, "notice.list", &json!({}), 100).unwrap();
    assert_eq!(
        list["notices"][0]["attachments"],
        json!([
        {"url":"https://example.com/census"}, {"artifact_id":"art_0123456789abcdef"},
        {"url":"https://example.com/report","title":"Report","mime":"text/html"},
        {"artifact_id":"art_fedcba9876543210"}])
    );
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
