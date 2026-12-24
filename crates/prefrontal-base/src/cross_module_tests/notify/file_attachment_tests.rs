use crate::artifacts_v2;
use crate::artifacts_v2::ArtifactCaller;
use crate::notify::file_attachment_tests::{fixture, request};
use crate::notify::*;
use base64::Engine;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::scope::ScopeStamp;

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
