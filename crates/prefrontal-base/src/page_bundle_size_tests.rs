//! `page.bundle` decides by a file's recorded size before it reads the file.

use super::fake::FakePageProvider;
use super::tests::Rig;
use super::*;
use prefrontal_core_store::{ArtifactKind, CreateArtifact};

const NOW: i64 = 1_700_000_000_000;

/// The record of a sealed file whose bytes are not stored, so that any attempt
/// to read it fails with `artifact_not_found`.
fn recorded_only(rig: &Rig, title: &str, mime: &str, size: i64) -> String {
    rig.store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "head-a".into(),
            project_id: None,
            title: title.into(),
            mime: mime.into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some(format!("{size:064x}")),
            byte_count: Some(size),
            url: None,
            source_path: None,
            staged_from: None,
            declared_size: None,
            created_at: NOW,
            sealed_at: Some(NOW),
        })
        .unwrap()
        .artifact_id
}

#[tokio::test]
async fn a_page_over_the_limit_is_refused_without_reading_it() {
    let rig = Rig::new("page-bundle-size-entry");
    let fake = FakePageProvider::new(&[]);
    let limit = limits()["entry_max_bytes"].as_i64().unwrap();
    for (size, code) in [
        (limit + 1, "entry_too_large"),
        (limit, "artifact_not_found"),
    ] {
        let page = recorded_only(&rig, "report.html", "text/html", size);
        let ask = rig.ask("ses-head", &[], &[page.as_str()]);
        for params in [
            json!({"artifact": page}),
            json!({"ask": ask, "artifact": page}),
        ] {
            let error = rig.bundle(&fake, params.clone(), NOW).await.unwrap_err();
            assert_eq!(error.code, code, "{size} bytes: {params}");
        }
    }
}

#[tokio::test]
async fn an_attachment_over_the_limit_is_left_out_without_reading_it() {
    let rig = Rig::new("page-bundle-size-sibling");
    let fake = FakePageProvider::new(&[]);
    let film = recorded_only(&rig, "film.mp4", "video/mp4", MAX_FILE_BYTES as i64 + 1);
    let page: &[u8] = b"<!doctype html><video src=film.mp4></video>";
    let ask = rig.ask(
        "ses-head",
        &[("report.html", "text/html", page)],
        &[film.as_str()],
    );
    let reply = rig
        .bundle(&fake, json!({"ask": ask, "artifact": "0"}), NOW)
        .await
        .unwrap();
    assert_eq!(reply["files"], 1);
    assert_eq!(
        reply["omitted"],
        json!([{"path": "film.mp4", "reason": "over_file_limit"}])
    );
}

#[tokio::test]
async fn a_large_page_with_its_pictures_inside_opens_and_lists_nothing_missing() {
    let rig = Rig::new("page-bundle-size-pictures");
    let fake = FakePageProvider::new(&[]);
    let picture = "A".repeat(4 * 1024 * 1024);
    let page = format!(
        "<!doctype html><style>body{{background:url(data:image/png;base64,{picture})}}</style>\
         <img src=\"data:image/png;base64,{picture}\"><img src=missing.png>"
    );
    let stored = crate::artifacts_v2::store_core_file(
        &rig.store,
        "head-a",
        "report.html",
        "text/html",
        page.as_bytes(),
    )
    .unwrap();
    let ask = rig.ask("ses-head", &[], &[stored.as_str()]);
    let reply = rig
        .bundle(&fake, json!({"ask": ask, "artifact": stored}), NOW)
        .await
        .unwrap();
    assert_eq!(reply["files"], 1);
    assert_eq!(reply["omitted"].as_array().unwrap().len(), 1);
    assert_eq!(reply["omitted"][0]["path"], "missing.png");
}
