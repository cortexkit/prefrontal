//! `page.bundle {artifact}`: a page opened from the person's artifact list.

use crate::artifacts_v2::{ArtifactCaller, PrivateCopy};
use std::path::Path;

use super::artifact_form::{SOURCE_CHANGED, SOURCE_MISSING, SOURCE_UNAVAILABLE};
use super::fake::FakePageProvider;
use super::tests::Rig;
use super::*;

const NOW: i64 = 1_700_000_000_000;
const PAGE: &[u8] = b"<!doctype html><link rel=stylesheet href=style.css><img src=img/logo.png><img src='img/logo.png'><a href='https://example.com/x'>x</a><a href='#top'>top</a>";
const CSS: &[u8] = b"body { color: #222 }\n";
const LOGO: &[u8] = b"\x89PNG logo";
// The fake provider serves this path without touching disk, but the store
// validates provenance as a native absolute path.
const SOURCE: &str = if cfg!(windows) {
    r"C:\work\site\index.html"
} else {
    "/work/site/index.html"
};

fn listed(rig: &Rig, owner: &str, source: Option<&str>) -> String {
    let (record, _) = PrivateCopy::of(PAGE, u64::MAX)
        .unwrap()
        .publish(
            &rig.store,
            &ArtifactCaller {
                agent_id: owner.into(),
                project_id: None,
            },
            "index.html",
            "text/html",
            source.map(Path::new),
        )
        .unwrap();
    record.artifact_id
}

/// A provider serving the page's folder as AFT does: the entry is reported by
/// its name inside the folder, and its neighbours by their relative paths.
fn folder(entry: &[u8]) -> std::sync::Arc<FakePageProvider> {
    let fake = FakePageProvider::new(&[
        ("index.html", entry),
        ("style.css", CSS),
        ("img/logo.png", LOGO),
    ]);
    fake.mimes.lock().unwrap().extend([
        ("style.css".to_string(), "text/css".to_string()),
        ("img/logo.png".to_string(), "image/png".to_string()),
    ]);
    *fake.entry_as.lock().unwrap() = Some("index.html".into());
    fake
}

fn reads(fake: &FakePageProvider) -> Vec<String> {
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["op"] == OP_READ)
        .map(|(_, request)| request["params"]["path"].as_str().unwrap().to_string())
        .collect()
}

fn omitted(reply: &Value) -> Vec<(String, String)> {
    reply["omitted"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["path"].as_str().unwrap().to_string(),
                item["reason"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_listed_page_collects_the_files_next_to_its_unchanged_source() {
    let rig = Rig::new("page-bundle-artifact-siblings");
    let id = listed(&rig, "head-a", Some(SOURCE));
    let fake = folder(PAGE);
    let reply = rig
        .bundle(&fake, json!({"artifact": id}), NOW)
        .await
        .unwrap();
    assert_eq!(reply["reused"], false);
    assert_eq!(reply["entry"], "index.html");
    assert_eq!(reply["files"], 3);
    assert_eq!(reply["omitted"], json!([]));
    let collect = fake.calls.lock().unwrap()[0].1.clone();
    assert_eq!(collect["op"], OP_COLLECT);
    assert_eq!(
        collect["params"],
        json!({"harness": "opencode", "session": "ses-head", "entry": SOURCE, "limits": limits()})
    );
    // The entry is the sealed artifact's own bytes; only its neighbours are read.
    assert_eq!(reads(&fake), ["img/logo.png", "style.css"]);
    assert_eq!(fake.ops().last().unwrap(), OP_RELEASE);
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(manifest["agent"], "head-a");
    assert_eq!(
        manifest["session"],
        json!({"harness": "opencode", "session": "ses-head"})
    );
    for (path, bytes) in [
        ("index.html", PAGE),
        ("style.css", CSS),
        ("img/logo.png", LOGO),
    ] {
        let file = &manifest["files"][path];
        assert_eq!(
            file["sha256"],
            format!("{:x}", Sha256::digest(bytes)),
            "{path}"
        );
        assert_eq!(
            crate::artifacts_v2::read_core_file(&rig.store, file["artifact"].as_str().unwrap())
                .unwrap(),
            bytes
        );
    }
    let again = rig
        .bundle(&fake, json!({"artifact": id}), NOW + 1)
        .await
        .unwrap();
    assert_eq!(again["reused"], true);
    assert_eq!(again["bundle"], reply["bundle"]);
    assert_eq!(reads(&fake).len(), 2, "a reused bundle reads nothing");
}

#[tokio::test]
async fn a_listed_page_whose_source_changed_or_went_away_is_sealed_alone() {
    let rig = Rig::new("page-bundle-artifact-source-gone");
    let id = listed(&rig, "head-a", Some(SOURCE));
    let changed = folder(b"<!doctype html><p>edited since</p>");
    let reply = rig
        .bundle(&changed, json!({"artifact": id}), NOW)
        .await
        .unwrap();
    assert_eq!(reply["files"], 1);
    assert_eq!(reply["entry"], "index.html");
    assert_eq!(
        omitted(&reply),
        [
            ("style.css".to_string(), SOURCE_CHANGED.to_string()),
            ("img/logo.png".to_string(), SOURCE_CHANGED.to_string()),
        ]
    );
    assert!(reads(&changed).is_empty());
    assert_eq!(changed.ops(), [OP_COLLECT, OP_RELEASE]);
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(
        manifest["files"]["index.html"]["sha256"],
        format!("{:x}", Sha256::digest(PAGE))
    );

    let gone = folder(PAGE);
    *gone.collect_refusal.lock().unwrap() = Some(refusal_with(
        "entry_unreadable",
        "index.html does not exist",
        json!({"reason": "missing"}),
    ));
    let reply = rig
        .bundle(&gone, json!({"artifact": id}), NOW)
        .await
        .unwrap();
    assert_eq!(
        omitted(&reply),
        [
            ("style.css".to_string(), SOURCE_MISSING.to_string()),
            ("img/logo.png".to_string(), SOURCE_MISSING.to_string()),
        ]
    );
}

#[tokio::test]
async fn a_listed_page_with_nothing_to_read_through_is_sealed_alone_and_reused() {
    let rig = Rig::new("page-bundle-artifact-alone");
    let fake = folder(PAGE);
    let unrecorded = listed(&rig, "head-a", None);
    let reply = rig
        .bundle(&fake, json!({"artifact": unrecorded}), NOW)
        .await
        .unwrap();
    assert_eq!(
        omitted(&reply),
        [
            ("style.css".to_string(), SOURCE_MISSING.to_string()),
            ("img/logo.png".to_string(), SOURCE_MISSING.to_string()),
        ],
        "remote and in-page references are not files next to the page"
    );
    assert!(fake.ops().is_empty(), "no source path, nothing to collect");
    let again = rig
        .bundle(&fake, json!({"artifact": unrecorded}), NOW)
        .await
        .unwrap();
    assert_eq!(again["reused"], true);
    assert_eq!(again["bundle"], reply["bundle"]);

    let sessionless = listed(&rig, "agent-without-session", Some(SOURCE));
    let reply = rig
        .bundle(&fake, json!({"artifact": sessionless}), NOW)
        .await
        .unwrap();
    assert_eq!(omitted(&reply)[0].1, SOURCE_UNAVAILABLE);
    assert!(fake.ops().is_empty());
    let manifest = rig.manifest(reply["bundle"].as_str().unwrap());
    assert_eq!(manifest["agent"], "agent-without-session");
    assert_eq!(manifest["entry"], "index.html");
    assert_eq!(manifest["files"].as_object().unwrap().len(), 1);
    assert!(manifest["files"]["index.html"]["artifact"].is_string());

    let unserved = listed(&rig, "head-a", Some(SOURCE));
    fake.modules.lock().unwrap().clear();
    let reply = rig
        .bundle(&fake, json!({"artifact": unserved}), NOW)
        .await
        .unwrap();
    assert_eq!(omitted(&reply)[0].1, SOURCE_UNAVAILABLE);
}

#[tokio::test]
async fn a_busy_provider_refuses_as_it_does_for_the_path_form() {
    let rig = Rig::new("page-bundle-artifact-busy");
    let id = listed(&rig, "head-a", Some(SOURCE));
    let fake = folder(PAGE);
    *fake.collect_refusal.lock().unwrap() = Some(ErrorBody::new("busy", "try again"));
    let error = rig
        .bundle(&fake, json!({"artifact": id}), NOW)
        .await
        .unwrap_err();
    assert_eq!(error.code, "busy");
}

#[tokio::test]
async fn a_listed_artifact_that_is_not_a_page_or_does_not_exist_is_refused() {
    let rig = Rig::new("page-bundle-artifact-refusals");
    let fake = folder(PAGE);
    let style = rig.attachment("head-a", "style.css", "text/css", CSS);
    let not_html = rig
        .bundle(&fake, json!({"artifact": style}), NOW)
        .await
        .unwrap_err();
    assert_eq!(not_html.code, "entry_not_html");
    assert_eq!(not_html.detail, Some(json!({"artifact": style})));
    let unknown = rig
        .bundle(&fake, json!({"artifact": "art_00000000000000ff"}), NOW)
        .await
        .unwrap_err();
    assert_eq!(unknown.code, "artifact_not_found");
    for params in [
        json!({"artifact": "0"}),
        json!({"artifact": style, "path": "index.html"}),
        json!({"artifact": style, "harness": "opencode"}),
    ] {
        let error = rig.bundle(&fake, params.clone(), NOW).await.unwrap_err();
        assert_eq!(error.code, "invalid_request", "{params}");
    }
    assert!(fake.ops().is_empty());
    assert!(request_needs_operator(&json!({"artifact": style})));
    assert!(!request_needs_operator(
        &json!({"ask": "a", "artifact": style})
    ));
}
