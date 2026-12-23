//! `page.bundle` against the reply frames AFT's real handlers produced
//! (`test-vectors/aft-page-collect-v1/frames`), replayed byte for byte, with
//! the page files those frames describe (`.../site`).

use super::fake::{
    aft_frame, aft_frame_names, aft_frames_named, aft_site_file, check_aft_site_files,
    AftFrameProvider,
};
use super::tests::Rig;
use super::*;

const NOW: i64 = 1_700_000_000_000;

fn request(entry: &str) -> Value {
    json!({"harness": "opencode", "session": "ses-head", "path": entry})
}

fn manifest(rig: &Rig, reply: &Value) -> Value {
    serde_json::from_slice(
        &crate::artifacts_v2::read_core_file(&rig.store, reply["bundle"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap()
}

fn sorted_keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    keys
}

#[test]
fn every_aft_frame_rebuilds_to_its_recorded_bytes_and_the_page_files_match() {
    let names = aft_frame_names();
    assert!(
        !aft_frames_named("collect-refused-").is_empty(),
        "{names:?}"
    );
    assert!(!aft_frames_named("read-refused-").is_empty(), "{names:?}");
    for name in &names {
        let frame = aft_frame(name);
        let op = frame.request_body["op"].as_str().unwrap();
        if frame.binary() {
            assert_eq!(op, OP_READ, "{name}: only page.read answers in binary");
            continue;
        }
        // Every JSON reply is AFT's management envelope; refusals are ordinary
        // replies whose data is {code, message, detail}.
        let body = frame.json();
        assert_eq!(body["op"], op, "{name}");
        match body["status"].as_str() {
            Some("ok") => assert!(body["data"].is_object(), "{name}"),
            Some("error") => {
                assert_eq!(
                    sorted_keys(&body["data"]),
                    ["code", "detail", "message"],
                    "{name}"
                );
                assert!(json_reply(op, Ok(frame.reply())).is_err(), "{name}");
            }
            other => panic!("{name}: status {other:?}"),
        }
    }
    check_aft_site_files();
}

#[tokio::test]
async fn bundle_from_aft_frames_reads_every_file_seals_and_releases() {
    let rig = Rig::new("page-bundle-aft-seal");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    let collected = aft.collected();
    let entry = aft.entry();
    let reply = rig.bundle(&aft, request(&entry), NOW).await.unwrap();
    let files = collected["files"].as_array().unwrap();
    assert_eq!(reply["reused"], false);
    // AFT names files relative to the entry's folder, the entry included.
    assert_eq!(entry, "site/index.html");
    assert_eq!(reply["entry"], "index.html");
    assert_eq!(reply["files"], files.len());
    assert_eq!(
        reply["bytes"],
        files
            .iter()
            .map(|file| file["size"].as_u64().unwrap())
            .sum::<u64>()
    );
    assert_eq!(reply["omitted"], collected["omitted"]);
    let manifest = manifest(&rig, &reply);
    assert_eq!(manifest["entry"], "index.html");
    assert_eq!(manifest["omitted"], collected["omitted"]);
    assert_eq!(manifest["files"].as_object().unwrap().len(), files.len());
    for file in files {
        let path = file["path"].as_str().unwrap();
        let sealed = &manifest["files"][path];
        assert_eq!(sealed["sha256"], file["sha256"], "{path}");
        assert_eq!(sealed["size"], file["size"], "{path}");
        assert_eq!(sealed["mime"], file["mime"], "{path}");
        assert_eq!(
            crate::artifacts_v2::read_core_file(&rig.store, sealed["artifact"].as_str().unwrap())
                .unwrap(),
            aft_site_file(&format!("site/{path}")),
            "{path}"
        );
    }

    // Core's requests carry the fields AFT's captured requests carry.
    let calls = aft.calls.lock().unwrap().clone();
    let collect_frame = aft_frame("collect-bundle-with-omitted");
    assert_eq!(
        sorted_keys(&calls[0].1["params"]),
        sorted_keys(&collect_frame.request_body["params"])
    );
    assert_eq!(calls[0].1["params"]["entry"], entry);
    let read_frame = aft_frame("read-bytes");
    let reads: Vec<&Value> = calls
        .iter()
        .filter(|(_, call)| call["op"] == OP_READ)
        .map(|(_, call)| &call["params"])
        .collect();
    assert_eq!(reads.len(), files.len());
    for read in &reads {
        assert_eq!(read["snapshot"], collected["snapshot"]);
        for key in sorted_keys(&read_frame.request_body["params"]) {
            assert!(read.get(&key).is_some(), "page.read lacks {key}: {read}");
        }
    }
    // The one file AFT captured a whole read of is asked for the same way.
    let logo = reads
        .iter()
        .find(|read| read["path"] == read_frame.request_body["params"]["path"])
        .unwrap();
    assert_eq!(logo["offset"], 0);
    assert_eq!(logo["length"], read_frame.body.len());
    let (_, release) = calls.last().unwrap();
    assert_eq!(release["op"], OP_RELEASE);
    assert_eq!(
        release["params"]["snapshot"],
        aft_frame("release").request_body["params"]["snapshot"]
    );
    assert_eq!(rig.artifacts(), files.len() + 1);
}

/// Every successful collect frame seals, and its omissions reach the manifest
/// exactly as AFT listed them. The expected reasons come only from the frames.
#[tokio::test]
async fn every_aft_page_seals_with_its_omissions_copied_into_the_manifest() {
    let pages = fake::aft_collect_frames();
    assert!(!pages.is_empty());
    for name in pages {
        let rig = Rig::new(&format!("page-bundle-aft-{name}"));
        let aft = AftFrameProvider::new(&name);
        let reply = rig
            .bundle(&aft, request(&aft.entry()), NOW)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        let omitted = aft.collected()["omitted"].clone();
        assert_eq!(reply["omitted"], omitted, "{name}");
        assert_eq!(manifest(&rig, &reply)["omitted"], omitted, "{name}");
        assert_eq!(aft.ops().last().unwrap(), OP_RELEASE, "{name}");
    }
}

/// Core keeps no list of omission reasons: one it has never seen (such as
/// `remote`, which AFT adds for http, https and //host references) is copied
/// into the manifest as sent and never refuses the bundle.
#[tokio::test]
async fn an_omission_reason_core_has_never_seen_lands_in_the_manifest_unchanged() {
    let rig = Rig::new("page-bundle-aft-unknown-reason");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    aft.rewrite_collect(|body| {
        let omitted = body["data"]["omitted"].as_array_mut().unwrap();
        omitted[0]["reason"] = json!("remote");
        omitted.push(json!({"path": "later.wasm", "reason": "a_reason_from_the_future"}));
    });
    let omitted = aft.collected()["omitted"].clone();
    let reply = rig.bundle(&aft, request(&aft.entry()), NOW).await.unwrap();
    assert_eq!(reply["omitted"], omitted);
    let manifest = manifest(&rig, &reply);
    assert_eq!(manifest["omitted"], omitted);
    assert_eq!(manifest["omitted"][0]["reason"], "remote");
}

/// A reason that is missing or not a string is a malformed frame.
#[tokio::test]
async fn a_missing_or_non_string_omission_reason_is_a_malformed_frame() {
    for (case, broken) in [("missing", None), ("number", Some(json!(7)))] {
        let rig = Rig::new(&format!("page-bundle-aft-bad-reason-{case}"));
        let aft = AftFrameProvider::new("collect-bundle-with-omitted");
        aft.rewrite_collect(|body| {
            let item = &mut body["data"]["omitted"][0];
            match &broken {
                Some(value) => item["reason"] = value.clone(),
                None => {
                    item.as_object_mut().unwrap().remove("reason");
                }
            }
        });
        let error = rig
            .bundle(&aft, request(&aft.entry()), NOW)
            .await
            .unwrap_err();
        assert_eq!(error.code, "collect_mismatch", "{case}");
        assert_eq!(
            error.detail.unwrap()["reason"],
            "reply_unreadable",
            "{case}"
        );
        assert_eq!(rig.artifacts(), 0, "{case}");
        assert_eq!(aft.ops(), [OP_COLLECT, OP_RELEASE], "{case}");
    }
}

#[tokio::test]
async fn the_same_aft_page_again_reuses_its_bundle_and_releases_without_reading() {
    let rig = Rig::new("page-bundle-aft-reuse");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    let first = rig.bundle(&aft, request(&aft.entry()), NOW).await.unwrap();
    let before = aft.calls.lock().unwrap().len();
    let again = rig
        .bundle(&aft, request(&aft.entry()), NOW + 1)
        .await
        .unwrap();
    assert_eq!(again["reused"], true);
    assert_eq!(again["bundle"], first["bundle"]);
    assert_eq!(
        aft.ops()[before..],
        [OP_COLLECT.to_string(), OP_RELEASE.to_string()]
    );
}

#[tokio::test]
async fn every_aft_collect_refusal_passes_through_with_its_code_message_and_detail() {
    let rig = Rig::new("page-bundle-aft-refusals");
    for name in aft_frames_named("collect-refused-") {
        let name = name.as_str();
        let aft = AftFrameProvider::new("collect-bundle-with-omitted");
        aft.set_collect(name);
        let data = aft_frame(name).json()["data"].clone();
        let error = rig
            .bundle(&aft, request(&aft.entry()), NOW)
            .await
            .unwrap_err();
        assert_eq!(error.code, data["code"], "{name}");
        assert_eq!(error.message, data["message"], "{name}");
        assert_eq!(error.detail, Some(data["detail"].clone()), "{name}");
        // No snapshot exists, so there is nothing to release.
        assert_eq!(aft.ops(), [OP_COLLECT], "{name}");
    }
    assert_eq!(rig.artifacts(), 0);
}

#[tokio::test]
async fn aft_read_refusals_refuse_the_bundle_store_nothing_and_still_release() {
    let names = aft_frames_named("read-refused-");
    for code in ["snapshot_expired", "not_in_snapshot", "bad_range"] {
        assert!(
            names
                .iter()
                .any(|name| aft_frame(name).json()["data"]["code"] == code),
            "no captured {code} frame"
        );
    }
    for name in names {
        let name = name.as_str();
        let rig = Rig::new(&format!("page-bundle-aft-{name}"));
        let aft = AftFrameProvider::new("collect-bundle-with-omitted");
        let frame = aft_frame(name);
        let code = frame.json()["data"]["code"].clone();
        // Refuse the last file, so earlier reads have already succeeded.
        let last = aft.collected()["files"].as_array().unwrap().last().unwrap()["path"]
            .as_str()
            .unwrap()
            .to_string();
        *aft.read_refusal.lock().unwrap() = Some((last.clone(), frame));
        let error = rig
            .bundle(&aft, request(&aft.entry()), NOW)
            .await
            .unwrap_err();
        assert_eq!(error.code, "collect_mismatch", "{name}");
        let detail = error.detail.unwrap();
        assert_eq!(detail["path"], json!(last), "{name}");
        assert_eq!(detail["reason"], "read_failed", "{name}");
        assert_eq!(detail["provider_code"], code, "{name}");
        assert_eq!(rig.artifacts(), 0, "{name}");
        let calls = aft.calls.lock().unwrap().clone();
        let (_, last) = calls.last().unwrap();
        assert_eq!(last["op"], OP_RELEASE, "{name}");
        assert_eq!(
            last["params"]["snapshot"],
            aft.collected()["snapshot"],
            "{name}"
        );
    }
}

#[tokio::test]
async fn bytes_that_differ_from_the_aft_collect_sha256_refuse_and_release() {
    let rig = Rig::new("page-bundle-aft-corrupt");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    let path = aft.collected()["files"][1]["path"]
        .as_str()
        .unwrap()
        .to_string();
    *aft.corrupt.lock().unwrap() = Some(path.clone());
    let error = rig
        .bundle(&aft, request(&aft.entry()), NOW)
        .await
        .unwrap_err();
    assert_eq!(error.code, "collect_mismatch");
    assert_eq!(error.detail.as_ref().unwrap()["path"], json!(path));
    assert_eq!(error.detail.as_ref().unwrap()["reason"], "sha256_mismatch");
    assert_eq!(rig.artifacts(), 0);
    assert_eq!(aft.ops().last().unwrap(), OP_RELEASE);
}

#[test]
fn fields_core_does_not_use_are_tolerated() {
    // A release that finds nothing to release still answers `ok`.
    for name in ["release", "release-again", "release-small-page"] {
        let data = json_reply(OP_RELEASE, Ok(aft_frame(name).reply())).unwrap();
        assert!(data["released"].is_boolean(), "{name}");
    }
    // Core does not check the collect envelope's `op` or use `expires_at_ms`;
    // `status` alone decides whether the reply is a result or a refusal.
    let data = json_reply(
        OP_COLLECT,
        Ok(aft_frame("collect-bundle-with-omitted").reply()),
    )
    .unwrap();
    let collected: Collected = serde_json::from_value(data).unwrap();
    assert!(check_collected(&collected).is_ok());
    // A binary read body is never decoded as JSON.
    let read = aft_frame("read-range");
    assert!(read.binary());
    assert!(serde_json::from_slice::<Value>(&read.body).is_err());
}

/// `SHA256SUMS` lists every captured frame, sample and page file, so a
/// recapture that swaps files must also regenerate it.
#[test]
fn aft_vectors_sha256sums_cover_every_file() {
    fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, root, out);
            } else {
                out.push(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .replace(std::path::MAIN_SEPARATOR, "/"),
                );
            }
        }
    }
    let root = fake::aft_vectors_root();
    let mut files = Vec::new();
    walk(&root, &root, &mut files);
    files.retain(|file| file != "SHA256SUMS" && !file.ends_with("README.md"));
    files.sort();
    let expected: String = files
        .iter()
        .map(|file| {
            let bytes = std::fs::read(root.join(file)).unwrap();
            format!("{:x}  {file}\n", Sha256::digest(&bytes))
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        expected
    );
}

/// AFT answers `snapshot_expired` when a snapshot lapsed, or when the
/// `{harness, session}` on a read or release differs from the session the
/// snapshot was collected for. After a successful collect, a read answered
/// that way refuses the bundle with `collect_mismatch`, and core still sends
/// the release. A release answered that way changes nothing: the release is
/// best-effort, so the bundle's outcome stands either way.
#[tokio::test]
async fn snapshot_expired_after_a_successful_collect_refuses_and_release_is_still_attempted() {
    let expired = aft_frame("read-refused-snapshot-expired");
    assert_eq!(expired.json()["data"]["code"], "snapshot_expired");

    // The read is refused, and the release is refused as well.
    let rig = Rig::new("page-bundle-aft-expired-read");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    let first = aft.collected()["files"][0]["path"]
        .as_str()
        .unwrap()
        .to_string();
    *aft.read_refusal.lock().unwrap() = Some((first.clone(), expired.clone()));
    *aft.release_refusal.lock().unwrap() = Some(expired.clone());
    let error = rig
        .bundle(&aft, request(&aft.entry()), NOW)
        .await
        .unwrap_err();
    assert_eq!(error.code, "collect_mismatch");
    let detail = error.detail.unwrap();
    assert_eq!(detail["path"], json!(first));
    assert_eq!(detail["provider_code"], "snapshot_expired");
    assert_eq!(rig.artifacts(), 0);
    assert_eq!(aft.ops(), [OP_COLLECT, OP_READ, OP_RELEASE]);
    let calls = aft.calls.lock().unwrap().clone();
    let release = &calls.last().unwrap().1["params"];
    assert_eq!(release["snapshot"], aft.collected()["snapshot"]);
    assert_eq!(release["harness"], "opencode");
    assert_eq!(release["session"], "ses-head");

    // Every read succeeds and only the release is refused: the bundle stands.
    let rig = Rig::new("page-bundle-aft-expired-release");
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    *aft.release_refusal.lock().unwrap() = Some(expired);
    let reply = rig.bundle(&aft, request(&aft.entry()), NOW).await.unwrap();
    assert_eq!(reply["reused"], false);
    assert_eq!(aft.ops().last().unwrap(), OP_RELEASE);
}

/// The replay holds core's requests to AFT's captured ones: a `page.read`
/// without `harness` is caught even though AFT would answer it.
#[tokio::test]
#[should_panic(expected = "sent harness None")]
async fn a_read_without_harness_fails_the_request_check() {
    let aft = AftFrameProvider::new("collect-bundle-with-omitted");
    let collect = aft_frame("collect-bundle-with-omitted").request_body;
    let mut params = collect["params"].clone();
    params["harness"] = json!("opencode");
    params["session"] = json!("ses-head");
    params["limits"] = limits();
    aft.call("aft", json!({"op": OP_COLLECT, "params": params}))
        .await
        .unwrap();
    let read = json!({"op": OP_READ, "params": {"session": "ses-head",
        "snapshot": aft.collected()["snapshot"], "path": "app.js", "offset": 0, "length": 21}});
    let _ = aft.call("aft", read).await;
}
